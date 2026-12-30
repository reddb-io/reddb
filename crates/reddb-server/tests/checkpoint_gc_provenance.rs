#[path = "support/runtime_ext.rs"]
mod runtime_ext;
use reddb_server::{RedDBOptions, RedDBRuntime, StorageDeployPreset};
use runtime_ext::RuntimeTestExt;

#[test]
fn physical_gc_pressure_preserves_unprojected_wal_updates() {
    let directory = tempfile::tempdir().expect("");
    let path = directory.path().join("gc-provenance.rdb");
    let options = || {
        RedDBOptions::persistent(&path)
            .with_storage_profile(StorageDeployPreset::Serverless.selection())
            .expect("")
    };
    let runtime = RedDBRuntime::with_options(options()).expect("");
    for query in [
        "SET CONFIG runtime.mvcc.autovacuum.enabled = false",
        "CREATE TABLE gc_payload (id INT,n INT,payload TEXT)",
    ] {
        runtime.exec(query);
    }
    for batch in 0..10 {
        let values = (batch * 1000..(batch + 1) * 1000)
            .map(|id| format!("({id},0,'bounded checkpoint provenance')"))
            .collect::<Vec<_>>()
            .join(",");
        runtime.exec(&format!(
            "INSERT INTO gc_payload (id,n,payload) VALUES {values}"
        ));
    }
    runtime.checkpoint().expect("");
    let manager = runtime.db().store().get_collection("gc_payload").expect("");
    let mut deleted = Vec::new();
    manager.for_each_entity(|entity| {
        let row = entity.data.as_row().expect("");
        let id = row.columns[0].to_string().parse::<u64>().expect("");
        if id < 9000 {
            deleted.push(entity.id);
        }
        true
    });
    assert_eq!(deleted.len(), 9000);
    deleted.sort_unstable();
    let changed = runtime.exec("UPDATE gc_payload SET n=77 WHERE id=9999");
    assert_eq!(changed.affected_rows, 1);
    for batch in deleted.chunks(256) {
        assert_eq!(
            runtime
                .db()
                .store()
                .delete_batch("gc_payload", batch)
                .expect(""),
            batch
        );
    }
    let root = || {
        let page = runtime
            .db()
            .store()
            .pager()
            .expect("")
            .read_manifest_page()
            .expect("");
        let data = &page.as_bytes()[reddb_server::storage::engine::HEADER_SIZE..];
        let header = reddb_file::decode_native_paged_metadata_header(data)
            .expect("")
            .expect("");
        let mut position = reddb_file::METADATA_HEADER_BYTES;
        for _ in 0..header.collection_count {
            let entry =
                reddb_file::decode_native_paged_collection_root(data, &mut position).expect("");
            if entry.collection == "gc_payload" {
                return entry.root_page;
            }
        }
        panic!();
    };
    let projected_root = root();
    runtime.checkpoint().expect("");
    assert_eq!(root(), projected_root);
    drop(manager);
    drop(runtime);
    let recovered = RedDBRuntime::with_options(options()).expect("");
    let result = recovered.exec("SELECT n FROM gc_payload WHERE id=9999");
    assert_eq!(result.result.records.len(), 1);
    assert_eq!(
        result.result.records[0].get("n").expect("").to_string(),
        "77"
    );
    for id in deleted {
        assert!(recovered.db().store().get("gc_payload", id).is_none());
    }
}

#[test]
fn aborted_update_removals_preserve_earlier_wal_projection() {
    let directory = tempfile::tempdir().expect("");
    let path = directory.path().join("absent-gc.rdb");
    let options = || {
        RedDBOptions::persistent(&path)
            .with_storage_profile(StorageDeployPreset::Serverless.selection())
            .expect("")
    };
    let runtime = RedDBRuntime::with_options(options()).expect("");
    for query in [
        "SET CONFIG runtime.result_cache.enabled = false",
        "SET CONFIG runtime.mvcc.autovacuum.enabled = false",
    ] {
        runtime.exec(query);
    }
    runtime.exec("CREATE TABLE gc_absent (id INT,n INT)");
    let values = (0..512)
        .map(|id| format!("({id},0)"))
        .collect::<Vec<_>>()
        .join(",");
    runtime.exec(&format!("INSERT INTO gc_absent (id,n) VALUES {values}"));
    runtime.checkpoint().expect("");
    runtime.exec("UPDATE gc_absent SET n=77 WHERE id=511");
    let manager = runtime.db().store().get_collection("gc_absent").expect("");
    let mut reclaimed = Vec::new();
    for _ in 0..36 {
        runtime.exec("BEGIN");
        runtime.exec("UPDATE gc_absent SET n=9999 WHERE id<256");
        let mut ids = Vec::new();
        manager.for_each_entity(|entity| {
            let row = entity.data.as_row().expect("");
            if row.columns[1].to_string() == "9999" {
                ids.push(entity.id);
            }
            true
        });
        assert_eq!(ids.len(), 256);
        ids.sort_unstable();
        runtime.exec("ROLLBACK");
        for id in &ids {
            assert!(manager.get(*id).is_none());
        }
        reclaimed.extend(ids);
    }
    let root = || {
        let page = runtime
            .db()
            .store()
            .pager()
            .expect("")
            .read_manifest_page()
            .expect("");
        let data = &page.as_bytes()[reddb_server::storage::engine::HEADER_SIZE..];
        let header = reddb_file::decode_native_paged_metadata_header(data)
            .expect("")
            .expect("");
        let mut position = reddb_file::METADATA_HEADER_BYTES;
        for _ in 0..header.collection_count {
            let entry =
                reddb_file::decode_native_paged_collection_root(data, &mut position).expect("");
            if entry.collection == "gc_absent" {
                return entry.root_page;
            }
        }
        panic!();
    };
    let before = root();
    runtime.checkpoint().expect("");
    assert_eq!(root(), before);
    drop(manager);
    drop(runtime);
    let recovered = RedDBRuntime::with_options(options()).expect("");
    let result = recovered.exec("SELECT n FROM gc_absent WHERE id=511");
    assert_eq!(
        result.result.records[0].get("n").expect("").to_string(),
        "77"
    );
    for id in reclaimed {
        assert!(recovered.db().store().get("gc_absent", id).is_none());
    }
}
