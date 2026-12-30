#[path = "support/runtime_ext.rs"]
mod runtime_ext;
use reddb_server::{RedDBOptions, RedDBRuntime, StorageDeployPreset};
use runtime_ext::RuntimeTestExt;

fn fulltext_artifact(runtime: &RedDBRuntime) -> (u32, Vec<u8>) {
    let store = runtime.db().store();
    let header = store.physical_file_header().expect("native header");
    let (summary, bytes) = store
        .read_native_vector_artifact_blob(
            header.vector_artifact_page,
            "artifact_rows",
            Some("text.fulltext"),
        )
        .expect("native artifact read")
        .expect("full-text artifact");
    assert_eq!(summary.byte_len as usize, bytes.len(), "stale blob tail");
    assert_eq!(summary.checksum, crc32fast::hash(&bytes) as u64);
    (summary.page_count, bytes)
}

#[test]
fn vacuum_shrinks_native_fulltext_artifact_and_cold_reopens() {
    qualify_shrink(false);
}

#[test]
fn reopened_paged_default_profile_publishes_shrunk_native_artifacts() {
    qualify_shrink(true);
}

fn qualify_shrink(reopen_with_default_profile: bool) {
    let directory = tempfile::tempdir().expect("temporary database");
    let path = directory.path().join("native-shrink.rdb");
    let options = || {
        RedDBOptions::persistent(&path)
            .with_capability(reddb_server::api::Capability::FullText)
            .with_storage_profile(StorageDeployPreset::Serverless.selection())
            .expect("paged profile")
    };
    let runtime = RedDBRuntime::with_options(options()).expect("runtime");
    runtime.exec("SET CONFIG runtime.mvcc.autovacuum.enabled = false");
    runtime.exec("CREATE TABLE artifact_rows (id INT, payload TEXT)");
    let payload = "alpha beta gamma delta epsilon zeta eta theta iota kappa";
    for batch in 0..16 {
        let rows = (batch * 128..(batch + 1) * 128)
            .map(|id| format!("({id},'{payload}')"))
            .collect::<Vec<_>>()
            .join(",");
        runtime.exec(&format!(
            "INSERT INTO artifact_rows (id,payload) VALUES {rows}"
        ));
    }
    runtime.checkpoint().expect("large native artifact");
    let (pages_before, _) = fulltext_artifact(&runtime);
    assert!(pages_before > 1, "fixture must span multiple native pages");

    let runtime = if reopen_with_default_profile {
        drop(runtime);
        RedDBRuntime::with_options(
            RedDBOptions::persistent(&path)
                .with_capability(reddb_server::api::Capability::FullText),
        )
        .expect("existing paged file under the default embedded options")
    } else {
        runtime
    };

    runtime.exec("DELETE FROM artifact_rows WHERE id >= 8");
    runtime.exec("VACUUM artifact_rows");
    runtime.checkpoint().expect("smaller native artifact");
    let (pages_after, expected_artifact) = fulltext_artifact(&runtime);
    assert!(pages_after < pages_before);
    drop(runtime);

    let recovered = RedDBRuntime::with_options(if reopen_with_default_profile {
        RedDBOptions::persistent(&path).with_capability(reddb_server::api::Capability::FullText)
    } else {
        options()
    })
    .expect("cold reopen");
    assert_eq!(fulltext_artifact(&recovered).1, expected_artifact);
    let rows = recovered
        .exec("SELECT id,payload FROM artifact_rows ORDER BY id")
        .result
        .records;
    assert_eq!(rows.len(), 8);
    for (id, row) in rows.iter().enumerate() {
        assert_eq!(row.get("id").expect("id").to_string(), id.to_string());
        assert_eq!(
            row.get("payload").expect("payload").as_text(),
            Some(payload)
        );
    }
}
