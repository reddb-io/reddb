#[path = "support/runtime_ext.rs"]
mod runtime_ext;
use runtime_ext::RuntimeTestExt;
use std::fs;
use std::path::PathBuf;
use std::process::{Command, ExitCode};

use reddb_server::{RedDBOptions, RedDBRuntime};

#[path = "support/primary_replica_file.rs"]
mod primary_replica_file;

const SERVERLESS_CRASH_CHILD_ENV: &str = "REDDB_SERVERLESS_RUNTIME_CRASH_CHILD";
const SERVERLESS_CRASH_DATA_PATH_ENV: &str = "REDDB_SERVERLESS_RUNTIME_CRASH_DATA_PATH";
const SERVERLESS_CRASH_AT_ENV: &str = "REDDB_SERVERLESS_CRASH_AT";

#[test]
fn runtime_publishes_serverless_generation_with_complete_packs() {
    let data_path = primary_replica_file::temp_data_path("serverless_generation");
    primary_replica_file::cleanup(&data_path);

    let runtime = RedDBRuntime::with_options(RedDBOptions::persistent(&data_path)).expect("");
    runtime.exec("INSERT INTO serverless_items (id, name) VALUES (1, 'alpha')");
    runtime.exec("INSERT INTO serverless_other (id, name) VALUES (2, 'beta')");

    let pointer = runtime
        .publish_serverless_generation()
        .expect("")
        .expect("");
    let plan = runtime.serverless_file_plan().expect("");
    assert_eq!(
        runtime
            .read_current_serverless_generation_verified()
            .expect("")
            .expect(""),
        pointer
    );
    assert!(plan.manifest_path().exists());
    assert!(plan.extent_index_path().exists());
    assert!(plan.collection_data_path().exists());
    assert!(plan.secondary_index_path().exists());

    let manifest = reddb_file::ServerlessManifest::read_from_path(plan.manifest_path()).expect("");
    plan.validate_complete_generation(&manifest).expect("");
    let extent_index =
        reddb_file::ServerlessExtentIndex::read_from_path(plan.extent_index_path()).expect("");
    let item_extent = extent_index
        .extents
        .iter()
        .find(|extent| extent.collection == "serverless_items")
        .expect("");
    let other_extent = extent_index
        .extents
        .iter()
        .find(|extent| extent.collection == "serverless_other")
        .expect("");
    assert_eq!(item_extent.relative_path, other_extent.relative_path);
    assert_ne!(item_extent.offset, other_extent.offset);
    let collection_data_len = fs::metadata(plan.collection_data_path()).expect("").len();
    assert!(item_extent.bytes < collection_data_len);
    assert!(other_extent.bytes < collection_data_len);

    let secondary =
        reddb_file::ServerlessSecondaryIndex::read_from_path(plan.secondary_index_path())
            .expect("");
    assert_eq!(secondary.generation, plan.generation);
    assert_eq!(
        secondary.entries_for_collection("serverless_items").len(),
        1
    );
    assert_eq!(
        secondary.entries_for_collection("serverless_other").len(),
        1
    );
    let secondary_hydration = secondary.hydration_plan_for_collection("serverless_items");
    assert_eq!(secondary_hydration.requests.len(), 1);
    assert_eq!(secondary_hydration.requests[0].offset, item_extent.offset);
    assert_eq!(secondary_hydration.requests[0].bytes, item_extent.bytes);

    let hydration = extent_index.hydration_plan_for_key("serverless_items", b"1");
    assert!(!hydration.is_empty());
    let hydrated = plan.hydrate_local_plan(&hydration).expect("");
    assert!(!hydrated[0].payload.is_empty());
    assert_eq!(hydrated[0].payload.len() as u64, item_extent.bytes);
    let hydrated_path = data_path.with_extension("serverless-items-hydrated.rdb");
    reddb_server::storage::EmbeddedRdbArtifact::create_with_snapshot(
        &hydrated_path,
        &hydrated[0].payload,
    )
    .expect("");
    let hydrated_runtime =
        RedDBRuntime::with_options(RedDBOptions::persistent(&hydrated_path)).expect("");
    assert_eq!(
        hydrated_runtime
            .exec("SELECT id, name FROM serverless_items WHERE id = 1")
            .result
            .len(),
        1
    );
    assert!(hydrated_runtime
        .execute_query("SELECT id, name FROM serverless_other WHERE id = 2")
        .is_err());

    let _ = fs::remove_file(&hydrated_path);
    primary_replica_file::cleanup(&data_path);
}

#[test]
fn runtime_serverless_publish_survives_pack_and_current_crash_points() {
    if std::env::var(SERVERLESS_CRASH_CHILD_ENV).ok().as_deref() == Some("1") {
        return;
    }

    for point in [
        "serverless_pack_after_tmp_write",
        "serverless_pack_after_tmp_sync",
        "serverless_pack_after_rename",
        "serverless_pack_after_dir_sync",
        "current_pointer_after_tmp_write",
        "current_pointer_after_tmp_sync",
        "current_pointer_after_rename",
        "current_pointer_after_dir_sync",
    ] {
        let data_path = primary_replica_file::temp_data_path(&format!(
            "serverless_runtime_publish_crash_{point}"
        ));
        primary_replica_file::cleanup(&data_path);
        let (first_pointer, current_plan) = {
            let runtime =
                RedDBRuntime::with_options(RedDBOptions::persistent(&data_path)).expect("");
            runtime.exec("INSERT INTO serverless_items (id, name) VALUES (1, 'alpha')");
            let first_pointer = runtime
                .publish_serverless_generation()
                .expect("")
                .expect("");
            let plan = runtime.serverless_file_plan().expect("");
            let current_plan = reddb_file::ServerlessFilePlan::new(
                plan.root.clone(),
                plan.namespace.clone(),
                first_pointer.generation,
            );
            (first_pointer, current_plan)
        };

        let child = Command::new(std::env::current_exe().expect(""))
            .arg("--exact")
            .arg("serverless_runtime_publish_crash_child")
            .arg("--nocapture")
            .env(SERVERLESS_CRASH_CHILD_ENV, "1")
            .env(SERVERLESS_CRASH_DATA_PATH_ENV, &data_path)
            .env(SERVERLESS_CRASH_AT_ENV, point)
            .status()
            .expect("");
        assert_eq!(child.code(), Some(173));

        let current = current_plan.read_current_pointer_verified().expect("");
        if point.starts_with("serverless_pack_") {
            assert_eq!(current, first_pointer);
        } else if current.generation == first_pointer.generation {
            assert_eq!(current, first_pointer);
        } else {
            let advanced_plan = reddb_file::ServerlessFilePlan::new(
                current_plan.root.clone(),
                current_plan.namespace.clone(),
                current.generation,
            );
            let manifest =
                reddb_file::ServerlessManifest::read_from_path(advanced_plan.manifest_path())
                    .expect("");
            advanced_plan
                .validate_complete_generation(&manifest)
                .expect("");
        }

        let selected_plan = reddb_file::ServerlessFilePlan::new(
            current_plan.root.clone(),
            current_plan.namespace.clone(),
            current.generation,
        );
        let extents =
            reddb_file::ServerlessExtentIndex::read_from_path(selected_plan.extent_index_path())
                .expect("");
        let hydration = extents.hydration_plan_for_key("serverless_items", b"1");
        let ranges = selected_plan.hydrate_local_plan(&hydration).expect("");
        assert_eq!(ranges.len(), 1);
        let recovered_dir = tempfile::tempdir().expect("");
        let recovered_path = recovered_dir.path().join("recovered.rdb");
        reddb_server::storage::EmbeddedRdbArtifact::create_with_snapshot(
            &recovered_path,
            &ranges[0].payload,
        )
        .expect("");
        let recovered =
            RedDBRuntime::with_options(RedDBOptions::persistent(&recovered_path)).expect("");
        assert_eq!(
            recovered
                .exec("SELECT id FROM serverless_items WHERE id = 1 AND name = 'alpha'")
                .result
                .len(),
            1
        );
        let new_rows = recovered
            .exec("SELECT id FROM serverless_items WHERE id = 99 AND name = 'crash'")
            .result
            .len();
        assert_eq!(
            new_rows,
            usize::from(current.generation != first_pointer.generation)
        );
        drop(recovered);

        primary_replica_file::cleanup(&data_path);
    }
}

#[test]
fn serverless_runtime_publish_crash_child() -> ExitCode {
    if std::env::var(SERVERLESS_CRASH_CHILD_ENV).ok().as_deref() != Some("1") {
        return ExitCode::SUCCESS;
    }
    let data_path = PathBuf::from(std::env::var(SERVERLESS_CRASH_DATA_PATH_ENV).expect(""));
    let runtime = RedDBRuntime::with_options(RedDBOptions::persistent(&data_path)).expect("");
    runtime.exec("INSERT INTO serverless_items (id, name) VALUES (99, 'crash')");
    let _ = runtime.publish_serverless_generation();
    ExitCode::from(1)
}

#[test]
fn runtime_hydrates_current_serverless_collection_from_verified_pointer() {
    let data_path = primary_replica_file::temp_data_path("serverless_generation_current_hydrate");
    primary_replica_file::cleanup(&data_path);

    let runtime = RedDBRuntime::with_options(RedDBOptions::persistent(&data_path)).expect("");
    runtime.exec("INSERT INTO serverless_items (id, name) VALUES (1, 'alpha')");
    runtime.exec("INSERT INTO serverless_other (id, name) VALUES (2, 'beta')");
    runtime
        .publish_serverless_generation()
        .expect("")
        .expect("");

    let collection_ranges = runtime
        .hydrate_current_serverless_collection("serverless_items")
        .expect("")
        .expect("");
    let key_ranges = runtime
        .hydrate_current_serverless_key("serverless_items", b"1")
        .expect("")
        .expect("");
    let range_ranges = runtime
        .hydrate_current_serverless_range("serverless_items", b"", b"")
        .expect("")
        .expect("");
    let cached_ranges = runtime
        .hydrate_current_serverless_key_cached("serverless_items", b"1")
        .expect("")
        .expect("");
    assert_eq!(collection_ranges.len(), 1);
    assert_eq!(key_ranges.len(), 1);
    assert_eq!(range_ranges.len(), 1);
    assert_eq!(cached_ranges.len(), 1);
    assert_eq!(collection_ranges[0].payload, key_ranges[0].payload);
    assert_eq!(range_ranges[0].payload, key_ranges[0].payload);
    assert_eq!(cached_ranges[0].payload, key_ranges[0].payload);

    let pointer = runtime
        .read_current_serverless_generation_verified()
        .expect("")
        .expect("");
    let current_plan = {
        let plan = runtime.serverless_file_plan().expect("");
        reddb_file::ServerlessFilePlan::new(
            plan.root.clone(),
            plan.namespace.clone(),
            pointer.generation,
        )
    };
    let extent_index =
        reddb_file::ServerlessExtentIndex::read_from_path(current_plan.extent_index_path())
            .expect("");
    let hydration = extent_index.hydration_plan_for_key("serverless_items", b"1");
    let cache = current_plan.local_cache();
    let cache_path = cache.path_for_request(&hydration.requests[0]);
    assert!(cache_path.exists());
    let request = &hydration.requests[0];
    let pack_path = current_plan.generation_dir().join(&request.relative_path);
    let pack = fs::read(&pack_path).expect("");
    fs::write(
        &cache_path,
        &key_ranges[0].payload[..key_ranges[0].payload.len() / 2],
    )
    .expect("");
    let incomplete_len = usize::try_from(request.offset + request.bytes - 1).expect("");
    fs::write(&pack_path, &pack[..incomplete_len]).expect("");
    current_plan
        .hydrate_local_request_cached(request, &cache)
        .expect_err("partial cache and source must fail closed");
    cache
        .read_hydrated_range(request)
        .expect_err("partial cache entry must not be served");
    fs::write(&pack_path, &pack).expect("");
    assert_eq!(
        current_plan
            .hydrate_local_request_cached(request, &cache)
            .expect("")
            .payload,
        key_ranges[0].payload
    );
    fs::write(&cache_path, b"corrupt cache entry").expect("");
    let healed_cached_ranges = runtime
        .hydrate_current_serverless_key_cached("serverless_items", b"1")
        .expect("")
        .expect("");
    assert_eq!(healed_cached_ranges[0].payload, key_ranges[0].payload);

    let hot_ranges = runtime
        .prefetch_current_serverless_hot_extents_cached()
        .expect("")
        .expect("");
    assert!(hot_ranges.len() >= 2);

    let hydrated_path = data_path.with_extension("serverless-current-hydrated.rdb");
    reddb_server::storage::EmbeddedRdbArtifact::create_with_snapshot(
        &hydrated_path,
        &key_ranges[0].payload,
    )
    .expect("");
    let hydrated_runtime =
        RedDBRuntime::with_options(RedDBOptions::persistent(&hydrated_path)).expect("");
    assert_eq!(
        hydrated_runtime
            .exec("SELECT id, name FROM serverless_items WHERE id = 1")
            .result
            .len(),
        1
    );
    assert!(hydrated_runtime
        .execute_query("SELECT id, name FROM serverless_other WHERE id = 2")
        .is_err());

    let _ = fs::remove_file(&hydrated_path);
    primary_replica_file::cleanup(&data_path);
}

#[test]
fn runtime_allows_missing_serverless_current_generation() {
    let data_path = primary_replica_file::temp_data_path("serverless_generation_missing_current");
    primary_replica_file::cleanup(&data_path);

    let runtime = RedDBRuntime::with_options(RedDBOptions::persistent(&data_path)).expect("");
    assert!(runtime
        .read_current_serverless_generation_verified()
        .expect("")
        .is_none());

    primary_replica_file::cleanup(&data_path);
}

#[test]
fn runtime_rejects_corrupt_serverless_current_generation() {
    let data_path = primary_replica_file::temp_data_path("serverless_generation_corrupt");
    primary_replica_file::cleanup(&data_path);

    let runtime = RedDBRuntime::with_options(RedDBOptions::persistent(&data_path)).expect("");
    runtime.exec("INSERT INTO serverless_items (id, name) VALUES (1, 'alpha')");
    runtime
        .publish_serverless_generation()
        .expect("")
        .expect("");
    runtime
        .read_current_serverless_generation_verified()
        .expect("")
        .expect("");

    let plan = runtime.serverless_file_plan().expect("");
    fs::write(plan.collection_data_path(), b"corrupt collection data").expect("");

    let err = runtime
        .read_current_serverless_generation_verified()
        .expect_err("corrupt serverless generation must fail closed");
    let message = err.to_string();
    assert!(
        message.contains("serverless")
            || message.contains("checksum")
            || message.contains("content hash")
    );
    let hydrate_err = runtime
        .hydrate_current_serverless_key("serverless_items", b"1")
        .expect_err("corrupt serverless generation must block hydrate");
    assert!(hydrate_err
        .to_string()
        .contains("corrupt serverless generation"));

    primary_replica_file::cleanup(&data_path);
}

#[test]
fn native_use_cases_reject_corrupt_serverless_current_generation() {
    let data_path = primary_replica_file::temp_data_path("serverless_generation_native_corrupt");
    primary_replica_file::cleanup(&data_path);

    let runtime = RedDBRuntime::with_options(RedDBOptions::persistent(&data_path)).expect("");
    runtime.exec("INSERT INTO serverless_items (id, name) VALUES (1, 'alpha')");
    runtime
        .publish_serverless_generation()
        .expect("")
        .expect("");

    let plan = runtime.serverless_file_plan().expect("");
    fs::write(plan.collection_data_path(), b"corrupt collection data").expect("");

    let err = reddb_server::application::NativeUseCases::new(&runtime)
        .validate_current_serverless_generation()
        .expect_err("native use case must fail closed on corrupt serverless generation");
    assert!(err.to_string().contains("corrupt serverless generation"));

    primary_replica_file::cleanup(&data_path);
}
