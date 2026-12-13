use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, ExitCode};

use reddb_server::{RedDBOptions, RedDBRuntime};

#[path = "support/primary_replica_file.rs"]
mod primary_replica_file;

const SERVERLESS_CRASH_CHILD_ENV: &str = "REDDB_SERVERLESS_RUNTIME_CRASH_CHILD";
const SERVERLESS_CRASH_DATA_PATH_ENV: &str = "REDDB_SERVERLESS_RUNTIME_CRASH_DATA_PATH";
const SERVERLESS_CRASH_AT_ENV: &str = "REDDB_SERVERLESS_CRASH_AT";

fn open_hydrated_snapshot(path: &Path, payload: &[u8]) -> RedDBRuntime {
    reddb_server::storage::EmbeddedRdbArtifact::create_with_snapshot(path, payload).unwrap();
    RedDBRuntime::with_options(RedDBOptions::persistent(path)).expect("hydrated runtime opens")
}

fn seed_two_collections(path: &Path) -> RedDBRuntime {
    let rt = RedDBRuntime::with_options(RedDBOptions::persistent(path)).expect("runtime boots");
    rt.execute_query("INSERT INTO serverless_items (id, name) VALUES (1, 'alpha')")
        .unwrap();
    rt.execute_query("INSERT INTO serverless_other (id, name) VALUES (2, 'beta')")
        .unwrap();
    rt
}

#[test]
fn runtime_publishes_serverless_generation_with_complete_packs() {
    let data_path = primary_replica_file::temp_data_path("serverless_generation");
    primary_replica_file::cleanup(&data_path);
    let rt = seed_two_collections(&data_path);
    let pointer = rt.publish_serverless_generation().unwrap().unwrap();
    let plan = rt.serverless_file_plan().unwrap();
    assert_eq!(
        rt.read_current_serverless_generation_verified()
            .unwrap()
            .unwrap(),
        pointer
    );
    assert!(
        plan.manifest_path().exists()
            && plan.extent_index_path().exists()
            && plan.collection_data_path().exists()
            && plan.secondary_index_path().exists()
    );
    let manifest = reddb_file::ServerlessManifest::read_from_path(plan.manifest_path()).unwrap();
    plan.validate_complete_generation(&manifest).unwrap();
    let extent_index =
        reddb_file::ServerlessExtentIndex::read_from_path(plan.extent_index_path()).unwrap();
    let item_ext = extent_index
        .extents
        .iter()
        .find(|e| e.collection == "serverless_items")
        .unwrap();
    let other_ext = extent_index
        .extents
        .iter()
        .find(|e| e.collection == "serverless_other")
        .unwrap();
    assert_eq!(item_ext.relative_path, other_ext.relative_path);
    assert_ne!(item_ext.offset, other_ext.offset);
    let data_len = fs::metadata(plan.collection_data_path()).unwrap().len();
    assert!(item_ext.bytes < data_len && other_ext.bytes < data_len);

    let secondary =
        reddb_file::ServerlessSecondaryIndex::read_from_path(plan.secondary_index_path()).unwrap();
    assert_eq!(secondary.generation, plan.generation);
    assert_eq!(
        secondary.entries_for_collection("serverless_items").len(),
        1
    );
    assert_eq!(
        secondary.entries_for_collection("serverless_other").len(),
        1
    );
    let sec_hyd = secondary.hydration_plan_for_collection("serverless_items");
    assert_eq!(sec_hyd.requests.len(), 1);
    assert_eq!(
        (sec_hyd.requests[0].offset, sec_hyd.requests[0].bytes),
        (item_ext.offset, item_ext.bytes)
    );

    let hydration = extent_index.hydration_plan_for_key("serverless_items", b"1");
    assert!(!hydration.is_empty());
    let hydrated = plan.hydrate_local_plan(&hydration).unwrap();
    assert!(!hydrated[0].payload.is_empty() && hydrated[0].payload.len() as u64 == item_ext.bytes);
    let hydrated_path = data_path.with_extension("serverless-items-hydrated.rdb");
    let hydrated_rt = open_hydrated_snapshot(&hydrated_path, &hydrated[0].payload);
    assert_eq!(
        hydrated_rt
            .execute_query("SELECT id, name FROM serverless_items WHERE id = 1")
            .unwrap()
            .result
            .len(),
        1
    );
    assert!(hydrated_rt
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
            let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&data_path)).unwrap();
            rt.execute_query("INSERT INTO serverless_items (id, name) VALUES (1, 'alpha')")
                .unwrap();
            let first_pointer = rt.publish_serverless_generation().unwrap().unwrap();
            let plan = rt.serverless_file_plan().unwrap();
            (
                first_pointer.clone(),
                reddb_file::ServerlessFilePlan::new(
                    plan.root,
                    plan.namespace,
                    first_pointer.generation,
                ),
            )
        };
        let child = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "serverless_runtime_publish_crash_child",
                "--nocapture",
            ])
            .env(SERVERLESS_CRASH_CHILD_ENV, "1")
            .env(SERVERLESS_CRASH_DATA_PATH_ENV, &data_path)
            .env(SERVERLESS_CRASH_AT_ENV, point)
            .status()
            .unwrap();
        assert_eq!(child.code(), Some(173), "point={point}");

        let current = current_plan.read_current_pointer_verified().unwrap();
        let selected_plan = reddb_file::ServerlessFilePlan::new(
            current_plan.root.clone(),
            current_plan.namespace.clone(),
            current.generation,
        );
        if point.starts_with("serverless_pack_") || current.generation == first_pointer.generation {
            assert_eq!(current, first_pointer, "point={point}");
        } else {
            let manifest =
                reddb_file::ServerlessManifest::read_from_path(selected_plan.manifest_path())
                    .unwrap();
            selected_plan
                .validate_complete_generation(&manifest)
                .unwrap();
        }
        let extents =
            reddb_file::ServerlessExtentIndex::read_from_path(selected_plan.extent_index_path())
                .unwrap();
        let ranges = selected_plan
            .hydrate_local_plan(&extents.hydration_plan_for_key("serverless_items", b"1"))
            .unwrap();
        assert_eq!(ranges.len(), 1);
        let recovered_dir = tempfile::tempdir().unwrap();
        let recovered = open_hydrated_snapshot(
            &recovered_dir.path().join("recovered.rdb"),
            &ranges[0].payload,
        );
        assert_eq!(
            recovered
                .execute_query("SELECT id FROM serverless_items WHERE id = 1 AND name = 'alpha'")
                .unwrap()
                .result
                .len(),
            1
        );
        assert_eq!(
            recovered
                .execute_query("SELECT id FROM serverless_items WHERE id = 99 AND name = 'crash'")
                .unwrap()
                .result
                .len(),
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
    let data_path = PathBuf::from(std::env::var(SERVERLESS_CRASH_DATA_PATH_ENV).unwrap());
    let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&data_path)).unwrap();
    rt.execute_query("INSERT INTO serverless_items (id, name) VALUES (99, 'crash')")
        .unwrap();
    let _ = rt.publish_serverless_generation();
    ExitCode::from(1)
}

#[test]
fn runtime_hydrates_current_serverless_collection_from_verified_pointer() {
    let data_path = primary_replica_file::temp_data_path("serverless_generation_current_hydrate");
    primary_replica_file::cleanup(&data_path);
    let rt = seed_two_collections(&data_path);
    rt.publish_serverless_generation().unwrap().unwrap();

    let col = rt
        .hydrate_current_serverless_collection("serverless_items")
        .unwrap()
        .unwrap();
    let key = rt
        .hydrate_current_serverless_key("serverless_items", b"1")
        .unwrap()
        .unwrap();
    let rng = rt
        .hydrate_current_serverless_range("serverless_items", b"", b"")
        .unwrap()
        .unwrap();
    let cached = rt
        .hydrate_current_serverless_key_cached("serverless_items", b"1")
        .unwrap()
        .unwrap();
    assert_eq!(
        (col.len(), key.len(), rng.len(), cached.len()),
        (1, 1, 1, 1)
    );
    assert_eq!(col[0].payload, key[0].payload);
    assert_eq!(rng[0].payload, key[0].payload);
    assert_eq!(cached[0].payload, key[0].payload);

    let pointer = rt
        .read_current_serverless_generation_verified()
        .unwrap()
        .unwrap();
    let plan = rt.serverless_file_plan().unwrap();
    let current_plan =
        reddb_file::ServerlessFilePlan::new(plan.root, plan.namespace, pointer.generation);
    let extents =
        reddb_file::ServerlessExtentIndex::read_from_path(current_plan.extent_index_path())
            .unwrap();
    let hydration = extents.hydration_plan_for_key("serverless_items", b"1");
    let cache = current_plan.local_cache();
    let request = &hydration.requests[0];
    let cache_path = cache.path_for_request(request);
    assert!(cache_path.exists());

    let pack_path = current_plan.generation_dir().join(&request.relative_path);
    let pack = fs::read(&pack_path).unwrap();
    fs::write(&cache_path, &key[0].payload[..key[0].payload.len() / 2]).unwrap();
    let incomplete_len = usize::try_from(request.offset + request.bytes - 1).unwrap();
    fs::write(&pack_path, &pack[..incomplete_len]).unwrap();
    assert!(current_plan
        .hydrate_local_request_cached(request, &cache)
        .is_err());
    assert!(cache.read_hydrated_range(request).is_err());
    fs::write(&pack_path, &pack).unwrap();
    assert_eq!(
        current_plan
            .hydrate_local_request_cached(request, &cache)
            .unwrap()
            .payload,
        key[0].payload
    );

    fs::write(&cache_path, b"corrupt cache entry").unwrap();
    let healed = rt
        .hydrate_current_serverless_key_cached("serverless_items", b"1")
        .unwrap()
        .unwrap();
    assert_eq!(healed[0].payload, key[0].payload);
    assert!(
        rt.prefetch_current_serverless_hot_extents_cached()
            .unwrap()
            .unwrap()
            .len()
            >= 2
    );

    let hydrated_path = data_path.with_extension("serverless-current-hydrated.rdb");
    let hydrated_rt = open_hydrated_snapshot(&hydrated_path, &key[0].payload);
    assert_eq!(
        hydrated_rt
            .execute_query("SELECT id, name FROM serverless_items WHERE id = 1")
            .unwrap()
            .result
            .len(),
        1
    );
    assert!(hydrated_rt
        .execute_query("SELECT id, name FROM serverless_other WHERE id = 2")
        .is_err());
    let _ = fs::remove_file(&hydrated_path);
    primary_replica_file::cleanup(&data_path);
}

#[test]
fn runtime_allows_missing_serverless_current_generation() {
    let data_path = primary_replica_file::temp_data_path("serverless_generation_missing_current");
    primary_replica_file::cleanup(&data_path);
    let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&data_path)).unwrap();
    assert!(rt
        .read_current_serverless_generation_verified()
        .unwrap()
        .is_none());
    primary_replica_file::cleanup(&data_path);
}

fn seed_corrupt_collection_pack(name: &str) -> (primary_replica_file::TempDataPath, RedDBRuntime) {
    let data_path = primary_replica_file::temp_data_path(name);
    primary_replica_file::cleanup(&data_path);
    let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&data_path)).unwrap();
    rt.execute_query("INSERT INTO serverless_items (id, name) VALUES (1, 'alpha')")
        .unwrap();
    rt.publish_serverless_generation().unwrap().unwrap();
    let plan = rt.serverless_file_plan().unwrap();
    fs::write(plan.collection_data_path(), b"corrupt collection data").unwrap();
    (data_path, rt)
}

#[test]
fn runtime_rejects_corrupt_serverless_current_generation() {
    let (data_path, rt) = seed_corrupt_collection_pack("serverless_generation_corrupt");
    let msg = rt
        .read_current_serverless_generation_verified()
        .unwrap_err()
        .to_string();
    assert!(
        msg.contains("serverless") || msg.contains("checksum") || msg.contains("content hash"),
        "{msg}"
    );
    let herr = rt
        .hydrate_current_serverless_key("serverless_items", b"1")
        .unwrap_err()
        .to_string();
    assert!(herr.contains("corrupt serverless generation"), "{herr}");
    primary_replica_file::cleanup(&data_path);
}

#[test]
fn native_use_cases_reject_corrupt_serverless_current_generation() {
    let (data_path, rt) = seed_corrupt_collection_pack("serverless_generation_native_corrupt");
    let err = reddb_server::application::NativeUseCases::new(&rt)
        .validate_current_serverless_generation()
        .unwrap_err();
    assert!(
        err.to_string().contains("corrupt serverless generation"),
        "{err}"
    );
    primary_replica_file::cleanup(&data_path);
}
