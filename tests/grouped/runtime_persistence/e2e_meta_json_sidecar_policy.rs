use crate::runtime_ext::RuntimeTestExt;
#[allow(dead_code)]
#[path = "../../support/mod.rs"]
mod support;

use reddb::{
    set_meta_json_sidecar_enabled, PhysicalMetadataFile, RedDBOptions, RedDBRuntime,
    StorageDeployPreset,
};
use std::sync::Mutex;

static POLICY_GUARD: Mutex<()> = Mutex::new(());

fn persistent_path(prefix: &str) -> support::TempDbFile {
    support::temp_db_file(prefix)
}

fn sidecar_options(path: &std::path::Path) -> RedDBOptions {
    RedDBOptions::persistent(path)
        .with_storage_profile(StorageDeployPreset::PrimaryReplicaProductionHa.selection())
        .expect("")
}

#[test]
fn standard_tier_default_does_not_write_json_sidecar() {
    let _g = POLICY_GUARD.lock().unwrap_or_else(|err| err.into_inner());
    set_meta_json_sidecar_enabled(false);
    std::env::remove_var("REDDB_META_JSON_SIDECAR");

    let path = persistent_path("meta_sidecar_off");

    {
        let rt = RedDBRuntime::with_options(sidecar_options(path.path())).expect("");
        rt.exec("CREATE TABLE sidecar_off (name TEXT)");
        rt.checkpoint().expect("");
    }

    let json_path = PhysicalMetadataFile::metadata_path_for(&path);
    let binary_path = PhysicalMetadataFile::metadata_binary_path_for(&path);
    assert!(!binary_path.exists());
    assert!(!json_path.exists());

    let reopened = RedDBRuntime::with_options(sidecar_options(path.path())).expect("");
    let loaded = reopened.db().physical_metadata().expect("");
    assert!(loaded
        .collection_contracts
        .iter()
        .any(|c| c.name == "sidecar_off"));
}

#[test]
fn legacy_opt_in_does_not_enable_runtime_json_sidecars() {
    let _g = POLICY_GUARD.lock().unwrap_or_else(|err| err.into_inner());
    set_meta_json_sidecar_enabled(true);

    let path = persistent_path("meta_sidecar_on");

    {
        let rt = RedDBRuntime::with_options(sidecar_options(path.path())).expect("");
        rt.exec("CREATE TABLE sidecar_on (name TEXT)");
        rt.checkpoint().expect("");
    }

    let json_path = PhysicalMetadataFile::metadata_path_for(&path);
    assert!(!json_path.exists());

    set_meta_json_sidecar_enabled(false);
}
