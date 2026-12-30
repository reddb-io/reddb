use crate::runtime_ext::RuntimeTestExt;
#[allow(dead_code)]
#[path = "../../support/mod.rs"]
mod support;

use reddb::{
    seqn_journal_enabled, seqn_journal_retention, set_seqn_journal_enabled,
    set_seqn_journal_retention, PhysicalMetadataFile, RedDBOptions, RedDBRuntime,
    StorageDeployPreset,
};
use std::path::Path;
use std::sync::Mutex;

static POLICY_GUARD: Mutex<()> = Mutex::new(());

fn persistent_path(prefix: &str) -> support::TempDbFile {
    support::temp_db_file(prefix)
}

fn reset_policy() {
    set_seqn_journal_enabled(false);
    set_seqn_journal_retention(0);
    std::env::remove_var("REDDB_SEQN_JOURNAL");
    std::env::remove_var("REDDB_SEQN_JOURNAL_RETENTION");
}

fn sidecar_options(path: &Path) -> RedDBOptions {
    RedDBOptions::persistent(path)
        .with_storage_profile(StorageDeployPreset::PrimaryReplicaProductionHa.selection())
        .expect("")
}

fn run_a_few_saves(path: &Path, table: &str, n: usize) -> PhysicalMetadataFile {
    let rt = RedDBRuntime::with_options(sidecar_options(path)).expect("");
    rt.exec(&format!("CREATE TABLE {table} (name TEXT)"));
    for i in 0..n {
        rt.exec(&format!("INSERT INTO {table} (name) VALUES ('row-{i}')"));
        rt.checkpoint().expect("");
    }
    rt.db().physical_metadata().expect("")
}

#[test]
fn journal_absent_by_default_outside_max_tier() {
    let _g = POLICY_GUARD.lock().unwrap_or_else(|err| err.into_inner());
    reset_policy();

    let path = persistent_path("seqn_off");

    run_a_few_saves(&path, "seqn_off", 3);

    let journals = PhysicalMetadataFile::journal_paths_for_data_path(&path).expect("");
    assert!(journals.is_empty());
    let binary = PhysicalMetadataFile::metadata_binary_path_for(&path);
    assert!(!binary.exists());
}

#[test]
fn legacy_journal_opt_in_does_not_enable_runtime_sidecars() {
    let _g = POLICY_GUARD.lock().unwrap_or_else(|err| err.into_inner());
    reset_policy();
    set_seqn_journal_enabled(true);
    set_seqn_journal_retention(4);

    assert!(seqn_journal_enabled());
    assert_eq!(seqn_journal_retention(), 4);

    let path = persistent_path("seqn_on");

    run_a_few_saves(&path, "seqn_on", 10);

    let journals = PhysicalMetadataFile::journal_paths_for_data_path(&path).expect("");
    assert!(journals.is_empty());

    reset_policy();
}

#[test]
fn recovery_handles_present_absent_and_corrupt_binary() {
    let _g = POLICY_GUARD.lock().unwrap_or_else(|err| err.into_inner());
    reset_policy();
    set_seqn_journal_enabled(true);
    set_seqn_journal_retention(4);
    {
        let path = persistent_path("seqn_present");
        let metadata = run_a_few_saves(&path, "present", 3);
        metadata.save_for_data_path(&path).expect("");
        metadata.save_for_data_path(&path).expect("");
        let (_, source) = PhysicalMetadataFile::load_for_data_path_with_source(&path).expect("");
        assert_eq!(source.as_str(), "binary");

        let binary = PhysicalMetadataFile::metadata_binary_path_for(&path);
        std::fs::write(&binary, b"not-valid-metadata-bytes").expect("");
        let (_, source) = PhysicalMetadataFile::load_for_data_path_with_source(&path).expect("");
        assert_eq!(source.as_str(), "binary_journal");
    }
    let path = persistent_path("seqn_absent");
    let result = PhysicalMetadataFile::load_for_data_path_with_source(&path);
    assert!(result.is_err());

    reset_policy();
}
