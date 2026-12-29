#[allow(dead_code)]
#[path = "../../support/mod.rs"]
mod support;

use crate::config_tier_shared::ran_in_clean_process;
use reddb::{
    fold_dwb_into_wal_enabled, meta_json_sidecar_enabled, seqn_journal_enabled,
    seqn_journal_retention, shm_provisioning_enabled, tier_wiring, LayoutOverrides, LogDestination,
    RedDBOptions, RedDBRuntime, StorageLayout, DEFAULT_METADATA_JOURNAL_RETENTION,
    OPT_IN_METADATA_JOURNAL_RETENTION,
};

fn open_at_layout(prefix: &str, layout: StorageLayout) -> (RedDBRuntime, support::TempDbFile) {
    let guard = support::temp_db_file(prefix);
    let options = RedDBOptions::persistent(guard.path()).with_layout(layout);
    let rt = RedDBRuntime::with_options(options).expect("runtime opens");
    (rt, guard)
}

#[test]
fn minimal_tier_defaults_all_toggles_off() {
    if ran_in_clean_process() {
        return;
    }
    let (_rt, _path) = open_at_layout("minimal", StorageLayout::Minimal);

    assert!(!meta_json_sidecar_enabled(), "meta.json off for Minimal");
    assert!(!seqn_journal_enabled(), "seq-N journal off for Minimal");
    assert!(!shm_provisioning_enabled(), "-shm off for Minimal");
    assert!(!fold_dwb_into_wal_enabled(), "fold_dwb off for Minimal");

    let (audit, slow) = tier_wiring::current_log_destinations();
    assert_eq!(audit, LogDestination::Stderr, "minimal audit -> stderr");
    assert_eq!(slow, LogDestination::Stderr, "minimal slow -> stderr");
}

#[test]
fn standard_tier_provisions_shm_only() {
    if ran_in_clean_process() {
        return;
    }
    let (_rt, _path) = open_at_layout("standard", StorageLayout::Standard);

    assert!(!meta_json_sidecar_enabled(), "meta.json off for Standard");
    assert!(!seqn_journal_enabled(), "seq-N journal off for Standard");
    assert!(shm_provisioning_enabled(), "-shm ON for Standard");
    assert!(!fold_dwb_into_wal_enabled(), "fold_dwb off for Standard");
    assert_eq!(seqn_journal_retention(), OPT_IN_METADATA_JOURNAL_RETENTION);

    let (audit, slow) = tier_wiring::current_log_destinations();
    assert_eq!(audit, LogDestination::Stderr);
    assert_eq!(slow, LogDestination::Stderr);
}

#[test]
fn performance_tier_routes_logs_to_file() {
    if ran_in_clean_process() {
        return;
    }
    let (_rt, _path) = open_at_layout("performance", StorageLayout::Performance);

    assert!(shm_provisioning_enabled(), "-shm ON for Performance");
    assert!(!meta_json_sidecar_enabled());
    assert!(!seqn_journal_enabled());

    let (audit, slow) = tier_wiring::current_log_destinations();
    let audit_path = audit.file_path().expect("performance audit -> file");
    let slow_path = slow.file_path().expect("performance slow -> file");
    assert!(audit_path.ends_with("logs/audit.log"));
    assert!(slow_path.ends_with("logs/slow.log"));

    let logs_dir = audit_path.parent().unwrap();
    assert!(logs_dir.exists(), "logs dir {} created", logs_dir.display());
}

#[test]
fn max_tier_enables_all_toggles() {
    if ran_in_clean_process() {
        return;
    }
    let (_rt, _path) = open_at_layout("max", StorageLayout::Max);

    assert!(meta_json_sidecar_enabled(), "meta.json ON for Max");
    assert!(seqn_journal_enabled(), "seq-N journal ON for Max");
    assert!(shm_provisioning_enabled(), "-shm ON for Max");
    assert!(fold_dwb_into_wal_enabled(), "fold_dwb ON for Max");
    assert_eq!(
        seqn_journal_retention(),
        DEFAULT_METADATA_JOURNAL_RETENTION,
        "Max retention = 32"
    );

    let (audit, slow) = tier_wiring::current_log_destinations();
    assert!(matches!(audit, LogDestination::File(_)));
    assert!(matches!(slow, LogDestination::File(_)));
}

#[test]
fn layout_overrides_win_over_tier_default() {
    use reddb::LogRoutingOverrides;
    if ran_in_clean_process() {
        return;
    }
    let guard = support::temp_db_file("overrides");
    let override_dest = LogDestination::Syslog;
    let overrides = LayoutOverrides {
        logs: LogRoutingOverrides {
            audit_log: Some(override_dest.clone()),
            slow_log: Some(override_dest.clone()),
        },
        ..LayoutOverrides::default()
    };
    let options = RedDBOptions::persistent(guard.path())
        .with_layout(StorageLayout::Performance)
        .with_layout_overrides(overrides);
    let _rt = RedDBRuntime::with_options(options).expect("runtime opens");

    let (audit, slow) = tier_wiring::current_log_destinations();
    assert_eq!(audit, LogDestination::Syslog, "override beats tier default");
    assert_eq!(slow, LogDestination::Syslog);
}
