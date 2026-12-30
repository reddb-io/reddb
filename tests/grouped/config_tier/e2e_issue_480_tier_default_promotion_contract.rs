#[allow(dead_code)]
#[path = "../../support/mod.rs"]
mod support;

use reddb::{
    fold_dwb_into_wal_enabled, meta_json_sidecar_enabled, seqn_journal_enabled,
    shm_provisioning_enabled, tier_wiring, LogDestination, RedDBOptions, RedDBRuntime,
    StorageLayout,
};

fn reset_env() {
    std::env::remove_var("REDDB_META_JSON_SIDECAR");
    std::env::remove_var("REDDB_SEQN_JOURNAL");
    std::env::remove_var("REDDB_SEQN_JOURNAL_RETENTION");
    std::env::remove_var("REDDB_SHM_PROVISION");
    std::env::remove_var("REDDB_FOLD_DWB_INTO_WAL");
}

fn open_at_layout(prefix: &str, layout: StorageLayout) -> (support::TempDbFile, RedDBRuntime) {
    let db = support::temp_db_file(prefix);
    let options = RedDBOptions::persistent(db.path()).with_layout(layout);
    let rt = RedDBRuntime::with_options(options).expect("");
    (db, rt)
}

fn read_adr_0018() -> String {
    let path = std::path::Path::new(".red/adr/0018-tiered-storage-layout.md");
    std::fs::read_to_string(path).expect("")
}

#[test]
fn adr_0018_documents_four_objective_promotion_gates() {
    let adr = read_adr_0018();
    let section_anchor = "Promotion criteria for tier-default feature flags (gh-480)";
    assert!(adr.contains(section_anchor));
    assert!(adr.contains("One full release"));
    assert!(adr.contains("No perf regression on the standard benchmark set"));
    assert!(adr.contains("priority:urgent") && adr.contains("type:incident"));
    assert!(adr.contains("An ADR addendum"));
}

#[test]
fn adr_0018_documents_phase_grouping_a_b_c() {
    let adr = read_adr_0018();
    assert!(adr.contains("Phase A — cosmetic"));
    assert!(adr.contains("Phase B — pager substrate"));
    assert!(adr.contains("Phase C — catalog placement"));
}

#[test]
fn phase_a_performance_routes_logs_into_red_subdir() {
    if crate::config_tier_shared::ran_in_clean_process() {
        return;
    }
    let _rt = open_at_layout("phaseA_perf", StorageLayout::Performance);

    let (audit, slow) = tier_wiring::current_log_destinations();
    let audit_path = audit.file_path().expect("");
    let slow_path = slow.file_path().expect("");
    assert!(audit_path.ends_with("logs/audit.log"));
    assert!(slow_path.ends_with("logs/slow.log"));
}

#[test]
fn phase_a_max_routes_logs_into_red_subdir() {
    if crate::config_tier_shared::ran_in_clean_process() {
        return;
    }
    let _rt = open_at_layout("phaseA_max", StorageLayout::Max);

    let (audit, slow) = tier_wiring::current_log_destinations();
    assert!(matches!(audit, LogDestination::File(_)));
    assert!(matches!(slow, LogDestination::File(_)));
}

#[test]
fn phase_a_minimal_and_standard_keep_stderr() {
    if crate::config_tier_shared::ran_in_clean_process() {
        return;
    }
    let _rt = open_at_layout("phaseA_min", StorageLayout::Minimal);
    let (audit_min, slow_min) = tier_wiring::current_log_destinations();
    assert_eq!(audit_min, LogDestination::Stderr);
    assert_eq!(slow_min, LogDestination::Stderr);

    let _rt2 = open_at_layout("phaseA_std", StorageLayout::Standard);
    let (audit_std, slow_std) = tier_wiring::current_log_destinations();
    assert_eq!(audit_std, LogDestination::Stderr);
    assert_eq!(slow_std, LogDestination::Stderr);
}

#[test]
fn phase_b_shm_promoted_to_standard() {
    if crate::config_tier_shared::ran_in_clean_process() {
        return;
    }
    let _rt = open_at_layout("phaseB_shm_std", StorageLayout::Standard);
    assert!(shm_provisioning_enabled());
}

#[test]
fn phase_b_fold_dwb_into_wal_remains_max_only() {
    if crate::config_tier_shared::ran_in_clean_process() {
        return;
    }
    let _rt_std = open_at_layout("phaseB_fdw_std", StorageLayout::Standard);
    assert!(!fold_dwb_into_wal_enabled());

    reset_env();
    let _rt_max = open_at_layout("phaseB_fdw_max", StorageLayout::Max);
    assert!(fold_dwb_into_wal_enabled());
}

#[test]
fn meta_json_and_seqn_journal_remain_max_only() {
    if crate::config_tier_shared::ran_in_clean_process() {
        return;
    }
    let _rt_std = open_at_layout("aux_std", StorageLayout::Standard);
    assert!(!meta_json_sidecar_enabled());
    assert!(!seqn_journal_enabled());

    reset_env();
    let _rt_max = open_at_layout("aux_max", StorageLayout::Max);
    assert!(meta_json_sidecar_enabled());
    assert!(seqn_journal_enabled());
}

#[test]
fn phase_c_embed_catalog_in_datafile_not_yet_introduced() {
    let adr = read_adr_0018();
    assert!(adr.contains("embed_catalog_in_datafile"));
    assert!(adr.contains("has not been introduced yet") || adr.contains("forward placeholder"));
}

#[test]
fn promoted_phase_a_log_routing_override_remains_available() {
    use reddb::{LayoutOverrides, LogRoutingOverrides};
    if crate::config_tier_shared::ran_in_clean_process() {
        return;
    }

    let override_dest = LogDestination::Syslog;
    let overrides = LayoutOverrides {
        logs: LogRoutingOverrides {
            audit_log: Some(override_dest.clone()),
            slow_log: Some(override_dest.clone()),
        },
        ..LayoutOverrides::default()
    };
    let db = support::temp_db_file("override_phaseA");
    let options = RedDBOptions::persistent(db.path())
        .with_layout(StorageLayout::Performance)
        .with_layout_overrides(overrides);
    let _rt = RedDBRuntime::with_options(options).expect("");

    let (audit, slow) = tier_wiring::current_log_destinations();
    assert_eq!(audit, LogDestination::Syslog);
    assert_eq!(slow, LogDestination::Syslog);
}
