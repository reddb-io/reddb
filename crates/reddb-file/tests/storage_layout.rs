use std::path::{Path, PathBuf};

use serde::Deserialize;

use reddb_file::{
    LayoutOverrides, LayoutToggles, LogDestination, LogRoutingOverrides, StorageLayout,
    TieredLayoutPaths,
};

fn pb(s: &str) -> PathBuf {
    PathBuf::from(s)
}

fn toggles(
    wal: bool,
    idx: bool,
    cache: bool,
    snap: bool,
    blob: bool,
    tmp: bool,
    metrics: bool,
) -> LayoutToggles {
    LayoutToggles {
        dedicated_wal_dir: wal,
        dedicated_index_dir: idx,
        dedicated_cache_dir: cache,
        dedicated_snapshot_dir: snap,
        dedicated_blob_dir: blob,
        dedicated_temp_dir: tmp,
        dedicated_metrics_dir: metrics,
    }
}

#[test]
fn standard_layout_is_default_and_derives_stable_sidecar_paths() {
    let paths = TieredLayoutPaths::new(
        Path::new("data/main.rdb"),
        StorageLayout::default(),
        LayoutOverrides::default(),
    );
    assert_eq!(StorageLayout::default(), StorageLayout::Standard);
    assert_eq!(paths.data_file, Path::new("data/main.rdb"));
    assert_eq!(paths.support_dir, Path::new("data/main.rdb.red"));
    assert_eq!(paths.wal_file, Path::new("data/main.rdb-uwal"));
    assert_eq!(
        paths.logical_wal_file,
        Path::new("data/main.rdb.logical.wal")
    );
    assert_eq!(paths.snapshot_dir, Some(pb("data/main.rdb.red/snapshots")));
    assert_eq!(paths.index_dir, Some(pb("data/main.rdb.red/indexes")));
    assert_eq!((paths.cache_dir, paths.logs_dir), (None, None));
    assert_eq!(paths.audit_log_destination, LogDestination::Stderr);
    assert_eq!(paths.slow_log_destination, LogDestination::Stderr);
}

#[test]
fn layout_presets_expand_to_deterministic_toggles() {
    for (layout, expected) in [
        (
            StorageLayout::Minimal,
            toggles(false, false, false, false, false, false, false),
        ),
        (
            StorageLayout::Standard,
            toggles(false, true, false, true, false, false, false),
        ),
        (
            StorageLayout::Performance,
            toggles(true, true, true, true, true, false, false),
        ),
        (
            StorageLayout::Max,
            toggles(true, true, true, true, true, true, true),
        ),
    ] {
        assert_eq!(layout.expand(&LayoutOverrides::default()), expected);
    }
}

#[test]
fn overrides_apply_after_preset_expansion() {
    let overrides = LayoutOverrides {
        dedicated_wal_dir: Some(true),
        dedicated_index_dir: Some(false),
        dedicated_cache_dir: Some(true),
        dedicated_snapshot_dir: Some(false),
        dedicated_blob_dir: None,
        dedicated_temp_dir: Some(true),
        dedicated_metrics_dir: None,
        logs: LogRoutingOverrides::default(),
    };
    assert_eq!(
        StorageLayout::Standard.expand(&overrides),
        toggles(true, false, true, false, false, true, false)
    );
}

#[test]
fn minimal_layout_keeps_optional_tier_dirs_disabled() {
    let paths = TieredLayoutPaths::new(
        Path::new("main"),
        StorageLayout::Minimal,
        LayoutOverrides::default(),
    );
    assert_eq!(paths.support_dir, Path::new("main.red"));
    assert_eq!(paths.wal_file, Path::new("main.rdb-uwal"));
    assert_eq!(paths.logical_wal_file, Path::new("main.logical.wal"));
    assert_eq!(paths.temp_file, Path::new("main.rdb-tmp"));
    assert_eq!(
        (
            &paths.snapshot_dir,
            &paths.index_dir,
            &paths.cache_dir,
            &paths.blob_dir,
            &paths.metrics_dir,
            &paths.logs_dir
        ),
        (&None, &None, &None, &None, &None, &None)
    );
    assert_eq!(paths.audit_log_destination, LogDestination::Stderr);
    assert_eq!(paths.slow_log_destination, LogDestination::Stderr);
    assert!(paths.dirs_to_create().is_empty());
}

#[test]
fn max_layout_places_every_tier_under_support_dir() {
    let paths = TieredLayoutPaths::new(
        Path::new("/var/lib/reddb/main.rdb"),
        StorageLayout::Max,
        LayoutOverrides::default(),
    );
    assert_eq!(
        paths.wal_file,
        Path::new("/var/lib/reddb/main.rdb.red/wal/main.rdb-uwal")
    );
    assert_eq!(
        paths.logical_wal_file,
        Path::new("/var/lib/reddb/main.rdb.red/wal/main.rdb.logical.wal")
    );
    assert_eq!(
        paths.temp_file,
        Path::new("/var/lib/reddb/main.rdb.red/tmp/main.rdb-tmp")
    );
    assert_eq!(
        paths.snapshot_dir,
        Some(pb("/var/lib/reddb/main.rdb.red/snapshots"))
    );
    assert_eq!(
        paths.index_dir,
        Some(pb("/var/lib/reddb/main.rdb.red/indexes"))
    );
    assert_eq!(
        paths.cache_dir,
        Some(pb("/var/lib/reddb/main.rdb.red/cache"))
    );
    assert_eq!(
        paths.blob_dir,
        Some(pb("/var/lib/reddb/main.rdb.red/blobs"))
    );
    assert_eq!(
        paths.metrics_dir,
        Some(pb("/var/lib/reddb/main.rdb.red/metrics"))
    );
    assert_eq!(paths.logs_dir, Some(pb("/var/lib/reddb/main.rdb.red/logs")));
    assert_eq!(
        paths.audit_log_destination,
        LogDestination::File(pb("/var/lib/reddb/main.rdb.red/logs/audit.log"))
    );
    assert_eq!(
        paths.slow_log_destination,
        LogDestination::File(pb("/var/lib/reddb/main.rdb.red/logs/slow.log"))
    );
    assert_eq!(
        paths.dirs_to_create(),
        [
            "/var/lib/reddb",
            "/var/lib/reddb/main.rdb.red/blobs",
            "/var/lib/reddb/main.rdb.red/cache",
            "/var/lib/reddb/main.rdb.red/indexes",
            "/var/lib/reddb/main.rdb.red/logs",
            "/var/lib/reddb/main.rdb.red/metrics",
            "/var/lib/reddb/main.rdb.red/snapshots",
            "/var/lib/reddb/main.rdb.red/tmp",
            "/var/lib/reddb/main.rdb.red/wal",
        ]
        .into_iter()
        .map(pb)
        .collect::<Vec<_>>()
    );
}

#[test]
fn performance_layout_routes_audit_and_slow_logs_under_support_dir() {
    let paths = TieredLayoutPaths::new(
        Path::new("/srv/main.rdb"),
        StorageLayout::Performance,
        LayoutOverrides::default(),
    );
    assert_eq!(
        paths.audit_log_destination,
        LogDestination::File(pb("/srv/main.rdb.red/logs/audit.log"))
    );
    assert_eq!(
        paths.slow_log_destination,
        LogDestination::File(pb("/srv/main.rdb.red/logs/slow.log"))
    );
    assert_eq!(paths.logs_dir, Some(pb("/srv/main.rdb.red/logs")));
    assert!(paths
        .dirs_to_create()
        .contains(&pb("/srv/main.rdb.red/logs")));
}

#[test]
fn standard_layout_defaults_logs_to_stderr() {
    let paths = TieredLayoutPaths::new(
        Path::new("/srv/main.rdb"),
        StorageLayout::Standard,
        LayoutOverrides::default(),
    );
    assert_eq!(paths.audit_log_destination, LogDestination::Stderr);
    assert_eq!(paths.slow_log_destination, LogDestination::Stderr);
    assert_eq!(paths.logs_dir, None);
    assert_eq!(paths.audit_log_destination.describe(), "stderr");
}

#[test]
fn log_routing_overrides_replace_tier_defaults() {
    let overrides = LayoutOverrides {
        logs: LogRoutingOverrides {
            audit_log: Some(LogDestination::File(pb("/var/log/reddb/audit.log"))),
            slow_log: Some(LogDestination::Syslog),
        },
        ..Default::default()
    };
    let paths = TieredLayoutPaths::new(
        Path::new("/srv/main.rdb"),
        StorageLayout::Standard,
        overrides,
    );
    assert_eq!(
        paths.audit_log_destination,
        LogDestination::File(pb("/var/log/reddb/audit.log"))
    );
    assert_eq!(paths.slow_log_destination, LogDestination::Syslog);
    assert_eq!(paths.logs_dir, Some(pb("/srv/main.rdb.red/logs")));
    assert!(paths.dirs_to_create().contains(&pb("/var/log/reddb")));
}

#[test]
fn override_can_force_stderr_on_performance_tier() {
    let overrides = LayoutOverrides {
        logs: LogRoutingOverrides {
            audit_log: Some(LogDestination::Stderr),
            slow_log: Some(LogDestination::Stderr),
        },
        ..Default::default()
    };
    let paths = TieredLayoutPaths::new(
        Path::new("/srv/main.rdb"),
        StorageLayout::Performance,
        overrides,
    );
    assert_eq!(paths.audit_log_destination, LogDestination::Stderr);
    assert_eq!(paths.slow_log_destination, LogDestination::Stderr);
    assert_eq!(paths.logs_dir, None);
}

#[test]
fn serde_config_defaults_to_standard_and_accepts_overrides() {
    #[derive(Debug, Default, Deserialize)]
    struct Config {
        #[serde(default)]
        layout: StorageLayout,
        #[serde(default)]
        overrides: LayoutOverrides,
    }
    let default_cfg: Config = toml::from_str("").expect("empty config uses defaults");
    assert_eq!(
        (default_cfg.layout, default_cfg.overrides),
        (StorageLayout::Standard, LayoutOverrides::default())
    );

    let cfg: Config = toml::from_str(
        "layout = \"performance\"\n\n[overrides]\ndedicated_wal_dir = false\ndedicated_metrics_dir = true\n",
    )
    .expect("layout config parses");
    let toggles = cfg.layout.expand(&cfg.overrides);
    assert!(
        !toggles.dedicated_wal_dir && toggles.dedicated_metrics_dir && toggles.dedicated_cache_dir
    );
}
