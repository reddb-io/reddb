use std::sync::Mutex;
use std::time::Duration;

use reddb::{
    LayoutOverrides, LogDestination, LogRoutingOverrides, RedDBOptions, RedDBRuntime, StorageLayout,
};

#[allow(dead_code)]
#[path = "../../support/mod.rs"]
mod support;

static TIER_GUARD: Mutex<()> = Mutex::new(());

#[test]
fn embedded_databases_with_the_same_file_name_have_separate_audit_logs() {
    let first = support::temp_db_file("audit-first");
    let second = support::temp_db_file("audit-second");
    let open = |path: &std::path::Path| {
        RedDBRuntime::with_options(RedDBOptions::persistent(path)).unwrap()
    };
    let a = open(first.path());
    let b = open(second.path());
    assert_ne!(a.audit_log().path(), b.audit_log().path());

    for (rt, action) in [(&a, "test/first"), (&b, "test/second")] {
        rt.audit_log()
            .record(action, "operator", "db", "ok", reddb::json::Value::Null);
    }
    for rt in [&a, &b] {
        assert!(rt.audit_log().wait_idle(Duration::from_secs(2)));
    }
    for (rt, own, other) in [
        (&a, "test/first", "test/second"),
        (&b, "test/second", "test/first"),
    ] {
        let log = std::fs::read_to_string(rt.audit_log().path()).unwrap();
        assert!(log.contains(own));
        assert!(!log.contains(other));
    }
}

#[test]
fn performance_tier_creates_slow_log_file_under_support_dir() {
    let _g = TIER_GUARD.lock().unwrap_or_else(|err| err.into_inner());
    let data = support::temp_db_file("audit-slow-perf");
    let options = RedDBOptions::persistent(data.path()).with_layout(StorageLayout::Performance);
    let (_, paths) = options.resolve_tiered_layout().unwrap();
    let rt = RedDBRuntime::with_options(options).expect("runtime opens");

    let audit_path = paths
        .audit_log_destination
        .file_path()
        .expect("Performance audit -> File(_)")
        .to_path_buf();
    assert_eq!(rt.audit_log().path(), audit_path);
    let slow_path = paths
        .slow_log_destination
        .file_path()
        .expect("Performance slow -> File(_)")
        .to_path_buf();

    assert!(
        slow_path.exists(),
        "slow log file missing at {}",
        slow_path.display()
    );
    assert!(
        slow_path.ends_with("logs/slow.log"),
        "slow log not under logs/: {}",
        slow_path.display()
    );

    assert!(rt.audit_log().wait_idle(Duration::from_secs(2)));
    assert!(
        audit_path.exists(),
        "audit log file missing at {}",
        audit_path.display()
    );
    assert!(
        audit_path.ends_with("logs/audit.log"),
        "audit log not under logs/: {}",
        audit_path.display()
    );

    assert_eq!(audit_path.parent(), slow_path.parent());
}

#[test]
fn syslog_override_falls_back_without_panicking() {
    let _g = TIER_GUARD.lock().unwrap_or_else(|err| err.into_inner());
    let data = support::temp_db_file("audit-slow-syslog");
    let overrides = LayoutOverrides {
        logs: LogRoutingOverrides {
            audit_log: Some(LogDestination::Syslog),
            slow_log: Some(LogDestination::Syslog),
        },
        ..LayoutOverrides::default()
    };
    let options = RedDBOptions::persistent(data.path())
        .with_layout(StorageLayout::Performance)
        .with_layout_overrides(overrides);
    let _rt = RedDBRuntime::with_options(options).expect("runtime opens with syslog override");
}
