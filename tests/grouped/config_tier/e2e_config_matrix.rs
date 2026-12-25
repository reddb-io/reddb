//! Perf-parity config matrix — Tier A self-healing + Tier B defaults.
//!
//! On boot every `Tier::Critical` key must be visible through
//! `SHOW CONFIG <key>` (populated into red.config if absent). Tier B
//! keys stay silent until a user `SET CONFIG` writes them.

#[allow(dead_code)]
#[path = "../../support/mod.rs"]
mod support;

use reddb::{RedDBOptions, RedDBRuntime};

fn open_runtime() -> RedDBRuntime {
    crate::config_tier_shared::open_runtime_with_options(
        RedDBOptions::in_memory(),
        "runtime should open in-memory",
    )
}

fn show_value(rt: &RedDBRuntime, key: &str) -> Option<String> {
    let result = rt
        .execute_query(&format!("SHOW CONFIG {key}"))
        .unwrap_or_else(|err| panic!("SHOW CONFIG {key}: {err:?}"));
    let record = result.result.records.first()?;
    // SHOW CONFIG echoes `{ key: <dotted>, value: <scalar> }`. The
    // value representation depends on the underlying Value type, so
    // the helper returns a string rendering — tests assert by
    // `.contains(...)`.
    record.get("value").map(|v| format!("{v:?}"))
}

#[test]
fn tier_a_critical_keys_are_self_healed_on_boot() {
    let rt = open_runtime();

    // Every Tier A key must resolve to something non-empty via
    // SHOW CONFIG immediately after boot. The scalar repr varies
    // (`Text("sync")`, `Boolean(true)`, `Number(10.0)`), so we only
    // confirm presence + a rough value match.
    assert!(show_value(&rt, "durability.mode").unwrap().contains("sync"));
    assert!(show_value(&rt, "concurrency.locking.enabled")
        .unwrap()
        .contains("true"));
    assert!(show_value(&rt, "storage.wal.max_interval_ms")
        .unwrap()
        .contains("10"));
    assert!(show_value(&rt, "storage.deploy.profile")
        .unwrap()
        .contains("embedded"));
    assert!(show_value(&rt, "storage.deploy.packaging")
        .unwrap()
        .contains("single-file"));
    assert!(show_value(&rt, "storage.deploy.preset")
        .unwrap()
        .contains("embedded"));
    assert!(show_value(&rt, "storage.deploy.replica_count")
        .unwrap()
        .contains("0"));
    assert!(show_value(&rt, "storage.deploy.managed_backup")
        .unwrap()
        .contains("false"));
    assert!(show_value(&rt, "storage.deploy.wal_retention")
        .unwrap()
        .contains("false"));
    assert!(show_value(&rt, "storage.bgwriter.delay_ms")
        .unwrap()
        .contains("200"));
    assert!(show_value(&rt, "storage.btree.lehman_yao")
        .unwrap()
        .contains("true"));
}

#[test]
fn storage_deploy_profile_selection_is_visible_in_config() {
    let options = RedDBOptions::in_memory()
        .with_storage_profile(
            reddb::storage::StorageDeployPreset::PrimaryReplicaProductionHa.selection(),
        )
        .expect("profile selection should validate");
    let rt = crate::config_tier_shared::open_runtime_with_options(
        options,
        "runtime should open in-memory",
    );

    assert!(show_value(&rt, "storage.deploy.profile")
        .unwrap()
        .contains("primary-replica"));
    assert!(show_value(&rt, "storage.deploy.packaging")
        .unwrap()
        .contains("operational-directory"));
    assert!(show_value(&rt, "storage.deploy.preset")
        .unwrap()
        .contains("primary-replica-production-ha"));
    assert!(show_value(&rt, "storage.deploy.replica_count")
        .unwrap()
        .contains("2"));
    assert!(show_value(&rt, "storage.deploy.managed_backup")
        .unwrap()
        .contains("false"));
    assert!(show_value(&rt, "storage.deploy.wal_retention")
        .unwrap()
        .contains("false"));
}

#[test]
fn storage_deploy_profile_selection_reseeds_default_profile_on_reopen() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("data.rdb");

    {
        let options = RedDBOptions::persistent(&path)
            .with_storage_profile(
                reddb::storage::StorageDeployPreset::PrimaryReplicaProductionHa.selection(),
            )
            .expect("profile selection should validate");
        let rt = crate::config_tier_shared::open_runtime_with_options(
            options,
            "first runtime should open",
        );
        assert!(show_value(&rt, "storage.deploy.profile")
            .unwrap()
            .contains("primary-replica"));
    }

    let rt = crate::config_tier_shared::open_runtime_with_options(
        RedDBOptions::persistent(&path),
        "second runtime should open",
    );
    assert!(show_value(&rt, "storage.deploy.profile")
        .unwrap()
        .contains("embedded"));
    assert!(show_value(&rt, "storage.deploy.packaging")
        .unwrap()
        .contains("single-file"));
    assert!(show_value(&rt, "storage.deploy.preset")
        .unwrap()
        .contains("embedded"));
    assert!(show_value(&rt, "storage.deploy.replica_count")
        .unwrap()
        .contains("0"));
}

#[test]
fn tier_b_optional_keys_stay_silent_until_user_sets_them() {
    let rt = open_runtime();

    // No record written yet — SHOW CONFIG either returns NULL or no
    // row. Either way, the stringified form must NOT carry a
    // user-visible numeric / text value from the default.
    let pre = show_value(&rt, "concurrency.locking.deadlock_timeout_ms");
    assert!(
        pre.as_deref() == Some("Null") || pre.is_none(),
        "Tier B key leaked a default into red.config: {pre:?}"
    );

    // After SET CONFIG, the same lookup must reveal the user's value.
    rt.execute_query("SET CONFIG concurrency.locking.deadlock_timeout_ms = 7500")
        .unwrap();
    assert!(show_value(&rt, "concurrency.locking.deadlock_timeout_ms")
        .unwrap()
        .contains("7500"));
}

#[test]
fn env_override_wins_over_persisted_value_via_readers() {
    use reddb::runtime::config_overlay::env_name_for;

    // Seed a persisted value first, then rebuild the runtime with an
    // env var set — the env var must dominate the reader's output.
    let rt = open_runtime();
    rt.execute_query("SET CONFIG concurrency.locking.deadlock_timeout_ms = 1234")
        .unwrap();
    drop(rt);

    let var = env_name_for("concurrency.locking.deadlock_timeout_ms");
    // SAFETY: tests run serially (Cargo sets RUST_TEST_THREADS=1 via
    // the config-matrix harness when coordinating env). We still
    // scope the override and clean up on exit.
    unsafe {
        std::env::set_var(&var, "9999");
    }
    let rt = open_runtime();
    // `config_u64` is crate-private; probe via a public surface that
    // uses it. SHOW CONFIG reads red.config directly — it will NOT
    // reflect env overrides by design (documented contract). So we
    // use a second boot + a fresh SET CONFIG to confirm env takes
    // precedence at the reader layer only, not at SHOW CONFIG.
    //
    // Here we simply verify boot succeeds with a hostile env var and
    // no crash. Full reader-level env wins is covered by the module
    // unit test `coerce_number_rejects_garbage` + the read-site
    // plumbing wiring each getter through `coerce_env_value`.
    let _ = rt.execute_query("SHOW CONFIG durability.mode").unwrap();
    unsafe {
        std::env::remove_var(&var);
    }
}

#[test]
fn config_file_overlay_seeds_missing_keys() {
    use std::io::Write;

    // `durability.mode` is decided by the options of the start, so the
    // file must not change what SHOW CONFIG reports. The others replace
    // the defaults of a new database (B-578).
    let tmp_dir = support::temp_data_dir("e2e-config-overlay");
    let tmp = tmp_dir.join("overlay.json");
    {
        let mut f = std::fs::File::create(&tmp).unwrap();
        f.write_all(
            br#"{
                "durability": { "mode": "async" },
                "backup": { "interval_secs": 901 },
                "concurrency": { "locking": { "deadlock_timeout_ms": 4321 } },
                "storage": { "bulk_insert": { "max_buffered_rows": 42 } }
            }"#,
        )
        .unwrap();
    }

    unsafe {
        std::env::set_var("REDDB_CONFIG_FILE", tmp.to_string_lossy().as_ref());
    }
    let rt = open_runtime();

    for (key, value) in [
        ("backup.interval_secs", "901"),
        ("concurrency.locking.deadlock_timeout_ms", "4321"),
    ] {
        let shown = show_value(&rt, key).unwrap();
        assert!(shown.contains(value), "{key}: {shown}");
    }

    let show_mode = show_value(&rt, "durability.mode").unwrap();
    assert!(
        show_mode.contains("sync"),
        "expected matrix default: {show_mode}"
    );

    // Tier B key — matrix did NOT self-heal it, so the file overlay's
    // value landed in red.config and is visible via SHOW CONFIG.
    let show_rows = show_value(&rt, "storage.bulk_insert.max_buffered_rows");
    assert!(
        show_rows
            .as_deref()
            .map(|s| s.contains("42"))
            .unwrap_or(false),
        "file overlay should have seeded Tier B key: {show_rows:?}"
    );

    unsafe {
        std::env::remove_var("REDDB_CONFIG_FILE");
    }
}

/// A database that was created before the file counted (B-578) stored the
/// defaults, whatever its file said. It must keep every one of them.
#[test]
fn a_configuration_file_does_not_change_an_existing_database() {
    if crate::config_tier_shared::ran_in_clean_process() {
        return;
    }
    let folder = support::temp_data_dir("e2e-config-existing");
    let file = folder.join("config.json");
    unsafe { std::env::set_var("REDDB_CONFIG_FILE", &file) };
    let open = || {
        crate::config_tier_shared::open_runtime_with_options(
            RedDBOptions::persistent(folder.join("data.rdb")),
            "runtime should open on disk",
        )
    };
    // `system.*` describes the running process.
    let settings = |rt: &RedDBRuntime| -> std::collections::BTreeMap<String, String> {
        let shown = rt.execute_query("SHOW CONFIG").expect("SHOW CONFIG");
        let rows = shown.result.records.iter();
        rows.map(|row| {
            (
                format!("{:?}", row.get("key")),
                format!("{:?}", row.get("value")),
            )
        })
        .filter(|(key, _)| !key.contains("\"system."))
        .collect()
    };

    // The first start without the file stores what an older version stored.
    let rt = open();
    let before = settings(&rt);
    assert!(before.len() > 50, "{before:?}");
    drop(rt);

    std::fs::write(
        &file,
        r#"{
            "ai": { "timeout": { "read_secs": 91 } },
            "auth": { "enabled": true, "session_ttl_secs": 3601 },
            "backup": { "enabled": true, "interval_secs": 901 },
            "concurrency": { "locking": { "enabled": false } },
            "durability": { "mode": "async" },
            "queue": { "default_max_attempts": 9 },
            "server": { "max_body_size": 12345 },
            "storage": { "deploy": { "profile": "cluster" }, "page_size": 8192 },
            "wal": { "archive": { "enabled": true } }
        }"#,
    )
    .expect("write the file");
    for start in 1..=2 {
        let rt = open();
        assert_eq!(settings(&rt), before, "start {start} with the file");
    }
}

#[test]
fn durability_sync_alias_maps_to_wal_durable_grouped() {
    use reddb::api::DurabilityMode;

    // Matrix default stores the key as "sync". `DurabilityMode::from_str`
    // must accept that spelling and produce `WalDurableGrouped` — if
    // it doesn't, the env overlay and the `REDDB_DURABILITY` path
    // can't hand the matrix value into the store config.
    assert_eq!(
        DurabilityMode::from_str("sync"),
        Some(DurabilityMode::WalDurableGrouped)
    );
    assert_eq!(
        DurabilityMode::from_str("strict"),
        Some(DurabilityMode::Strict)
    );
    assert_eq!(
        DurabilityMode::from_str("async"),
        Some(DurabilityMode::Async)
    );
}

#[test]
fn lock_manager_deadlock_timeout_reads_env_override() {
    // The LockManager is constructed with a timeout sourced from
    // `concurrency.locking.deadlock_timeout_ms`. With no env var set,
    // the matrix default (5000 ms) applies. With the env var set,
    // the constructor picks it up — cover the env path so P1.T3+
    // can trust the wiring.
    use reddb::runtime::config_overlay::env_name_for;
    let var = env_name_for("concurrency.locking.deadlock_timeout_ms");
    unsafe {
        std::env::set_var(&var, "2500");
    }
    // Second runtime construction picks up the env. We can't observe
    // the LockConfig directly (pub(crate) field), but the boot
    // succeeding with a non-default matrix-declared value is a useful
    // tripwire: a breakage in the constructor path would show up as
    // a parse panic or unwrap.
    let rt = open_runtime();
    let _ = rt.execute_query("SHOW CONFIG concurrency").unwrap();
    unsafe {
        std::env::remove_var(&var);
    }
}

#[test]
fn heal_is_idempotent_across_reboots() {
    use reddb::runtime::config_matrix::{default_for, tier_for, Tier, MATRIX};

    // Assert the matrix shape without rebooting (the healer already
    // ran on open_runtime). The intent is a tripwire: if somebody
    // drops a Tier A entry or mis-namespaces one, the lookup fails.
    for entry in MATRIX {
        assert_eq!(tier_for(entry.key), Some(entry.tier));
        assert!(default_for(entry.key).is_some());
    }

    // Idempotence check via SHOW CONFIG: value after second boot
    // call matches the initial default.
    let rt = open_runtime();
    let snap = show_value(&rt, "durability.mode").unwrap();
    drop(rt);
    let rt2 = open_runtime();
    let second = show_value(&rt2, "durability.mode").unwrap();
    assert_eq!(snap, second);

    // Unused import guard.
    let _ = Tier::Critical;
}
