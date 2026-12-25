//! Aggregate readiness must reuse the health observation supplied by its caller.
use reddb_server::application::{NativeUseCases, RuntimeReadiness};
use reddb_server::{HealthReport, RedDBOptions, RedDBRuntime, StorageDeployPreset};

fn scalar_readiness(runtime: &RedDBRuntime) -> RuntimeReadiness {
    RuntimeReadiness {
        query: runtime.readiness_for_query(),
        query_serverless: runtime.readiness_for_query_serverless(),
        write: runtime.readiness_for_write(),
        write_serverless: runtime.readiness_for_write_serverless(),
        repair: runtime.readiness_for_repair(),
        repair_serverless: runtime.readiness_for_repair_serverless(),
    }
}

#[test]
fn catalog_health_and_readiness_preserve_scalar_decisions_across_profiles() {
    let directory = tempfile::tempdir().expect("temporary stores");
    let options = [
        RedDBOptions::in_memory(),
        RedDBOptions::persistent(directory.path().join("embedded.rdb"))
            .with_storage_profile(StorageDeployPreset::Embedded.selection())
            .expect("embedded profile"),
        RedDBOptions::persistent(directory.path().join("serverless.rdb"))
            .with_storage_profile(StorageDeployPreset::Serverless.selection())
            .expect("serverless profile"),
    ];
    for options in options {
        let runtime = RedDBRuntime::with_options(options).expect("runtime");
        runtime
            .execute_query("CREATE TABLE readiness_probe (value INT)")
            .expect("collection");
        let expected = scalar_readiness(&runtime);
        let native = NativeUseCases::new(&runtime);
        assert_eq!(native.readiness(), expected);
        let health = native.health();
        let shared = native.health_from_catalog(&runtime.catalog());
        assert_eq!(shared.state, health.state);
        assert_eq!(shared.diagnostics, health.diagnostics);
        let issues = |report: &HealthReport| {
            report
                .issues
                .iter()
                .map(|issue| (issue.component.clone(), issue.message.clone()))
                .collect::<Vec<_>>()
        };
        assert_eq!(issues(&shared), issues(&health));
        assert_eq!(native.readiness_from_health(&shared), expected);
    }
}

#[test]
fn supplied_unhealthy_report_is_not_replaced_by_another_health_check() {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    assert!(
        runtime.readiness_for_write(),
        "healthy baseline permits writes"
    );
    let native = NativeUseCases::new(&runtime);
    let readiness = native.readiness_from_health(&HealthReport::unhealthy("injected fault"));
    assert_eq!(
        readiness,
        RuntimeReadiness {
            query: false,
            query_serverless: false,
            write: false,
            write_serverless: false,
            repair: false,
            repair_serverless: false,
        },
        "readiness must use the supplied health state rather than recomputing it"
    );
}

#[test]
fn internal_metadata_keeps_large_registries_queryable() {
    let directory = tempfile::tempdir().unwrap();
    let options = RedDBOptions::persistent(directory.path().join("primary.rdb"))
        .with_storage_profile(StorageDeployPreset::PrimaryReplicaProductionHa.selection())
        .unwrap();
    let runtime = RedDBRuntime::with_options(options).unwrap();
    // Seed enough user collections to exceed the native registry sample limit (32)
    // so native_registry_complete is genuinely false while internal_record stays queryable.
    for index in 0..34 {
        runtime
            .execute_query(&format!("CREATE TABLE large_registry_{index} (id INT)"))
            .unwrap();
    }
    runtime.checkpoint().unwrap();
    let authority = runtime.physical_authority_status();
    assert_eq!(authority.preference, "internal_record");
    assert_eq!(authority.native_registry_complete, Some(false));
    assert!(!authority.native_bootstrap_ready);
    assert!(runtime.readiness_for_query());
    assert!(
        !NativeUseCases::new(&runtime)
            .readiness_from_health(&HealthReport::unhealthy("injected fault"))
            .query
    );
}

/// A start with a copy of the folder of a running server is a start after a kill.
#[cfg(not(windows))]
fn copy_folder(from: &std::path::Path, to: &std::path::Path) {
    std::fs::create_dir_all(to).expect("create folder");
    for entry in std::fs::read_dir(from).expect("read folder") {
        let entry = entry.expect("entry");
        let target = to.join(entry.file_name());
        if entry.file_type().expect("file type").is_dir() {
            copy_folder(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), target).expect("copy file");
        }
    }
}

// Windows doesn't let a server copy its own locked database file.
#[cfg(not(windows))]
#[test]
fn an_export_leaves_the_server_healthy() {
    for preset in [
        StorageDeployPreset::Embedded,
        StorageDeployPreset::Serverless,
        StorageDeployPreset::PrimaryReplicaDev,
    ] {
        let root = tempfile::tempdir().expect("temporary folder");
        let folder = root.path().join("data");
        std::fs::create_dir_all(&folder).expect("data folder");
        let options = |path: std::path::PathBuf| {
            RedDBOptions::persistent(path)
                .with_storage_profile(preset.selection())
                .expect("storage profile")
                .with_export_retention(2)
        };
        let check = |runtime: &RedDBRuntime, rows: usize, when: &str| {
            let health = NativeUseCases::new(runtime).health();
            assert!(
                health.is_healthy() && health.issues.is_empty(),
                "{preset:?}, {when}: {:?}",
                health.issues
            );
            let found = runtime.execute_query("SELECT id FROM items").expect("read");
            assert_eq!(found.result.records.len(), rows, "{preset:?}, {when}");
        };
        let runtime = RedDBRuntime::with_options(options(folder.join("data.rdb"))).expect("start");
        for sql in [
            "CREATE TABLE items (id INT, name TEXT)",
            "CREATE INDEX items_name ON items (name)",
            "INSERT INTO items (id, name) VALUES (1, 'one'), (2, 'two')",
            "INSERT INTO places VECTOR (dense, content) VALUES ([0.1, 0.2, 0.3], 'here')",
        ] {
            runtime.execute_query(sql).expect(sql);
        }

        // The third one replaces the first.
        for number in 1..=3 {
            let export = runtime
                .create_export(format!("copy{number}"))
                .expect("export");
            assert!(std::path::Path::new(&export.data_path).exists());
            check(&runtime, 2, &format!("after export {number}"));
        }
        runtime
            .execute_query("INSERT INTO items (id, name) VALUES (3, 'three')")
            .expect("insert after the export");
        check(&runtime, 3, "after a write");

        let killed = root.path().join("killed");
        copy_folder(&folder, &killed);
        let restarted =
            RedDBRuntime::with_options(options(killed.join("data.rdb"))).expect("start again");
        check(&restarted, 3, "after a kill");
    }
}
