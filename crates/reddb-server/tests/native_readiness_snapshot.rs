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
fn primary_uses_the_complete_internal_record_for_a_sampled_index_registry() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("primary.rdb");
    let open = || {
        RedDBRuntime::with_options(
            RedDBOptions::persistent(&path)
                .with_storage_profile(StorageDeployPreset::PrimaryReplicaProductionHa.selection())
                .unwrap(),
        )
        .unwrap()
    };
    let runtime = open();
    let columns = (0..33)
        .map(|i| format!("v{i} INT"))
        .collect::<Vec<_>>()
        .join(", ");
    runtime
        .execute_query(&format!("CREATE TABLE sampled ({columns})"))
        .unwrap();
    for i in 0..33 {
        runtime
            .execute_query(&format!("CREATE INDEX ix{i} ON sampled (v{i})"))
            .unwrap();
    }
    runtime.checkpoint().unwrap();
    drop(runtime);

    let reopened = open();
    let native = NativeUseCases::new(&reopened);
    let authority = native.physical_authority_status();
    assert_eq!(authority.preference, "internal_record");
    assert_eq!(authority.native_registry_complete, Some(false));
    assert!(!authority.native_bootstrap_ready);
    assert!(
        native.readiness().query,
        "{authority:?} {:?}",
        native.health().issues
    );
    assert!(
        !native
            .readiness_from_health(&HealthReport::unhealthy("fault"))
            .query
    );
    assert!(!native.readiness().query_serverless);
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
