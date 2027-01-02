use reddb_types::Value;

use crate::api::RedDBError;
use crate::ec::config::{EcFieldConfig, EcMode, EcReducer};
use crate::ec::RedDBRuntimeEcExt;
use crate::replication::{CausalBookmark, ReplicationConfig};
use crate::runtime::RedDBRuntime;
use crate::server_ports::RedDBRuntimeServerInternalExt;
use crate::{RedDBOptions, StorageDeployPreset};

fn create_items(runtime: &RedDBRuntime, tenant: &str) {
    crate::runtime::mvcc::set_current_tenant(tenant.into());
    let created = runtime.execute_query("CREATE TABLE items (id INT PRIMARY KEY, tag TEXT)");
    crate::runtime::mvcc::clear_current_tenant();
    created.expect("");
}

fn online_swap(options: impl Fn(&std::path::Path) -> RedDBOptions) {
    let dir = tempfile::tempdir().expect("");
    let replica_path = dir.path().join("replica.rdb");
    let pending_path = reddb_file::layout::rebootstrap_pending_path(&replica_path);
    {
        let seed_v1 = RedDBRuntime::with_options(options(&replica_path)).expect("");
        for sql in [
            r#"SET CONFIG ec.wallets.fields = '["balance", "retired"]'"#,
            "SET CONFIG ec.wallets.balance.reducer = 'max'",
            "SET CONFIG ec.wallets.balance.interval_secs = 3600",
            "SET CONFIG ec.wallets.retired.mode = 'sync'",
        ] {
            seed_v1.execute_query(sql).expect(sql);
        }
        create_items(&seed_v1, "globex");
        seed_v1.exec("INSERT INTO items (id, tag) VALUES (1, 'v1-old')");
        seed_v1.checkpoint().expect("");
        for id in 2..=40 {
            seed_v1.exec(&format!(
                "INSERT INTO items (id, tag) VALUES ({id}, 'v1-late')"
            ));
        }
    }
    let wallet = {
        let seed_v2 = RedDBRuntime::with_options(options(&pending_path)).expect("");
        for sql in [
            r#"SET CONFIG ec.wallets.fields = '["balance", "arrivals"]'"#,
            "SET CONFIG ec.wallets.balance.mode = 'sync'",
            "SET CONFIG ec.wallets.balance.reducer = 'min'",
            "SET CONFIG ec.wallets.balance.interval_secs = 7200",
            "SET CONFIG ec.wallets.arrivals.interval_secs = 1800",
        ] {
            seed_v2.execute_query(sql).expect(sql);
        }
        let wallet = seed_v2
            .db()
            .row("wallets", vec![("arrivals", Value::Float(10.0))])
            .save()
            .expect("")
            .raw();
        seed_v2
            .ec_add("wallets", "arrivals", wallet, 7.0, None)
            .expect("");
        create_items(&seed_v2, "acme");
        seed_v2.exec("INSERT INTO items (id, tag) VALUES (42, 'v2-fresh')");
        seed_v2.db().store().set_config_tree(
            "replication",
            &crate::json!({
                "last_applied_lsn": 25,
                "rebootstrap_snapshot_token": "tok-online-25",
            }),
        );
        seed_v2.checkpoint().expect("");
        wallet
    };
    reddb_file::write_rebootstrap_ready_marker(
        &replica_path,
        &reddb_file::ReplicaRebootstrapReadyMarker {
            pending_path: pending_path.clone(),
            checkpoint_lsn: 25,
            timeline: reddb_file::TimelineId(2),
        },
    )
    .expect("");
    reddb_file::discard_ready_rebootstrap_marker(&replica_path).expect("");
    let runtime = RedDBRuntime::with_options(
        options(&replica_path)
            .with_replication(ReplicationConfig::replica("127.0.0.1:1"))
            .with_replica_loop_enabled(false),
    )
    .expect("");
    let registry = runtime.ec_registry();
    let worker = runtime.ec_worker();
    assert!(!worker.is_running());
    let mut manual = EcFieldConfig::new("wallets", "manual");
    manual.mode = EcMode::Sync;
    runtime.ec_register_field(manual);
    let check_previous = || {
        let balance = registry.get("wallets", "balance").expect("");
        assert_eq!(balance.mode, EcMode::Async);
        assert_eq!(balance.reducer, EcReducer::Max);
        assert_eq!(balance.consolidation_interval_secs, 3600);
        assert!(registry.is_ec_field("wallets", "retired"));
        assert!(registry.is_ec_field("wallets", "manual"));
        assert!(!registry.is_ec_field("wallets", "arrivals"));
        assert!(!worker.is_running());
    };
    check_previous();
    assert_eq!(runtime.adopt_replication_term(5).expect(""), 5);
    reddb_file::write_rebootstrap_ready_marker(
        &replica_path,
        &reddb_file::ReplicaRebootstrapReadyMarker {
            pending_path: pending_path.clone(),
            checkpoint_lsn: 25,
            timeline: reddb_file::TimelineId(2),
        },
    )
    .expect("");
    let good_copy = dir.path().join("good-copy.rdb");
    std::fs::rename(&pending_path, &good_copy).expect("");
    crate::storage::EmbeddedRdbArtifact::create_with_snapshot(&pending_path, b"RDST broken")
        .expect("");
    runtime
        .complete_online_rebootstrap(25)
        .expect_err("a broken copy cannot be opened");
    check_previous();
    let kept_rows = runtime.exec("SELECT id, tag FROM items WHERE id = 1");
    assert_eq!(kept_rows.result.records.len(), 1);
    assert_eq!(
        kept_rows.result.records[0].get("tag"),
        Some(&Value::text("v1-old"))
    );
    let all_rows = |when: &str| {
        let rows = runtime.execute_query("SELECT id FROM items");
        rows.unwrap_or_else(|error| panic!("{when}: {error}"))
            .result
            .records
            .len()
    };
    assert_eq!(all_rows("after a failed switch"), 40);
    let owner = || crate::runtime::red_schema::collection_creator(&runtime.db(), "items");
    assert_eq!(owner(), Some(Some("globex".to_string())));
    assert!(runtime.db_causal().is_err());
    assert!(!reddb_file::layout::rebootstrap_ready_marker_path(&replica_path).exists());
    assert!(!reddb_file::layout::rebootstrap_previous_path(&replica_path).exists());
    std::fs::rename(&good_copy, &pending_path).expect("");
    reddb_file::write_rebootstrap_ready_marker(
        &replica_path,
        &reddb_file::ReplicaRebootstrapReadyMarker {
            pending_path,
            checkpoint_lsn: 25,
            timeline: reddb_file::TimelineId(2),
        },
    )
    .expect("");
    runtime.inner.db.begin_rebootstrap();
    assert!(runtime.is_rebootstrapping());
    let pre_rows = runtime.exec("SELECT id, tag FROM items WHERE id = 1");
    assert_eq!(pre_rows.result.records.len(), 1);
    assert_eq!(
        pre_rows.result.records[0].get("tag"),
        Some(&Value::text("v1-old"))
    );
    assert!(runtime.db_causal().is_err());
    let causal_err = runtime
        .wait_for_causal_replay(
            &CausalBookmark::new(5, 1),
            std::time::Duration::from_millis(20),
        )
        .expect_err("causal wait must refuse during rebootstrap");
    assert!(causal_err.to_string().contains("re-bootstrapping"));
    let outcome = runtime.complete_online_rebootstrap(25).expect("");
    assert_eq!(outcome.checkpoint_lsn, 25);
    assert_eq!(outcome.timeline, reddb_file::TimelineId(2));
    assert_eq!(outcome.snapshot_token.as_deref(), Some("tok-online-25"));
    assert!(!runtime.is_rebootstrapping());
    assert!(runtime.db_causal().is_ok());
    let balance = registry.get("wallets", "balance").expect("");
    assert_eq!(balance.mode, EcMode::Sync);
    assert_eq!(balance.reducer, EcReducer::Min);
    assert_eq!(balance.consolidation_interval_secs, 7200);
    assert!(!registry.is_ec_field("wallets", "retired"));
    assert!(registry.is_ec_field("wallets", "manual"));
    let deferred = registry.async_configs();
    assert_eq!(deferred.len(), 1);
    assert_eq!(deferred[0].field, "arrivals");
    assert_eq!(deferred[0].consolidation_interval_secs, 1800);
    assert!(!worker.is_running());
    assert!(matches!(
        runtime.ec_consolidate("wallets", "arrivals", Some(wallet)),
        Err(RedDBError::ReadOnly(_))
    ));
    let status = runtime.ec_status("wallets", "arrivals", wallet);
    assert_eq!(status.consolidated, 10.0);
    assert_eq!(
        (status.pending_transactions, status.pending_value),
        (1, 7.0)
    );
    assert_eq!(runtime.current_replication_term(), 5);
    let old_lookup = runtime.exec("SELECT id FROM items WHERE id = 1");
    assert_eq!(old_lookup.result.records.len(), 0);
    assert_eq!(all_rows("after the switch"), 1);
    assert_eq!(owner(), Some(Some("acme".to_string())));
    let new_lookup = runtime.exec("SELECT id, tag FROM items WHERE id = 42");
    assert_eq!(new_lookup.result.records.len(), 1);
    assert_eq!(
        new_lookup.result.records[0].get("tag"),
        Some(&Value::text("v2-fresh"))
    );
}

#[test]
fn online_swapdb_rebootstrap_refuses_causal_serves_noncausal_and_preserves_term() {
    online_swap(|path| {
        RedDBOptions::persistent(path)
            .with_storage_profile(StorageDeployPreset::PrimaryReplicaDev.selection())
            .expect("")
    });
}

#[test]
fn online_swapdb_rebootstrap_works_with_single_file_storage() {
    online_swap(|path| RedDBOptions::persistent(path).with_bounded_disk_residency(false));
}

#[test]
fn online_swapdb_rebootstrap_works_with_four_logs() {
    online_swap(|path| {
        let mut options = RedDBOptions::persistent(path)
            .with_storage_profile(StorageDeployPreset::PrimaryReplicaDev.selection())
            .expect("");
        options.wal_lanes = Some(4);
        options
    });
}
