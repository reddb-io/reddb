use std::sync::Arc;

use reddb_file::{DurableControlPlaneKind, FileControlPlaneLog};

use crate::application::ports::RuntimeEntityPort;
use crate::auth::{AuthConfig, AuthStore};
use crate::cluster::{
    ClusterCatalogEvent, ClusterConfig, ClusterPeerInfo, LiveClusterCoordinator,
    WireRangeOwnership, PRODUCTION_HASH_SLOT_COUNT,
};
use crate::grpc::{GrpcServerOptions, RedDBGrpcServer};
use crate::replication::supervisor::{
    SupervisorConfig, SupervisorMode, SupervisorNode, SupervisorPeer,
};
use crate::replication::{CommitPolicy, FailoverProfile};
use crate::runtime::RedDBRuntime;

#[test]
fn b67_owned_ttl_sweep_is_not_starved_by_earlier_mirror_deadlines() {
    let dir = tempfile::tempdir().expect("");
    let db_path = dir.path().join("starvation.rdb");
    let cp_path = dir.path().join("control_plane.log");
    let tokio_rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("");
    let rt = RedDBRuntime::with_options(crate::RedDBOptions::persistent(&db_path)).expect("");
    let peers = vec![
        ClusterPeerInfo::data(
            "node-1",
            "http://127.0.0.1:19401",
            "http://127.0.0.1:19501",
            "",
        ),
        ClusterPeerInfo::data(
            "node-2",
            "http://127.0.0.1:19402",
            "http://127.0.0.1:19502",
            "",
        ),
    ];
    let sup_peers: Vec<_> = peers
        .iter()
        .map(ClusterPeerInfo::to_supervisor_peer)
        .collect();
    let sup_cfg = SupervisorConfig::from_failover_profile(
        "node-1",
        "http://127.0.0.1:19401",
        sup_peers,
        FailoverProfile::AGGRESSIVE,
    )
    .with_mode(SupervisorMode::ShardedCluster);
    let supervisor = SupervisorNode::new_data(rt.clone(), sup_cfg);
    let cluster_cfg = ClusterConfig::new(
        "b67-starvation-cluster",
        "node-1",
        "http://127.0.0.1:19401",
        "http://127.0.0.1:19501",
        "",
        peers,
    )
    .with_replication_factor(2)
    .with_ranges_per_collection(2);
    let coordinator = LiveClusterCoordinator::new(cluster_cfg, Arc::clone(&supervisor));
    coordinator
        .attach_runtime(rt.clone(), tokio_rt.handle().clone())
        .expect("");
    rt.exec("CREATE KV starve_kv");
    let split = PRODUCTION_HASH_SLOT_COUNT / 2;
    let cp_log = FileControlPlaneLog::new(&cp_path);
    let payload = serde_json::to_vec(&ClusterCatalogEvent::EstablishCollection {
        collection: "starve_kv".into(),
        shard_column: "key".into(),
        shard_key_mode: "hash".into(),
        ranges: vec![
            WireRangeOwnership {
                collection: "starve_kv".into(),
                range_id: 1,
                slot_start: 0,
                slot_end: split,
                owner_id: "node-2".into(),
                hot_mirror_replicas: vec!["node-1".to_string()],
                replication_factor: 2,
                ownership_epoch: 1,
                catalog_version: 1,
                shard_key_mode: "hash".into(),
            },
            WireRangeOwnership {
                collection: "starve_kv".into(),
                range_id: 2,
                slot_start: split,
                slot_end: PRODUCTION_HASH_SLOT_COUNT,
                owner_id: "node-1".into(),
                hot_mirror_replicas: vec!["node-2".to_string()],
                replication_factor: 2,
                ownership_epoch: 1,
                catalog_version: 1,
                shard_key_mode: "hash".into(),
            },
        ],
        time_bucket_ns: None,
    })
    .expect("");
    let entry = cp_log
        .append(1, DurableControlPlaneKind::OwnershipTransition, payload)
        .expect("");
    cp_log.commit_entry(&entry).expect("");
    coordinator.sync_from_control_log(&cp_log);
    let mut mirror_keys = Vec::new();
    let mut owned_keys = Vec::new();
    for idx in 0..400 {
        let key = format!("k_{idx:04}");
        let slot = crate::cluster::hash_shard_key_to_slot(key.as_bytes()).value();
        if slot < split && mirror_keys.len() < 80 {
            mirror_keys.push(key);
        } else if slot >= split && owned_keys.len() < 5 {
            owned_keys.push(key);
        }
        if mirror_keys.len() == 80 && owned_keys.len() == 5 {
            break;
        }
    }
    assert_eq!(mirror_keys.len(), 80);
    assert_eq!(owned_keys.len(), 5);
    let store = rt.db().store();
    for (i, key) in mirror_keys.iter().enumerate() {
        rt.exec(&format!("KV PUT starve_kv.{key} = 'm'"));
        let (_, id) = rt.get_kv("starve_kv", key).expect("").expect("");
        let mut meta = crate::storage::unified::Metadata::new();
        meta.set(
            "_expires_at",
            crate::storage::unified::MetadataValue::Timestamp(1_000 + i as u64),
        );
        store.set_metadata("starve_kv", id, meta).expect("");
    }
    for (i, key) in owned_keys.iter().enumerate() {
        rt.exec(&format!("KV PUT starve_kv.{key} = 'o'"));
        let (_, id) = rt.get_kv("starve_kv", key).expect("").expect("");
        let mut meta = crate::storage::unified::Metadata::new();
        meta.set(
            "_expires_at",
            crate::storage::unified::MetadataValue::Timestamp(2_000 + i as u64),
        );
        store.set_metadata("starve_kv", id, meta).expect("");
    }
    let swept = rt.sweep_individual_ttl_tick_at(8, 5_000);
    assert_eq!(swept, 5);
    let manager = store.get_collection("starve_kv").expect("");
    let visible_remaining = manager.scan(None, |_| true).len();
    assert_eq!(visible_remaining, 80);
    supervisor.stop();
}

#[test]
fn b67_three_node_cluster_replicated_ttl_sweep_clears_all_mirrors_and_persists_across_restart() {
    let dir = tempfile::tempdir().expect("");
    let node_ids = ["n1", "n2", "n3"];
    let db_paths: Vec<_> = (0..3)
        .map(|i| dir.path().join(format!("{}.rdb", node_ids[i])))
        .collect();
    let cluster_rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .expect("");
    cluster_rt.block_on(async {
        let mut listeners = Vec::new();
        let mut addrs = Vec::new();
        for _ in 0..3 {
            let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("");
            addrs.push(listener.local_addr().expect("").to_string());
            listeners.push(listener);
        }
        let urls: Vec<String> = addrs.iter().map(|a| format!("http://{a}")).collect();
        let all_cluster_peers: Vec<ClusterPeerInfo> = (0..3)
            .map(|i| ClusterPeerInfo::data(node_ids[i], &urls[i], "", ""))
            .collect();
        let all_sup_peers: Vec<SupervisorPeer> = (0..3)
            .map(|i| SupervisorPeer::data(node_ids[i], &urls[i]))
            .collect();
        let cp_path = dir.path().join("control_plane.log");
        let n_ranges: u16 = 6;
        let stride = PRODUCTION_HASH_SLOT_COUNT / n_ranges;
        let mut ranges = Vec::new();
        for idx in 0..n_ranges {
            let slot_start = idx * stride;
            let slot_end = if idx + 1 == n_ranges {
                PRODUCTION_HASH_SLOT_COUNT
            } else {
                (idx + 1) * stride
            };
            let owner_idx = (idx as usize) % 3;
            let r1 = (owner_idx + 1) % 3;
            let r2 = (owner_idx + 2) % 3;
            ranges.push(WireRangeOwnership {
                collection: "bench_kv".into(),
                range_id: u64::from(idx) + 1,
                slot_start,
                slot_end,
                owner_id: node_ids[owner_idx].to_string(),
                hot_mirror_replicas: vec![node_ids[r1].to_string(), node_ids[r2].to_string()],
                replication_factor: 3,
                ownership_epoch: 1,
                catalog_version: 1,
                shard_key_mode: "hash".into(),
            });
        }
        let cp_log = FileControlPlaneLog::new(&cp_path);
        let payload = serde_json::to_vec(&ClusterCatalogEvent::EstablishCollection {
            collection: "bench_kv".into(),
            shard_column: "key".into(),
            shard_key_mode: "hash".into(),
            ranges,
            time_bucket_ns: None,
        })
        .expect("");
        let cp_entry = cp_log
            .append(1, DurableControlPlaneKind::OwnershipTransition, payload)
            .expect("");
        cp_log.commit_entry(&cp_entry).expect("");
        let mut runtimes = Vec::new();
        let mut coords = Vec::new();
        let mut supervisors = Vec::new();
        let mut servers = Vec::new();
        for (i, listener) in listeners.into_iter().enumerate() {
            let mut rt = RedDBRuntime::with_options(
                crate::RedDBOptions::persistent(&db_paths[i])
                    .with_storage_profile(crate::StorageDeployPreset::Cluster.selection())
                    .expect(""),
            )
            .expect("");
            rt.stop_background_tasks_for_test();
            let sup_cfg = SupervisorConfig::from_failover_profile(
                node_ids[i],
                &urls[i],
                all_sup_peers.clone(),
                FailoverProfile::AGGRESSIVE,
            )
            .with_mode(SupervisorMode::ShardedCluster);
            let sup = SupervisorNode::new_data(rt.clone(), sup_cfg);
            let mut cfg = ClusterConfig::new(
                "b67-3n-ttl-cluster",
                node_ids[i],
                &urls[i],
                "",
                "",
                all_cluster_peers.clone(),
            );
            cfg.default_commit_policy = CommitPolicy::Quorum;
            let coord = LiveClusterCoordinator::new(cfg, Arc::clone(&sup));
            coord
                .attach_runtime(rt.clone(), tokio::runtime::Handle::current())
                .expect("");
            coord.sync_from_control_log(&cp_log);
            rt.exec("CREATE KV bench_kv");
            let server = RedDBGrpcServer::with_options(
                rt.clone(),
                GrpcServerOptions {
                    bind_addr: addrs[i].clone(),
                    tls: None,
                },
                Arc::new(AuthStore::new(AuthConfig {
                    require_auth: false,
                    ..AuthConfig::default()
                })),
            )
            .with_supervisor(Arc::clone(&sup));
            let task = tokio::spawn(async move {
                let _ = server.serve_on(listener).await;
            });
            runtimes.push(rt);
            coords.push(coord);
            supervisors.push(sup);
            servers.push(task);
        }
        let coord0 = Arc::clone(&coords[0]);
        tokio::task::spawn_blocking(move || {
            for i in 0..30usize {
                let sql = format!("KV PUT bench_kv.ttl_{i:02} = 'v_{i}' EXPIRE 2s");
                coord0
                    .intercept_query(&sql, &[], Some(CommitPolicy::Quorum), 0, false)
                    .expect("");
            }
            coord0
                .intercept_query(
                    "KV PUT bench_kv.ttl_z = 'keep'",
                    &[],
                    Some(CommitPolicy::Quorum),
                    0,
                    false,
                )
                .expect("");
        })
        .await
        .expect("");
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        loop {
            let counts: Vec<usize> = runtimes
                .iter()
                .map(|rt| {
                    rt.db()
                        .store()
                        .get_collection("bench_kv")
                        .map_or(0, |m| m.count())
                })
                .collect();
            if counts == vec![31, 31, 31] {
                break;
            }
            assert!(std::time::Instant::now() < deadline);
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        let future_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64
            + 10_000;
        let mut total_swept = 0u64;
        for rt in &runtimes {
            let rt_clone = rt.clone();
            let swept = tokio::task::spawn_blocking(move || {
                rt_clone.sweep_individual_ttl_tick_at(256, future_ms)
            })
            .await
            .expect("");
            total_swept += swept;
        }
        assert_eq!(total_swept, 30);
        let converge_deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        loop {
            let visible_counts: Vec<usize> = runtimes
                .iter()
                .map(|rt| {
                    rt.db()
                        .store()
                        .get_collection("bench_kv")
                        .map_or(0, |m| m.scan(None, |_| true).len())
                })
                .collect();
            if visible_counts == vec![1, 1, 1] {
                break;
            }
            assert!(std::time::Instant::now() < converge_deadline);
            tokio::time::sleep(std::time::Duration::from_millis(25)).await;
        }
        for task in servers {
            task.abort();
            let _ = task.await;
        }
        for sup in &supervisors {
            sup.stop();
        }
        for rt in &runtimes {
            rt.checkpoint().expect("");
            rt.graceful_shutdown(true).expect("");
            rt.detach_cluster_coordinator();
        }
        drop(coords);
        drop(supervisors);
        drop(runtimes);
    });
    cluster_rt.shutdown_timeout(std::time::Duration::from_secs(2));
    for (i, path) in db_paths.iter().enumerate() {
        let reopened = RedDBRuntime::with_options(
            crate::RedDBOptions::persistent(path)
                .with_storage_profile(crate::StorageDeployPreset::Cluster.selection())
                .expect(""),
        )
        .unwrap_or_else(|err| panic!("{} {err}", node_ids[i]));
        let manager = reopened.db().store().get_collection("bench_kv").expect("");
        let visible_count = manager.scan(None, |_| true).len();
        assert_eq!(visible_count, 1);
        assert_eq!(manager.scheduled_metadata_expiry_count(), 0);
        let list = reopened.rows("KV LIST bench_kv PREFIX ttl_");
        assert_eq!(list.len(), 1);
        assert_eq!(list[0].get("key"), Some(&reddb_types::Value::text("ttl_z")));
        let sql_rows = reopened.rows("SELECT key, value FROM bench_kv ORDER BY key");
        assert_eq!(sql_rows.len(), 1);
        assert_eq!(
            sql_rows[0].get("key"),
            Some(&reddb_types::Value::text("ttl_z"))
        );
        assert_eq!(reopened.get_kv("bench_kv", "ttl_00").expect(""), None);
        reopened.graceful_shutdown(true).expect("");
    }
}
