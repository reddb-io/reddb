#[path = "support/runtime_ext.rs"]
mod runtime_ext;
use runtime_ext::RuntimeTestExt;
use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use reddb_server::auth::{AuthConfig, AuthStore};
use reddb_server::replication::ReplicationConfig;
use reddb_server::storage::StorageDeployPreset;
use reddb_server::{GrpcServerOptions, RedDBGrpcServer, RedDBOptions, RedDBRuntime};

const ROWS: usize = 40;

fn body(row: usize) -> String {
    let mut state = row as u64 + 1;
    (0..32_768)
        .map(|_| {
            state = state
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1);
            format!("{state:016x}")
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_new_replica_copies_more_than_one_message_can_hold() {
    let directory = tempfile::tempdir().expect("");
    let primary_path = directory.path().join("primary.rdb");
    let replica_path = directory.path().join("replica.rdb");
    let primary = RedDBRuntime::with_options(
        RedDBOptions::persistent(&primary_path).with_replication(ReplicationConfig::primary()),
    )
    .expect("");
    primary.exec("CREATE TABLE big (id INTEGER, body TEXT)");
    for row in 0..ROWS {
        primary.exec(&format!(
            "INSERT INTO big (id, body) VALUES ({row}, '{}')",
            body(row)
        ));
    }
    primary.checkpoint().expect("");
    let size = std::fs::metadata(&primary_path).expect("").len();
    assert!(size > 16 * 1024 * 1024);

    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("");
    let address = listener.local_addr().expect("");
    let server = RedDBGrpcServer::with_options(
        primary.clone(),
        GrpcServerOptions {
            bind_addr: address.to_string(),
            tls: None,
        },
        Arc::new(AuthStore::new(AuthConfig::default())),
    );
    let server = tokio::spawn(async move { server.serve_on(listener).await.expect("") });
    let part = directory.path().join("replica.rdb.first-copy-abc123");
    std::fs::write(&part, vec![7u8; 1024 * 1024]).expect("");

    let rows = tokio::time::timeout(
        Duration::from_secs(120),
        tokio::task::spawn_blocking(move || {
            let replica = RedDBRuntime::with_options(
                RedDBOptions::persistent(replica_path)
                    .with_replication(ReplicationConfig::replica(format!("http://{address}"))),
            )
            .expect("");
            replica
                .exec("SELECT id, body FROM big")
                .result
                .records
                .iter()
                .map(|record| {
                    let text = |name: &str| record.get(name).expect("").to_string();
                    let body = text("body").replace('\'', "");
                    (text("id").parse::<usize>().expect(""), body)
                })
                .collect::<Vec<_>>()
        }),
    )
    .await
    .expect("")
    .expect("");
    assert_eq!(rows.len(), ROWS);
    assert!(!part.exists());
    for (id, text) in rows {
        assert!(text == body(id));
    }
    server.abort();
}

fn slow_line(target: SocketAddr) -> SocketAddr {
    fn forward(mut from: TcpStream, mut to: TcpStream, delay: bool) {
        let mut buffer = vec![0; 64 * 1024];
        while let Ok(read @ 1..) = from.read(&mut buffer) {
            if delay {
                std::thread::sleep(Duration::from_micros(read as u64 / 8));
            }
            if to.write_all(&buffer[..read]).is_err() {
                break;
            }
        }
        let _ = to.shutdown(std::net::Shutdown::Both);
    }
    let listener = TcpListener::bind("127.0.0.1:0").expect("");
    let address = listener.local_addr().expect("");
    std::thread::spawn(move || {
        for client in listener.incoming().flatten() {
            let Ok(server) = TcpStream::connect(target) else {
                continue;
            };
            let (client2, server2) = (client.try_clone().unwrap(), server.try_clone().unwrap());
            std::thread::spawn(move || forward(client, server, false));
            std::thread::spawn(move || forward(server2, client2, true));
        }
    });
    address
}

fn counters(runtime: &RedDBRuntime) -> BTreeMap<String, String> {
    runtime
        .exec("SELECT id, n FROM counters")
        .result
        .records
        .iter()
        .map(|record| {
            let text = |name: &str| record.get(name).expect("").to_string();
            (text("id"), text("n"))
        })
        .collect()
}

fn replication_status(runtime: &RedDBRuntime) -> String {
    let status = runtime.exec("SHOW CONFIG replication");
    format!("{:?}", status.result.records)
}

async fn write_during_a_slow_copy(config: ReplicationConfig, storage: StorageDeployPreset) {
    let directory = tempfile::tempdir().expect("");
    let primary = RedDBRuntime::with_options(
        RedDBOptions::persistent(directory.path().join("primary.rdb"))
            .with_storage_profile(storage.selection())
            .expect("")
            .with_replication(config),
    )
    .expect("");
    for sql in [
        "CREATE TABLE big (id INTEGER, body TEXT)",
        "CREATE TABLE counters (id INTEGER, n INTEGER)",
    ] {
        primary.exec(sql);
    }
    for row in 0..ROWS {
        primary.exec(&format!(
            "INSERT INTO big (id, body) VALUES ({row}, '{}')",
            body(row)
        ));
        primary.exec(&format!("INSERT INTO counters (id, n) VALUES ({row}, 0)"));
    }
    let listener = TcpListener::bind("127.0.0.1:0").expect("");
    let address = listener.local_addr().expect("");
    let server = RedDBGrpcServer::with_options(
        primary.clone(),
        GrpcServerOptions {
            bind_addr: address.to_string(),
            tls: None,
        },
        Arc::new(AuthStore::new(AuthConfig::default())),
    );
    let server = tokio::spawn(async move { server.serve_on(listener).await.expect("") });
    let line = slow_line(address);

    let copied = Arc::new(AtomicBool::new(false));
    let writer = {
        let (primary, copied) = (primary.clone(), Arc::clone(&copied));
        std::thread::spawn(move || {
            let replication = primary.primary_replication().expect("");
            let mut writes = 0;
            while !copied.load(Ordering::Acquire) {
                writes += 1;
                for sql in [
                    format!("INSERT INTO counters (id, n) VALUES ({}, 1)", 1000 + writes),
                    format!(
                        "UPDATE counters SET n = {writes} WHERE id = {}",
                        writes % ROWS
                    ),
                    format!("DELETE FROM counters WHERE id = {}", 990 + writes),
                ] {
                    primary.exec(&sql);
                }
                if writes % 5 == 0 {
                    replication
                        .prune_retained_wal_through(replication.current_logical_lsn())
                        .expect("");
                }
                std::thread::sleep(Duration::from_millis(10));
            }
            writes
        })
    };
    let replica_path = directory.path().join("replica.rdb");
    let started = Instant::now();
    let replica = tokio::task::spawn_blocking(move || {
        RedDBRuntime::with_options(
            RedDBOptions::persistent(replica_path)
                .with_storage_profile(storage.selection())
                .expect("")
                .with_replication(ReplicationConfig::replica(format!("http://{line}"))),
        )
        .expect("")
    })
    .await
    .expect("");
    copied.store(true, Ordering::Release);
    let writes = writer.join().expect("");
    assert!(
        started.elapsed() > Duration::from_secs(3) && writes > 50,
        "{:?} {writes}",
        started.elapsed()
    );
    primary.exec("INSERT INTO counters (id, n) VALUES (999999, 1)");
    let expected = counters(&primary);
    let deadline = Instant::now() + Duration::from_secs(90);
    loop {
        let actual = counters(&replica);
        if actual == expected {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "{writes} {} {} {}",
            actual.len(),
            expected.len(),
            replication_status(&replica)
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    let big = replica.exec("SELECT id, body FROM big");
    assert_eq!(big.result.records.len(), ROWS);
    tokio::task::spawn_blocking(move || drop(replica))
        .await
        .expect("");
    server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn writes_during_a_slow_first_copy_reach_the_replica() {
    write_during_a_slow_copy(ReplicationConfig::primary(), StorageDeployPreset::Embedded).await;
}

fn counting_line(target: SocketAddr) -> (SocketAddr, Arc<AtomicU64>) {
    fn forward(mut from: TcpStream, mut to: TcpStream, count: Option<Arc<AtomicU64>>) {
        let mut buffer = vec![0; 64 * 1024];
        while let Ok(read @ 1..) = from.read(&mut buffer) {
            if let Some(count) = &count {
                count.fetch_add(read as u64, Ordering::Relaxed);
            }
            if to.write_all(&buffer[..read]).is_err() {
                break;
            }
        }
        let _ = to.shutdown(std::net::Shutdown::Both);
    }
    let received = Arc::new(AtomicU64::new(0));
    let count = Arc::clone(&received);
    let listener = TcpListener::bind("127.0.0.1:0").expect("");
    let address = listener.local_addr().expect("");
    std::thread::spawn(move || {
        for client in listener.incoming().flatten() {
            let Ok(server) = TcpStream::connect(target) else {
                continue;
            };
            let (client2, server2) = (client.try_clone().unwrap(), server.try_clone().unwrap());
            let count = Arc::clone(&count);
            std::thread::spawn(move || forward(client, server, None));
            std::thread::spawn(move || forward(server2, client2, Some(count)));
        }
    });
    (address, received)
}

fn publish_a_copy_of_a_newer_release(primary: &RedDBRuntime) {
    let piece = 4 * 1024 * 1024;
    let plan = primary.primary_replica_file_plan().expect("");
    let copy = primary
        .create_primary_replica_basebackup(piece)
        .expect("")
        .expect("");
    assert!(copy.chunks.len() > 2);
    let mut bytes = copy.read_snapshot_parts(plan.basebackup_dir()).expect("");
    bytes[4..8].copy_from_slice(&1000u32.to_le_bytes());
    let backup =
        reddb_file::BaseBackupPlan::new(copy.timeline, copy.start_lsn, copy.checkpoint_lsn);
    let path = plan.basebackup_path(&backup);
    std::fs::remove_file(&path).expect("");
    plan.write_basebackup_snapshot_parts(backup, &bytes, piece)
        .expect("")
        .write_to_path(path)
        .expect("");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_stops_copying_when_it_needs_an_update() {
    let directory = tempfile::tempdir().expect("");
    let storage = StorageDeployPreset::PrimaryReplicaDev;
    let primary = RedDBRuntime::with_options(
        RedDBOptions::persistent(directory.path().join("primary.rdb"))
            .with_storage_profile(storage.selection())
            .expect("")
            .with_replication(ReplicationConfig::primary().with_slot_retention_max_lag_lsn(20)),
    )
    .expect("");
    for sql in [
        "CREATE TABLE big (id INTEGER, body TEXT)",
        "CREATE TABLE counters (id INTEGER, n INTEGER)",
        "INSERT INTO counters (id, n) VALUES (1, 1)",
    ] {
        primary.exec(sql);
    }
    let listener = TcpListener::bind("127.0.0.1:0").expect("");
    let address = listener.local_addr().expect("");
    let server = RedDBGrpcServer::with_options(
        primary.clone(),
        GrpcServerOptions {
            bind_addr: address.to_string(),
            tls: None,
        },
        Arc::new(AuthStore::new(AuthConfig::default())),
    );
    let server = tokio::spawn(async move { server.serve_on(listener).await.expect("") });
    let (line, received) = counting_line(address);
    let replica_path = directory.path().join("replica.rdb");
    let start = || {
        let path = replica_path.clone();
        tokio::task::spawn_blocking(move || {
            RedDBRuntime::with_options(
                RedDBOptions::persistent(path)
                    .with_storage_profile(storage.selection())
                    .expect("")
                    .with_replication(ReplicationConfig::replica(format!("http://{line}"))),
            )
            .expect("")
        })
    };
    let stop = |replica| tokio::task::spawn_blocking(move || drop::<RedDBRuntime>(replica));
    let replica = start().await.expect("");
    let old = counters(&primary);
    let deadline = Instant::now() + Duration::from_secs(60);
    while !replication_status(&replica).contains("healthy") {
        assert!(
            Instant::now() < deadline,
            "{}",
            replication_status(&replica)
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(counters(&replica), old);
    stop(replica).await.expect("");
    let replication = primary.primary_replication().expect("");
    for row in 0..60 {
        primary.exec(&format!(
            "INSERT INTO big (id, body) VALUES ({row}, '{}')",
            body(row)
        ));
        primary.exec(&format!("UPDATE counters SET n = {row} WHERE id = 1"));
    }
    replication
        .prune_retained_wal_through(replication.current_logical_lsn())
        .expect("");
    publish_a_copy_of_a_newer_release(&primary);

    for start_number in 1..=2 {
        received.store(0, Ordering::Relaxed);
        let replica = start().await.expect("");
        let deadline = Instant::now() + Duration::from_secs(60);
        loop {
            let before = received.load(Ordering::Relaxed);
            tokio::time::sleep(Duration::from_secs(6)).await;
            let total = received.load(Ordering::Relaxed);
            let status = replication_status(&replica);
            if total > 1024 * 1024
                && total - before < 64 * 1024
                && status.contains("update_required")
            {
                assert!(status.contains("needs an update"));
                assert!(total < 20 * 1024 * 1024);
                break;
            }
            assert!(Instant::now() < deadline);
        }

        assert_eq!(counters(&replica), old);
        let staging = reddb_file::layout::rebootstrap_staging_root(&replica_path);
        assert!(!staging.exists());
        assert!(!reddb_file::layout::rebootstrap_pending_path(&replica_path).exists());
        stop(replica).await.expect("");
    }
    server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_starts_over_when_the_changes_since_its_copy_are_gone() {
    let config = ReplicationConfig::primary().with_slot_retention_max_lag_lsn(20);
    write_during_a_slow_copy(config, StorageDeployPreset::PrimaryReplicaDev).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_single_file_replica_starts_over_when_the_changes_since_its_copy_are_gone() {
    let config = ReplicationConfig::primary().with_slot_retention_max_lag_lsn(20);
    write_during_a_slow_copy(config, StorageDeployPreset::Embedded).await;
}
