//! The first start of a new replica, with more data than fits in one gRPC message.

use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use reddb_server::auth::{AuthConfig, AuthStore};
use reddb_server::replication::ReplicationConfig;
use reddb_server::storage::StorageDeployPreset;
use reddb_server::{GrpcServerOptions, RedDBGrpcServer, RedDBOptions, RedDBRuntime};

const ROWS: usize = 40;

/// About half a megabyte that doesn't compress well.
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
    let directory = tempfile::tempdir().expect("test directory");
    let primary_path = directory.path().join("primary.rdb");
    let replica_path = directory.path().join("replica.rdb");
    let primary = RedDBRuntime::with_options(
        RedDBOptions::persistent(&primary_path).with_replication(ReplicationConfig::primary()),
    )
    .expect("primary runtime");
    primary
        .execute_query("CREATE TABLE big (id INTEGER, body TEXT)")
        .expect("create table");
    for row in 0..ROWS {
        primary
            .execute_query(&format!(
                "INSERT INTO big (id, body) VALUES ({row}, '{}')",
                body(row)
            ))
            .expect("insert");
    }
    primary.checkpoint().expect("checkpoint");
    // The whole image in one message needs two characters for each byte, and
    // the default limit of a message is 32 MiB.
    let size = std::fs::metadata(&primary_path).expect("data file").len();
    assert!(
        size > 16 * 1024 * 1024,
        "the data file has only {size} bytes"
    );

    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind gRPC listener");
    let address = listener.local_addr().expect("listener address");
    let server = RedDBGrpcServer::with_options(
        primary.clone(),
        GrpcServerOptions {
            bind_addr: address.to_string(),
            tls: None,
        },
        Arc::new(AuthStore::new(AuthConfig::default())),
    );
    let server = tokio::spawn(async move { server.serve_on(listener).await.expect("gRPC server") });

    // What a replica leaves behind when it is stopped during the copy.
    let part = directory.path().join("replica.rdb.first-copy-abc123");
    std::fs::write(&part, vec![7u8; 1024 * 1024]).expect("write part");

    let rows = tokio::time::timeout(
        Duration::from_secs(120),
        tokio::task::spawn_blocking(move || {
            let replica = RedDBRuntime::with_options(
                RedDBOptions::persistent(replica_path)
                    .with_replication(ReplicationConfig::replica(format!("http://{address}"))),
            )
            .expect("the new replica starts");
            replica
                .execute_query("SELECT id, body FROM big")
                .expect("read the replica")
                .result
                .records
                .iter()
                .map(|record| {
                    let text = |name: &str| record.get(name).expect("column").to_string();
                    let body = text("body").replace('\'', "");
                    (text("id").parse::<usize>().expect("id"), body)
                })
                .collect::<Vec<_>>()
        }),
    )
    .await
    .expect("the replica starts in time")
    .expect("replica thread");
    assert_eq!(rows.len(), ROWS);
    assert!(
        !part.exists(),
        "the part of the earlier copy is still there"
    );
    for (id, text) in rows {
        assert!(text == body(id), "row {id} differs");
    }
    server.abort();
}

/// Forwards connections to `target` at about 8 MB per second, so that a copy of
/// 40 MB takes about five seconds.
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
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind slow line");
    let address = listener.local_addr().expect("slow line address");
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
        .execute_query("SELECT id, n FROM counters")
        .expect("read counters")
        .result
        .records
        .iter()
        .map(|record| {
            let text = |name: &str| record.get(name).expect("column").to_string();
            (text("id"), text("n"))
        })
        .collect()
}

/// What the replica says about its connection to the primary.
fn replication_status(runtime: &RedDBRuntime) -> String {
    let status = runtime
        .execute_query("SHOW CONFIG replication")
        .expect("read the status");
    format!("{:?}", status.result.records)
}

/// Write all the time while a new replica makes its first copy over a slow
/// line, and let the primary remove every change that it doesn't have to keep.
async fn write_during_a_slow_copy(config: ReplicationConfig, storage: StorageDeployPreset) {
    let directory = tempfile::tempdir().expect("test directory");
    let primary = RedDBRuntime::with_options(
        RedDBOptions::persistent(directory.path().join("primary.rdb"))
            .with_storage_profile(storage.selection())
            .expect("primary storage")
            .with_replication(config),
    )
    .expect("primary runtime");
    for sql in [
        "CREATE TABLE big (id INTEGER, body TEXT)",
        "CREATE TABLE counters (id INTEGER, n INTEGER)",
    ] {
        primary.execute_query(sql).expect("create table");
    }
    for row in 0..ROWS {
        primary
            .execute_query(&format!(
                "INSERT INTO big (id, body) VALUES ({row}, '{}')",
                body(row)
            ))
            .expect("insert");
        primary
            .execute_query(&format!("INSERT INTO counters (id, n) VALUES ({row}, 0)"))
            .expect("insert counter");
    }
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind gRPC listener");
    let address = listener.local_addr().expect("listener address");
    let server = RedDBGrpcServer::with_options(
        primary.clone(),
        GrpcServerOptions {
            bind_addr: address.to_string(),
            tls: None,
        },
        Arc::new(AuthStore::new(AuthConfig::default())),
    );
    let server = tokio::spawn(async move { server.serve_on(listener).await.expect("gRPC server") });
    let line = slow_line(address);

    let copied = Arc::new(AtomicBool::new(false));
    let writer = {
        let (primary, copied) = (primary.clone(), Arc::clone(&copied));
        std::thread::spawn(move || {
            let replication = primary.primary_replication().expect("primary");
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
                    primary.execute_query(&sql).expect("write during the copy");
                }
                if writes % 5 == 0 {
                    replication
                        .prune_retained_wal_through(replication.current_logical_lsn())
                        .expect("prune");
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
                .expect("replica storage")
                .with_replication(ReplicationConfig::replica(format!("http://{line}"))),
        )
        .expect("the new replica starts")
    })
    .await
    .expect("replica thread");
    copied.store(true, Ordering::Release);
    let writes = writer.join().expect("writer");
    assert!(
        started.elapsed() > Duration::from_secs(3) && writes > 50,
        "the copy was too fast for this test: {:?}, {writes} writes",
        started.elapsed()
    );

    // A last write has to arrive too.
    primary
        .execute_query("INSERT INTO counters (id, n) VALUES (999999, 1)")
        .expect("last write");
    let expected = counters(&primary);
    let deadline = Instant::now() + Duration::from_secs(90);
    loop {
        let actual = counters(&replica);
        if actual == expected {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the replica differs after {writes} writes: {} rows instead of {}, {}",
            actual.len(),
            expected.len(),
            replication_status(&replica)
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    let big = replica
        .execute_query("SELECT id, body FROM big")
        .expect("read the large rows");
    assert_eq!(big.result.records.len(), ROWS);
    tokio::task::spawn_blocking(move || drop(replica))
        .await
        .expect("stop the replica");
    server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn writes_during_a_slow_first_copy_reach_the_replica() {
    write_during_a_slow_copy(ReplicationConfig::primary(), StorageDeployPreset::Embedded).await;
}

/// The primary may drop the changes of a replica that is too far behind. Then
/// the replica copies everything again and doesn't continue with a gap.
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
