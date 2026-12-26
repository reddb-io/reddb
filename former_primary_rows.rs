//! Only a look, no part of a PR: what happens to rows of a former primary that
//! no replica has, when it follows the new primary?

use std::sync::Arc;
use std::time::{Duration, Instant};

use reddb_server::auth::{AuthConfig, AuthStore};
use reddb_server::replication::ReplicationConfig;
use reddb_server::{
    GrpcServerOptions, RedDBGrpcServer, RedDBOptions, RedDBRuntime, StorageDeployPreset,
};

fn spawn_grpc(runtime: RedDBRuntime) -> (u16, tokio::task::JoinHandle<()>) {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("port");
    let port = listener.local_addr().expect("address").port();
    let auth = Arc::new(AuthStore::new(AuthConfig {
        enabled: false,
        ..AuthConfig::default()
    }));
    let options = GrpcServerOptions {
        bind_addr: format!("127.0.0.1:{port}"),
        tls: None,
    };
    let server = RedDBGrpcServer::with_options(runtime, options, auth);
    let task = tokio::spawn(async move {
        let _ = server.serve_on(listener).await;
    });
    (port, task)
}

fn rows(runtime: &RedDBRuntime) -> Vec<String> {
    let answer = runtime.execute_query("SELECT id, phase FROM t").expect("read");
    let mut rows: Vec<String> = answer
        .result
        .records
        .iter()
        .map(|row| {
            let cell = |name| row.get(name).map(|v| v.display_string()).unwrap_or_default();
            format!("{:>4} {}", cell("id"), cell("phase"))
        })
        .collect();
    rows.sort();
    rows
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rows_that_only_the_former_primary_has() {
    for (own, others) in [(5, 0), (5, 3), (5, 5), (5, 20), (300, 20), (5, 300)] {
        let dir = tempfile::tempdir().expect("folder");
        let options = |name: &str, replication| {
            RedDBOptions::persistent(dir.path().join(name))
                .with_storage_profile(StorageDeployPreset::PrimaryReplicaDev.selection())
                .expect("profile")
                .with_replication(replication)
        };
        let a = RedDBRuntime::with_options(options("a.rdb", ReplicationConfig::primary()))
            .expect("primary");
        let (port_a, task_a) = spawn_grpc(a.clone());
        tokio::time::sleep(Duration::from_millis(200)).await;
        let mut follow = ReplicationConfig::replica(format!("http://127.0.0.1:{port_a}"));
        follow.poll_interval_ms = 20;
        let of_b = options("b.rdb", follow);
        let b = tokio::task::spawn_blocking(move || RedDBRuntime::with_options(of_b))
            .await
            .expect("thread")
            .expect("replica");
        let (port_b, task_b) = spawn_grpc(b.clone());
        a.execute_query("CREATE TABLE t (id INT PRIMARY KEY, phase TEXT)")
            .expect("table");
        for id in 1..=10 {
            a.execute_query(&format!("INSERT INTO t (id, phase) VALUES ({id}, 'both')"))
                .expect("row");
        }
        let end = Instant::now() + Duration::from_secs(15);
        while rows_or_none(&b) != 10 {
            assert!(Instant::now() < end, "the replica did not follow");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        tokio::time::sleep(Duration::from_millis(300)).await;
        // The replica takes over. The old primary doesn't know it yet.
        let position = b.current_durable_logical_lsn();
        b.promote_to_primary_in_process("b", 2, position)
            .expect("takes over");
        for id in 1_000..1_000 + own {
            a.execute_query(&format!("INSERT INTO t (id, phase) VALUES ({id}, 'only a')"))
                .expect("row of a");
        }
        a.execute_query("UPDATE t SET phase = 'changed by a' WHERE id = 1")
            .expect("update of a");
        for id in 2_000..2_000 + others {
            b.execute_query(&format!("INSERT INTO t (id, phase) VALUES ({id}, 'only b')"))
                .expect("row of b");
        }
        if others > 0 {
            b.execute_query("UPDATE t SET phase = 'changed by b' WHERE id = 2")
                .expect("update of b");
        }
        a.demote_to_replica_in_process(format!("http://127.0.0.1:{port_b}"), 2)
            .expect("follows");
        for id in 3_000..3_003 {
            b.execute_query(&format!("INSERT INTO t (id, phase) VALUES ({id}, 'later')"))
                .expect("later row");
        }
        let end = Instant::now() + Duration::from_secs(15);
        while rows(&a) != rows(&b) && Instant::now() < end {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        let (of_a, of_b) = (rows(&a), rows(&b));
        let more: Vec<_> = of_a.iter().filter(|row| !of_b.contains(row)).collect();
        let less: Vec<_> = of_b.iter().filter(|row| !of_a.contains(row)).collect();
        println!(
            "RESULT a wrote {own}+1 alone, b {others}+1: equal {}; only on the former primary {} {:?}; missing there {} {:?}; state {:?} error {:?}",
            of_a == of_b,
            more.len(),
            more.iter().take(4).collect::<Vec<_>>(),
            less.len(),
            less.iter().take(4).collect::<Vec<_>>(),
            a.db().store().get_config("replication.state"),
            a.db().store().get_config("replication.last_error"),
        );
        task_a.abort();
        task_b.abort();
    }
}

fn rows_or_none(runtime: &RedDBRuntime) -> usize {
    runtime
        .execute_query("SELECT id FROM t")
        .map_or(0, |answer| answer.result.records.len())
}
