use std::path::Path;
use std::sync::{mpsc, Arc, Mutex};
use std::time::{Duration, Instant};

use reddb_types::Value;

use crate::api::RedDBResult;
use crate::auth::{AuthConfig, AuthStore};
use crate::replication::ReplicationConfig;
use crate::runtime::{MutationTestPhase, RedDBRuntime};
use crate::storage::{EntityData, StorageDeployPreset};
use crate::{GrpcServerOptions, RedDBGrpcServer, RedDBOptions};

fn serve(primary: &RedDBRuntime) -> (tokio::runtime::Runtime, std::net::SocketAddr) {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
    let address = listener.local_addr().expect("address");
    let server = RedDBGrpcServer::with_options(
        primary.clone(),
        GrpcServerOptions {
            bind_addr: address.to_string(),
            tls: None,
        },
        Arc::new(AuthStore::new(AuthConfig::default())),
    );
    let io = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("tokio");
    io.spawn(async move { server.serve_on(listener).await.expect("gRPC server") });
    (io, address)
}

fn catch_up(primary: &RedDBRuntime, replica: &RedDBRuntime) {
    let head = primary.primary_logical_head_lsn();
    let start = Instant::now();
    while replica.config_u64("replication.last_applied_lsn", 0) < head {
        let error = replica.config_string("replication.last_error", "");
        assert!(start.elapsed().as_secs() < 30, "replica is behind: {error}");
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn create_logged_rows(runtime: &RedDBRuntime) {
    let rows: Vec<String> = (0..100)
        .map(|id| format!("({id}, {id}, 'v-{id}', 0)"))
        .collect();
    for sql in [
        "CREATE TABLE logged (id BIGINT PRIMARY KEY, grp BIGINT, val TEXT, n BIGINT)",
        "CREATE INDEX logged_grp ON logged (grp) USING BTREE",
        "CREATE INDEX logged_val ON logged (val) USING HASH",
        &format!(
            "INSERT INTO logged (id, grp, val, n) VALUES {}",
            rows.join(",")
        ),
    ] {
        runtime.execute_query(sql).expect(sql);
    }
    runtime.checkpoint().expect("publish the table");
}

fn during_a_logged_update(runtime: &RedDBRuntime, during: impl FnOnce()) {
    let wait = Duration::from_secs(60);
    let (logged, is_logged) = mpsc::channel::<Result<(), String>>();
    let (go_on, may_go_on) = mpsc::channel::<()>();
    let may_go_on = Mutex::new(may_go_on);
    let hook_logged = logged.clone();
    let hooks = runtime.index_store_ref();
    hooks.set_mutation_test_hook(Some(Arc::new(move |_, phase| {
        if phase == MutationTestPhase::LoggedBeforeCommit {
            let _ = hook_logged.send(Ok(()));
            let _ = may_go_on.lock().expect("receiver").recv_timeout(wait);
        }
    })));
    std::thread::scope(|scope| {
        let writer = scope.spawn(move || {
            let res = runtime.execute_query("UPDATE logged SET n = n + 1 WHERE val = 'v-8'");
            let _ = logged.send(Err(format!(
                "writer finished without LoggedBeforeCommit: {res:?}"
            )));
            res
        });
        is_logged
            .recv_timeout(wait)
            .expect("the update is logged")
            .expect("update reached LoggedBeforeCommit");
        during();
        go_on.send(()).expect("writer waits");
        let result = writer.join().expect("writer").expect("update");
        assert_eq!((result.engine, result.affected_rows), ("runtime-dml", 1));
    });
    hooks.set_mutation_test_hook(None);
}

fn check_logged_rows(runtime: &RedDBRuntime, allowed: &[i64], when: &str) {
    for (condition, rows) in [
        ("", 100),
        ("WHERE id = 8", 1),
        ("WHERE grp = 8", 1),
        ("WHERE val = 'v-8'", 1),
    ] {
        let sql = format!("SELECT id, n FROM logged {condition}");
        let found = runtime.execute_query(&sql).expect(&sql).result.records;
        assert_eq!(found.len(), rows, "{when}: {sql}");
        for row in found {
            let number = |name: &str| match row.get(name) {
                Some(Value::Integer(n) | Value::BigInt(n)) => *n,
                other => panic!("{when}: {sql}: {other:?}"),
            };
            let right = if number("id") == 8 { allowed } else { &[0] };
            assert!(right.contains(&number("n")), "{when}: {sql}: {row:?}");
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn paged_replica_bootstrap_preserves_timeseries_fields_on_both_followers() {
    let dir = tempfile::tempdir().expect("");
    let options = |name: &str| {
        RedDBOptions::persistent(dir.path().join(name))
            .with_storage_profile(StorageDeployPreset::PrimaryReplicaProductionHa.selection())
            .expect("")
    };
    let primary = RedDBRuntime::with_options(
        options("primary.rdb").with_replication(ReplicationConfig::primary()),
    )
    .expect("");
    primary.exec("CREATE TIMESERIES latency");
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
    let task = tokio::spawn(async move {
        server.serve_on(listener).await.expect("");
    });
    let mut replicas = Vec::new();
    for name in ["first.rdb", "second.rdb"] {
        let config = ReplicationConfig::replica(format!("http://{address}"));
        let opts = options(name).with_replication(config);
        let replica =
            tokio::task::spawn_blocking(move || RedDBRuntime::with_options(opts).expect(""))
                .await
                .expect("");
        replicas.push(replica);
    }
    let id = primary
        .insert_timeseries_point(
            "latency",
            vec![
                ("metric".into(), Value::text("sale_ms")),
                ("value".into(), Value::Integer(21)),
                ("region".into(), Value::text("south")),
            ],
            vec![],
        )
        .expect("");
    let head = primary.primary_logical_head_lsn();
    assert!(head > 0);
    for replica in &replicas {
        let ready = tokio::time::timeout(Duration::from_secs(10), async {
            while replica.config_u64("replication.last_applied_lsn", 0) < head {
                if replica.config_string("replication.state", "") == "apply_error" {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await;
        assert!(
            ready.is_ok() && replica.config_u64("replication.last_applied_lsn", 0) == head,
            "{} {} {}",
            primary.db().store().format_version(),
            replica.db().store().format_version(),
            replica.config_string("replication.last_error", "")
        );
        let point = replica.db().store().get("latency", id).expect("");
        let EntityData::TimeSeries(data) = &point.data else {
            panic!();
        };
        assert_eq!(data.fields.get("region"), Some(&Value::text("south")));
    }
    task.abort();
}

#[test]
fn a_replica_gets_the_repaired_index_of_the_primary() {
    let dir = tempfile::tempdir().expect("");
    let options = |name: &str| {
        let folder = dir.path().join(name);
        std::fs::create_dir_all(&folder).expect("");
        RedDBOptions::persistent(folder.join("data.rdb"))
            .with_storage_profile(StorageDeployPreset::PrimaryReplicaProductionHa.selection())
            .expect("")
    };
    let columns = |runtime: &RedDBRuntime| {
        let indexes = runtime.index_store_ref().list_indices("t");
        assert_eq!(indexes.len(), 1);
        indexes[0].columns.clone()
    };
    let insert = |no: i64, level: &str| {
        format!("INSERT INTO t DOCUMENT VALUES ({{\"no\":{no},\"level\":\"{level}\"}})")
    };
    let primary = RedDBRuntime::with_options(
        options("primary").with_replication(ReplicationConfig::primary()),
    )
    .expect("");
    for sql in [
        "CREATE DOCUMENT t",
        "CREATE UNIQUE INDEX i ON t (\"LEVEL\") USING HASH",
        &insert(1, "a"),
        &insert(2, "b"),
    ] {
        primary.execute_query(sql).expect(sql);
    }
    let (_io, address) = serve(&primary);
    let replica = RedDBRuntime::with_options(
        options("replica")
            .with_replication(ReplicationConfig::replica(format!("http://{address}"))),
    )
    .expect("");
    catch_up(&primary, &replica);
    assert_eq!(columns(&replica), ["LEVEL"]);
    primary.repair_keyword_indexes();
    primary.exec(&insert(3, "c"));
    catch_up(&primary, &replica);
    for runtime in [&primary, &replica] {
        assert_eq!(columns(runtime), ["level"]);
        for level in ["a", "b", "c"] {
            let sql = format!("SELECT no FROM t WHERE level = '{level}'");
            let found = runtime.execute_query(&sql).expect(&sql).result.records;
            assert_eq!(found.len(), 1);
        }
    }
    assert!(primary.execute_query(&insert(4, "a")).is_err());
    drop(replica);
    let replica = RedDBRuntime::with_options(
        options("replica")
            .with_replication(ReplicationConfig::replica(format!("http://{address}"))),
    )
    .expect("");
    assert_eq!(columns(&replica), ["level"]);
}

#[test]
fn a_replica_made_during_a_logged_update_gets_it_once() {
    let dir = tempfile::tempdir().expect("tempdir");
    let options = |name: &str| {
        let folder = dir.path().join(name);
        std::fs::create_dir_all(&folder).expect("folder");
        RedDBOptions::persistent(folder.join("data.rdb"))
            .with_storage_profile(StorageDeployPreset::PrimaryReplicaProductionHa.selection())
            .expect("primary/replica profile")
    };
    let primary = RedDBRuntime::with_options(
        options("primary").with_replication(ReplicationConfig::primary()),
    )
    .expect("primary");
    create_logged_rows(&primary);
    let (_io, address) = serve(&primary);
    let mut made = None;
    during_a_logged_update(&primary, || {
        let config = ReplicationConfig::replica(format!("http://{address}"));
        let replica = RedDBRuntime::with_options(options("replica").with_replication(config))
            .expect("bootstrap replica");
        check_logged_rows(&replica, &[0, 1], "new replica");
        made = Some(replica);
    });
    let replica = made.expect("replica");
    let catch_up_now = || catch_up(&primary, &replica);
    catch_up_now();
    check_logged_rows(&primary, &[1], "primary");
    check_logged_rows(&replica, &[1], "replica");
    primary.exec("UPDATE logged SET n = n + 1 WHERE val = 'v-8'");
    catch_up_now();
    check_logged_rows(&replica, &[2], "replica after the next update");
    replica.checkpoint().expect("replica checkpoint");
    check_logged_rows(&replica, &[2], "replica after its checkpoint");
}

fn open_replica_saves(path: &Path, replication: ReplicationConfig) -> RedDBResult<RedDBRuntime> {
    RedDBRuntime::with_options(
        RedDBOptions::persistent(path)
            .with_storage_profile(StorageDeployPreset::PrimaryReplicaProductionHa.selection())
            .expect("")
            .with_replication(replication)
            .with_replica_loop_enabled(false),
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_replica_saves_before_a_table_has_to_be_copied() {
    const ROWS: i64 = 40_000;
    const GONE: i64 = 30_000;
    const TABLES: [&str; 2] = ["one", "many"];
    let folder = tempfile::tempdir().expect("");
    let primary = open_replica_saves(
        &folder.path().join("primary.rdb"),
        ReplicationConfig::primary(),
    )
    .expect("");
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
    let task = tokio::spawn(async move {
        let _ = server.serve_on(listener).await;
    });
    let endpoint = format!("http://{address}");
    let mut config = ReplicationConfig::replica(endpoint.clone());
    config.poll_interval_ms = 20;
    let path = folder.path().join("replica.rdb");
    let replica = open_replica_saves(&path, config.clone()).expect("");
    replica.start_replica_loop(endpoint);
    let (writer, reader) = (primary.clone(), replica.clone());
    tokio::task::spawn_blocking(move || {
        let run = |sql: &str| {
            let answer = writer.execute_query(sql);
            answer.unwrap_or_else(|error| panic!("{}: {error}", &sql[..sql.len().min(60)]));
        };
        let arrived = || {
            reader
                .wait_for_lsn(writer.primary_logical_head_lsn(), Duration::from_secs(120))
                .expect("")
                .expect("");
        };
        for table in TABLES {
            run(&format!("CREATE TABLE {table} (id INTEGER)"));
            for from in (0..ROWS).step_by(1_000) {
                let ids: Vec<_> = (from..from + 1_000).map(|id| format!("({id})")).collect();
                let ids = ids.join(", ");
                run(&format!("INSERT INTO {table} (id) VALUES {ids}"));
            }
        }
        arrived();
        reader.checkpoint().expect("");
        let store = reader.db().store();
        for table in TABLES {
            assert_eq!(store.why_next_save_copies(table), None);
        }
        for from in (0..GONE).step_by(500) {
            let gone = format!("WHERE id >= {from} AND id < {}", from + 500);
            run(&format!("DELETE FROM one {gone}"));
            run("BEGIN");
            run(&format!("DELETE FROM many {gone}"));
            run("COMMIT");
        }
        arrived();
        for table in TABLES {
            assert_eq!(store.why_next_save_copies(table), None);
            let read = reader.execute_query(&format!("SELECT id FROM {table}"));
            let left = read.expect("").result.records.len() as i64;
            assert_eq!(left, ROWS - GONE);
        }
        reader.checkpoint().expect("");
    })
    .await
    .expect("");
    replica.stop_replica_loop();
    task.abort();
    drop(replica);
    let until = Instant::now() + Duration::from_secs(60);
    let replica = loop {
        match open_replica_saves(&path, config.clone()) {
            Ok(replica) => break replica,
            Err(_) => assert!(Instant::now() < until),
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    for table in TABLES {
        let read = replica.execute_query(&format!("SELECT id FROM {table} ORDER BY id"));
        let records = read.expect("").result.records;
        assert_eq!(records.len() as i64, ROWS - GONE);
        let first = records[0].get("id");
        assert_eq!(first, Some(&Value::Integer(GONE)));
    }
}
