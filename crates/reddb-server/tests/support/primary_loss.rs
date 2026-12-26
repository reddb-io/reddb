//! An out-of-process primary and a real WAL follower. The parent owns the
//! client ledger. Child stdout carries replies and a separate park marker.
use super::handoff;
use crate::auth::{AuthConfig, AuthStore};
use crate::replication::{CausalBookmark, CommitPolicy, QuorumConfig, ReplicationConfig};
use crate::runtime::mvcc::set_current_connection_id;
use crate::runtime::query_request::{PreparedRegistry, QueryRequest, QueryRequestExecutor};
use crate::{GrpcServerOptions, RedDBError, RedDBGrpcServer, RedDBOptions, RedDBRuntime};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::{mpsc, Arc};
use std::time::Duration;

const CHILD: &str = "REDDB_TEST_HANDOFF_PRIMARY_PATH";
const WAIT: Duration = Duration::from_secs(15);
const CASES: [CommitPolicy; 4] = [
    CommitPolicy::Quorum,
    CommitPolicy::Local,
    CommitPolicy::Quorum,
    CommitPolicy::AckN(1),
];

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Outcome {
    Ok,
    CommitUncertain,
    NoReply,
}

fn primary_options(path: &Path) -> RedDBOptions {
    RedDBOptions::persistent(path)
        .with_replication(ReplicationConfig::primary().with_quorum(QuorumConfig::sync(1)))
        .with_replica_loop_enabled(false)
}

fn signal(message: &str) {
    // libtest can leave the test name on the same line.
    let mut out = std::io::stdout().lock();
    writeln!(out, "\nPRIMARY_LOSS {message}").unwrap();
    out.flush().unwrap();
}

fn serve_primary(path: &Path) {
    let primary = RedDBRuntime::with_options(primary_options(path)).expect("primary");
    assert_eq!(primary.commit_policy(), CommitPolicy::Local);
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let server = RedDBGrpcServer::with_options(
        primary.clone(),
        GrpcServerOptions {
            bind_addr: addr.to_string(),
            tls: None,
        },
        Arc::new(AuthStore::new(AuthConfig {
            enabled: false,
            require_auth: false,
            ..AuthConfig::default()
        })),
    );
    let pool = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let _server = pool.spawn(async move { server.serve_on(listener).await.unwrap() });
    signal(&format!("ADDR http://{addr}"));
    for _ in 0..200 {
        if !primary.primary_replica_snapshots().is_empty() {
            break;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    assert_eq!(primary.primary_replica_snapshots().len(), 1);
    set_current_connection_id(1238);
    let prepared = PreparedRegistry::new();
    let requests = QueryRequestExecutor::new(&primary, &prepared);
    requests
        .execute(QueryRequest::sql(
            "CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER)",
            vec![],
        ))
        .unwrap();

    for (index, policy) in CASES.into_iter().enumerate() {
        let id = index + 1;
        let mut command = [0];
        std::io::stdin().read_exact(&mut command).unwrap();
        assert_eq!(usize::from(command[0]), id);
        requests
            .execute(QueryRequest::sql("BEGIN", vec![]))
            .unwrap();
        let staged = requests
            .execute(
                QueryRequest::sql(
                    format!(
                        "INSERT INTO t (id, n) VALUES ({id}, {}), ({}, {})",
                        id * 10,
                        id + 10,
                        id * 10 + 1
                    ),
                    vec![],
                )
                .with_commit_policy(policy),
            )
            .unwrap();
        assert!(staged.bookmark.is_none());
        if policy == CommitPolicy::AckN(1) {
            // Observe the actual COMMIT wait. Taking the watermark lock after
            // next_park synchronizes with Condvar::wait_timeout releasing it.
            let log = primary.primary_replication().unwrap();
            let parked = log.commit_waiter.next_park();
            std::thread::spawn(move || {
                parked.recv_timeout(WAIT).expect("COMMIT never parked");
                let watermark = log.commit_waiter.commit_watermark(1);
                assert_eq!(log.commit_waiter.active_waiters(), 1);
                signal(&format!("PARKED {id} {watermark}"));
            });
        }
        // COMMIT inherits the strongest policy from the staged write.
        match requests.execute(QueryRequest::sql("COMMIT", vec![])) {
            Ok(reply) => {
                let lsn =
                    CausalBookmark::decode(reply.bookmark.as_deref().expect("commit bookmark"))
                        .unwrap()
                        .commit_lsn();
                let durable = primary.quorum_coordinator().unwrap().commit_watermark();
                signal(&format!("OK {id} {lsn} {durable}"));
            }
            Err(RedDBError::CommitUncertain { lsn, .. }) => {
                signal(&format!("UNCERTAIN {id} {lsn}"))
            }
            Err(error) => panic!("transaction {id}: {error:?}"),
        }
    }
    panic!("the last COMMIT returned before primary loss");
}

struct Primary(Child);

impl Drop for Primary {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[test]
fn primary_loss_during_commit() {
    if let Some(path) = std::env::var_os(CHILD) {
        return serve_primary(Path::new(&path));
    }
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("primary.rdb");
    let mut primary = Primary(
        Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "runtime::access_rules::primary_loss::primary_loss_during_commit",
                "--nocapture",
            ])
            .env(CHILD, &path)
            .env("RED_PRIMARY_COMMIT_POLICY", "local")
            .env("RED_REPLICATION_ACK_TIMEOUT_MS", "60000")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    let output = primary.0.stdout.take().unwrap();
    let (tx, rx) = mpsc::channel();
    let reader = std::thread::spawn(move || {
        for line in BufReader::new(output).lines() {
            let line = line.unwrap();
            if let Some(frame) = line.strip_prefix("PRIMARY_LOSS ") {
                tx.send(frame.to_owned()).unwrap();
            }
        }
    });
    let receive = || rx.recv_timeout(WAIT).expect("missing primary response");
    let addr = receive().strip_prefix("ADDR ").unwrap().to_owned();
    let replica_path = dir.path().join("replica.rdb");
    let replica = RedDBRuntime::with_options(
        RedDBOptions::persistent(&replica_path)
            .with_replication(ReplicationConfig::replica(&addr))
            .with_replica_loop_enabled(false),
    )
    .expect("replica");
    replica.start_replica_loop(addr);

    let mut ledger = Vec::new();
    let mut previous = 0;
    let mut frozen = 0;
    for (index, policy) in CASES.into_iter().enumerate() {
        let id = index + 1;
        primary
            .0
            .stdin
            .as_mut()
            .unwrap()
            .write_all(&[id as u8])
            .unwrap();
        let frame = receive();
        println!("RESULT primary loss policy={policy:?} frame={frame}");
        let fields: Vec<_> = frame.split_whitespace().collect();
        assert!(fields.len() >= 3, "{frame}");
        assert_eq!(fields[1].parse::<usize>().unwrap(), id, "{frame}");
        let position = fields[2].parse::<u64>().unwrap();
        let outcome = match (id, fields.as_slice()) {
            (1, ["OK", _, _, watermark]) => {
                assert!(
                    position > 0 && watermark.parse::<u64>().unwrap() >= position,
                    "{frame}"
                );
                replica
                    .wait_for_lsn(position, WAIT)
                    .unwrap()
                    .expect("quorum transaction applied");
                // Freeze the follower before submitting any local-only tail.
                replica.stop_replica_loop();
                assert_eq!(replica.current_durable_logical_lsn(), position);
                frozen = position;
                Outcome::Ok
            }
            (2, ["OK", _, _, watermark]) => {
                assert!(
                    position > previous && watermark.parse::<u64>().unwrap() <= frozen,
                    "{frame}"
                );
                Outcome::Ok
            }
            (3, ["UNCERTAIN", _, _]) => {
                assert!(position > previous, "{frame}");
                Outcome::CommitUncertain
            }
            (4, ["PARKED", _, _]) => {
                assert!(position <= frozen, "{frame}");
                primary.0.kill().expect("terminate the waiting primary");
                let status = primary.0.wait().unwrap();
                assert!(!status.success());
                #[cfg(unix)]
                assert_eq!(
                    std::os::unix::process::ExitStatusExt::signal(&status),
                    Some(9)
                );
                reader.join().unwrap();
                assert_eq!(
                    rx.try_recv(),
                    Err(mpsc::TryRecvError::Disconnected),
                    "late reply"
                );
                ledger.push((id, policy, Outcome::NoReply));
                break;
            }
            _ => panic!("unexpected client outcome: {frame}"),
        };
        ledger.push((id, policy, outcome));
        previous = position;
    }
    println!("RESULT primary loss ledger {ledger:?}");
    assert_eq!(ledger.len(), CASES.len());
    let original = handoff::Original::capture(&replica);
    drop(replica);
    let mut options = primary_options(&path);
    options.create_if_missing = false;
    options.force_create = false;
    assert!(path.is_file() && replica_path.is_file());
    let source = RedDBRuntime::with_options(options).expect("offline primary recovery");
    let follower = original
        .reopen("offline replica")
        .expect("offline replica recovery");
    assert_eq!(follower.current_durable_logical_lsn(), frozen);
    // Both unknowns crossed local publication before the cut. Their local
    // recovery is required even though the client cannot count them as OK.
    let mut mismatches = Vec::new();
    for (name, node) in [("primary", source), ("replica", follower)] {
        let mut expected = Vec::new();
        for &(id, policy, outcome) in &ledger {
            if name == "primary" || (policy == CommitPolicy::Quorum && outcome == Outcome::Ok) {
                let id = id as i64;
                expected.extend([(id, id * 10), (id + 10, id * 10 + 1)]);
            }
        }
        expected.sort_unstable();
        let rows = node.execute_query("SELECT id, n FROM t LIMIT 9").unwrap();
        let mut actual: Vec<_> = rows
            .result
            .records
            .iter()
            .map(|row| {
                let cell = |key: &str| {
                    row.get(key)
                        .and_then(handoff::integer)
                        .expect("integer cell")
                };
                (cell("id"), cell("n"))
            })
            .collect();
        actual.sort_unstable();
        println!("RESULT offline {name} expected={expected:?} actual={actual:?}");
        if actual != expected {
            mismatches.push(name);
        }
    }
    assert!(mismatches.is_empty(), "offline mismatches: {mismatches:?}");
}
