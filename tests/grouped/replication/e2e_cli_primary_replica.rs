//! Real CLI composition check for the documented no-auth primary/replica path.

use crate::repl_helpers::{
    free_ports, http_request, open_primary_replica_dev, red_binary, wait_for_exit, wait_for_probe,
    ChildGuard,
};
use crate::support;

use std::path::Path;
use std::process::Command;
use std::time::{Duration, Instant};

const PROCESS_READY_TIMEOUT: Duration = Duration::from_secs(60);
const REPLICATION_TIMEOUT: Duration = Duration::from_secs(30);

struct FailoverConfig<'a> {
    backend_root: &'a Path,
    remote_key: &'a str,
    holder_id: &'a str,
    term: u64,
    lease_required: bool,
}

impl FailoverConfig<'_> {
    fn apply(&self, cmd: &mut Command) {
        cmd.env("RED_BACKEND", "fs")
            .env("RED_REMOTE_KEY", self.remote_key)
            .env("REDDB_LOCAL_BACKEND_ROOT", self.backend_root)
            .env("RED_LEASE_HOLDER_ID", self.holder_id)
            .env("RED_LEASE_TTL_SECS", "3")
            .env("RED_REPLICATION_TERM", self.term.to_string())
            .env(
                "RED_LEASE_REQUIRED",
                if self.lease_required { "true" } else { "false" },
            )
            .env("RED_BACKUP_ON_SHUTDOWN", "false");
    }
}

fn spawn_node(
    path: &Path,
    http_port: u16,
    grpc_port: u16,
    primary_grpc: Option<u16>,
    failover: Option<&FailoverConfig<'_>>,
) -> ChildGuard {
    let mut cmd = Command::new(red_binary());
    let path_str = path.to_str().expect("utf-8 node path");
    let grpc_bind = format!("127.0.0.1:{grpc_port}");
    let http_bind = format!("127.0.0.1:{http_port}");
    if let Some(p_grpc) = primary_grpc {
        let primary_addr = format!("http://127.0.0.1:{p_grpc}");
        cmd.args([
            "replica",
            "--path",
            path_str,
            "--primary-addr",
            &primary_addr,
            "--grpc",
            "--grpc-bind",
            &grpc_bind,
            "--http",
            "--http-bind",
            &http_bind,
            "--storage-preset",
            "primary-replica-dev",
            "--no-auth",
        ]);
    } else {
        cmd.args([
            "server",
            "--path",
            path_str,
            "--grpc",
            "--http",
            "--grpc-bind",
            &grpc_bind,
            "--http-bind",
            &http_bind,
            "--role",
            "primary",
            "--storage-preset",
            "primary-replica-dev",
            "--no-auth",
        ]);
    }
    if let Some(cfg) = failover {
        cfg.apply(&mut cmd);
    }
    ChildGuard::spawn_logged(cmd, path.with_extension("log"))
}

fn wait_health(child: &mut ChildGuard, port: u16, name: &str) {
    wait_for_probe(child, port, name, "/health", PROCESS_READY_TIMEOUT);
}

fn wait_live(child: &mut ChildGuard, port: u16, name: &str) {
    wait_for_probe(child, port, name, "/health/live", PROCESS_READY_TIMEOUT);
}

fn post_sql(port: u16, sql: &str) -> (u16, String) {
    let body = format!(r#"{{"query":"{sql}"}}"#);
    http_request(port, "POST", "/query", Some(&body))
}

fn post_sql_ok(port: u16, sql: &str, ctx: &str) -> String {
    let (status, resp) = post_sql(port, sql);
    assert_eq!(status, 200, "{ctx}: {resp}");
    resp
}

fn poll_until<T>(
    timeout: Duration,
    interval_ms: u64,
    mut check: impl FnMut() -> Result<T, String>,
) -> T {
    let deadline = Instant::now() + timeout;
    loop {
        match check() {
            Ok(v) => return v,
            Err(msg) => {
                assert!(Instant::now() < deadline, "{msg}");
                std::thread::sleep(Duration::from_millis(interval_ms));
            }
        }
    }
}

#[cfg(feature = "grpc")]
fn contains_text(result: &reddb_client::QueryResult, expected: &str) -> bool {
    result
        .rows
        .iter()
        .flatten()
        .any(|(_, v)| matches!(v, reddb_client::ValueOut::String(s) if s == expected))
}

#[cfg(feature = "grpc")]
fn client_rt() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("client runtime")
}

#[test]
fn cli_no_auth_primary_replicates_to_read_replica() {
    let temp = support::temp_data_dir("cli-primary-replica");
    let p = free_ports(4);
    let (primary_http, primary_grpc, replica_http, replica_grpc) = (p[0], p[1], p[2], p[3]);
    let mut primary = spawn_node(
        &temp.join("primary.rdb"),
        primary_http,
        primary_grpc,
        None,
        None,
    );
    wait_health(&mut primary, primary_http, "primary");

    for sql in [
        "CREATE TABLE repl_probe (id INTEGER, name TEXT)",
        "INSERT INTO repl_probe (id, name) VALUES (1, 'backlog')",
    ] {
        post_sql_ok(primary_http, sql, "primary query failed");
    }

    let mut replica = spawn_node(
        &temp.join("replica.rdb"),
        replica_http,
        replica_grpc,
        Some(primary_grpc),
        None,
    );
    wait_health(&mut replica, replica_http, "replica");

    poll_until(REPLICATION_TIMEOUT, 100, || {
        assert!(!replica.has_exited(), "replica exited while connecting");
        let (st, body) = http_request(replica_http, "GET", "/replication/status", None);
        if st == 200 && body.contains("\"state\":\"healthy\"") {
            Ok(())
        } else {
            Err(format!(
                "replica did not become healthy: status={st} body={body}"
            ))
        }
    });

    poll_until(REPLICATION_TIMEOUT, 50, || {
        assert!(!replica.has_exited(), "replica exited while applying WAL");
        let (st, body) = post_sql(replica_http, "SELECT * FROM repl_probe WHERE id = 1");
        if st == 200 && body.contains("backlog") {
            Ok(())
        } else {
            Err(format!(
                "replicated row did not become visible: status={st} body={body}"
            ))
        }
    });

    post_sql_ok(
        primary_http,
        "INSERT INTO repl_probe (id, name) VALUES (2, 'live')",
        "primary query failed",
    );

    poll_until(REPLICATION_TIMEOUT, 50, || {
        assert!(!replica.has_exited(), "replica exited while tailing WAL");
        let (st, body) = post_sql(replica_http, "SELECT * FROM repl_probe WHERE id = 2");
        if st == 200 && body.contains("live") {
            Ok(())
        } else {
            Err(format!(
                "live row did not become visible: status={st} body={body}"
            ))
        }
    });

    let (status, body) = http_request(primary_http, "GET", "/replication/status", None);
    assert_eq!(status, 200, "primary replication status failed: {body}");
    assert!(
        body.contains("\"replica_count\":1"),
        "primary did not retain the replica registration: {body}"
    );

    #[cfg(feature = "grpc")]
    {
        use reddb_client::{QueryOptions, Reddb};

        let rt = client_rt();
        let uri = format!("grpc://127.0.0.1:{primary_grpc},127.0.0.1:{replica_grpc}");
        let client = rt
            .block_on(Reddb::connect(&uri))
            .expect("connect public primary/replica facade");

        rt.block_on(client.query("INSERT INTO repl_probe (id, name) VALUES (3, 'public-facade')"))
            .expect("public facade writes to primary");

        let facade_deadline = Instant::now() + REPLICATION_TIMEOUT;
        loop {
            let result = rt.block_on(client.query_with_options(
                "SELECT name FROM repl_probe WHERE id = 3",
                QueryOptions::local(),
            ));
            if result
                .as_ref()
                .is_ok_and(|r| contains_text(r, "public-facade"))
            {
                break;
            }
            if Instant::now() >= facade_deadline {
                let primary_row = post_sql(primary_http, "SELECT * FROM repl_probe WHERE id = 3");
                let primary_status = http_request(primary_http, "GET", "/replication/status", None);
                let replica_status = http_request(replica_http, "GET", "/replication/status", None);
                panic!(
                    "public facade never observed the replicated row: {result:?}; \
                     primary_row={primary_row:?}; primary_status={primary_status:?}; \
                     replica_status={replica_status:?}"
                );
            }
            std::thread::sleep(Duration::from_millis(50));
        }

        // Local reads remain available from the replica after primary stops; strong reads and writes fail closed.
        drop(primary);
        let local = rt
            .block_on(client.query_with_options(
                "SELECT name FROM repl_probe WHERE id = 3",
                QueryOptions::local(),
            ))
            .expect("local read remains available on replica");
        assert!(contains_text(&local, "public-facade"), "local={local:?}");

        let strong = rt.block_on(client.query_with_options(
            "SELECT name FROM repl_probe WHERE id = 3",
            QueryOptions::strong(),
        ));
        assert!(
            strong.is_err(),
            "strong read must fail closed while primary is down: {strong:?}"
        );
        let write = rt.block_on(
            client.query("INSERT INTO repl_probe (id, name) VALUES (4, 'must-not-reach-replica')"),
        );
        assert!(
            write.is_err(),
            "write must not fall back to the replica: {write:?}"
        );
    }
}

#[test]
fn fresh_replica_requires_a_successful_snapshot_without_auth() {
    let dir = tempfile::tempdir().expect("bootstrap fixture");
    let path = dir.path().join("replica.rdb");
    let p = free_ports(3);
    let mut replica = spawn_node(&path, p[0], p[1], Some(p[2]), None);
    let _output = wait_for_exit(
        &mut replica,
        PROCESS_READY_TIMEOUT,
        "unbootstrapped replica",
    );
    assert!(!replica.child.wait().expect("replica exit status").success());
    assert!(
        !path.exists(),
        "failed bootstrap must be retried on the next boot"
    );
}

#[test]
fn two_replicas_at_one_frontier_recover_a_single_counter() {
    let dir = tempfile::tempdir().expect("replication fixture");
    let ports = free_ports(6);
    let paths = ["primary.rdb", "first.rdb", "second.rdb"].map(|n| dir.path().join(n));
    let mut primary = spawn_node(&paths[0], ports[0], ports[1], None, None);
    wait_health(&mut primary, ports[0], "primary");

    let query = |port, sql: &str, policy: &str| {
        let body = format!(r#"{{"query":"{sql}","commit_policy":"{policy}"}}"#);
        let (st, reply) = http_request(port, "POST", "/query", Some(&body));
        assert_eq!(st, 200, "{sql}: {reply}");
        serde_json::from_str::<serde_json::Value>(&reply).expect("query JSON")
    };
    query(ports[0], "CREATE KV counters", "local");
    query(
        ports[0],
        "KV INCR counters.hot BY 99 EXPIRE 300000 ms",
        "local",
    );

    let mut replicas = Vec::new();
    for node in 1..=2 {
        let port = ports[2 * node];
        let mut replica = spawn_node(
            &paths[node],
            port,
            ports[2 * node + 1],
            Some(ports[1]),
            None,
        );
        wait_live(&mut replica, port, "replica");
        assert_eq!(
            query(port, "KV GET counters.hot", "local")["result"]["records"][0]["values"]["value"],
            99
        );
        replicas.push(replica);
    }
    for expected in [100, 101] {
        assert_eq!(
            query(ports[0], "KV INCR counters.hot BY 1", "ack_n=2")["result"]["records"][0]
                ["values"]["value"],
            expected
        );
    }
    for port in [ports[2], ports[4]] {
        assert_eq!(
            query(port, "KV GET counters.hot", "local")["result"]["records"][0]["values"]["value"],
            101
        );
    }
    let created = query(ports[0], "CREATE KV late", "ack_n=2");
    assert!(
        created["bookmark"].is_string(),
        "CREATE must acknowledge its own LSN"
    );
    for port in [ports[0], ports[2], ports[4]] {
        assert_eq!(
            query(port, "SHOW COLLECTIONS WHERE name = 'late'", "local")["result"]["records"][0]
                ["values"]["model"],
            "kv"
        );
    }
    for (delta, expected) in [(1, 1), (2, 3), (4, 7)] {
        let sql = format!("KV INCR late.hot BY {delta}");
        assert_eq!(
            query(ports[0], &sql, "ack_n=2")["result"]["records"][0]["values"]["value"],
            expected
        );
        for port in [ports[0], ports[2], ports[4]] {
            assert_eq!(
                query(port, "KV GET late.hot", "local")["result"]["records"][0]["values"]["value"],
                expected
            );
        }
    }
    drop(primary);
    drop(replicas);
    for path in paths {
        let rt = open_primary_replica_dev(&path, false);
        for (sql, expected) in [("KV GET late.hot", 7), ("KV INCR late.hot BY 4", 11)] {
            let reply = rt.execute_query(sql).expect("recovered late KV");
            assert_eq!(
                reply.result.records[0].get("value"),
                Some(&reddb_types::Value::Integer(expected))
            );
        }
        assert_eq!(
            rt.execute_query("SELECT value FROM counters")
                .expect("live counters")
                .result
                .len(),
            1
        );
        let next = rt
            .execute_query("KV INCR counters.hot BY 1")
            .expect("recovered increment");
        assert_eq!(
            next.result.records[0].get("value"),
            Some(&reddb_types::Value::Integer(102))
        );
    }
}

#[cfg(feature = "grpc")]
#[test]
fn cli_replication_snapshots_preserve_independent_native_generations() {
    use reddb::grpc::proto::red_db_client::RedDbClient;
    use reddb::grpc::proto::Empty;
    use reddb_wire::replication::BaseBackupChunk;

    let temp = support::temp_data_dir("cli-native-replication-snapshot");
    let ports = free_ports(2);
    let mut primary = spawn_node(&temp.join("primary.rdb"), ports[0], ports[1], None, None);
    wait_health(&mut primary, ports[0], "snapshot source");
    let rt = client_rt();
    let endpoint =
        tonic::transport::Endpoint::from_shared(format!("http://127.0.0.1:{}", ports[1]))
            .expect("snapshot endpoint")
            .connect_timeout(Duration::from_secs(5))
            .timeout(Duration::from_secs(15));
    let mut client = RedDbClient::new(
        rt.block_on(endpoint.connect())
            .expect("connect snapshot client"),
    )
    .max_decoding_message_size(64 * 1024 * 1024);

    let mut snapshots = Vec::new();
    for (ordinal, sql, expected) in [
        (
            1,
            "INSERT INTO snapshot_probe (id, name) VALUES (1, 'original')",
            "original",
        ),
        (
            2,
            "UPDATE snapshot_probe SET name = 'updated' WHERE id = 1",
            "updated",
        ),
    ] {
        post_sql_ok(ports[0], sql, "snapshot source mutation");
        let mut req = tonic::Request::new(Empty {});
        req.metadata_mut().insert(
            "x-reddb-replica-id",
            "snapshot-reader".parse().expect("replica identity"),
        );
        let reply = rt
            .block_on(client.replication_snapshot(req))
            .unwrap_or_else(|e| {
                panic!(
                    "native replication snapshot RPC failed: {e:?}; source log:\n{}",
                    primary.read_log()
                )
            })
            .into_inner();
        assert!(reply.ok);
        let chunk =
            BaseBackupChunk::decode_json(reply.payload.as_bytes()).expect("snapshot wire contract");
        assert!(chunk.snapshot_complete);
        let lsn = chunk.snapshot_lsn.expect("snapshot cursor");
        let bytes = chunk.snapshot_hex.expect("whole native snapshot");
        assert_eq!(chunk.snapshot_total_bytes, Some(bytes.len() as u64));
        let path = temp.join(format!("snapshot-{ordinal}.rdb"));
        std::fs::write(&path, bytes).expect("independent replica image");
        snapshots.push((path, expected, lsn));
    }
    assert!(snapshots[1].2 > snapshots[0].2);
    for (path, expected, _) in snapshots {
        let reader = open_primary_replica_dev(&path, true);
        for sql in [
            "SELECT name FROM snapshot_probe WHERE id = 1",
            "SELECT name FROM snapshot_probe",
        ] {
            let out = reader.execute_query(sql).expect("cold snapshot query");
            assert_eq!(out.result.len(), 1);
            assert_eq!(
                out.result.records[0].get("name").and_then(|v| v.as_text()),
                Some(expected)
            );
        }
    }
}

#[cfg(feature = "grpc")]
#[test]
fn cli_manual_promotion_recovers_a_replica_below_the_fork_and_fences_the_old_primary() {
    use reddb_client::{QueryOptions, Reddb};
    use reddb_wire::replication::{FailoverPromotionReply, FailoverPromotionRequest};

    let wait_for_follower_row = |port: u16, id: u64, expected: &str| {
        let sql = format!("SELECT name FROM failover_probe WHERE id = {id}");
        poll_until(REPLICATION_TIMEOUT, 50, || {
            let (st, row) = post_sql(port, &sql);
            let (_, health) = http_request(port, "GET", "/replication/status", None);
            if st == 200 && row.contains(expected) && health.contains(r#""state":"healthy""#) {
                Ok(())
            } else {
                Err(format!(
                    "replica missed row {id}: row={row}; replication={health}"
                ))
            }
        });
    };

    let temp = support::temp_data_dir("cli-manual-promotion");
    let backend_root = temp.join("lease-backend");
    std::fs::create_dir_all(&backend_root).expect("create lease backend root");
    let (primary_path, replica_path, follower_path) = (
        temp.join("primary.rdb"),
        temp.join("replica.rdb"),
        temp.join("follower.rdb"),
    );
    let p = free_ports(8);
    let (
        primary_http,
        primary_grpc,
        replica_http,
        replica_grpc,
        stale_http,
        stale_grpc,
        follower_http,
        follower_grpc,
    ) = (p[0], p[1], p[2], p[3], p[4], p[5], p[6], p[7]);

    let mk_cfg = |holder_id: &'static str, term, lease_required| FailoverConfig {
        backend_root: &backend_root,
        remote_key: "manual-promotion",
        holder_id,
        term,
        lease_required,
    };
    let primary_failover = mk_cfg("primary-a", 1, true);
    let replica_failover = mk_cfg("replica-b", 1, false);
    let follower_failover = mk_cfg("follower-c", 1, false);

    let mut primary = spawn_node(
        &primary_path,
        primary_http,
        primary_grpc,
        None,
        Some(&primary_failover),
    );
    wait_health(&mut primary, primary_http, "leased primary");
    for sql in [
        "CREATE TABLE failover_probe (id INTEGER, name TEXT)",
        "INSERT INTO failover_probe (id, name) VALUES (1, 'initial-snapshot')",
    ] {
        post_sql_ok(primary_http, sql, "primary query failed");
    }

    let mut replica = spawn_node(
        &replica_path,
        replica_http,
        replica_grpc,
        Some(primary_grpc),
        Some(&replica_failover),
    );
    wait_health(&mut replica, replica_http, "promotion candidate");
    wait_for_follower_row(replica_http, 1, "initial-snapshot");

    // Stop another durable replica at the initial frontier so failover exercises bounded basebackup recovery.
    let mut follower = spawn_node(
        &follower_path,
        follower_http,
        follower_grpc,
        Some(primary_grpc),
        Some(&follower_failover),
    );
    wait_health(
        &mut follower,
        follower_http,
        "lagging promotion-era replica",
    );
    wait_for_follower_row(follower_http, 1, "initial-snapshot");
    let _ = follower.stop_and_read_output();
    let follower_replica_id = {
        let id = open_primary_replica_dev(&follower_path, true).replication_replica_id();
        assert!(!id.is_empty(), "replica identity must be durable");
        id
    };

    post_sql_ok(
        primary_http,
        "UPDATE failover_probe SET name = 'before-promotion' WHERE id = 1",
        "post-bootstrap source update",
    );
    wait_for_follower_row(replica_http, 1, "before-promotion");

    // Seed negative upload sentinel: replica checkpoint must not overwrite remote backend object.
    let legacy_payload = backend_root.join("manual-promotion");
    let legacy_payload_bytes = b"a replica must not publish over this backend object";
    std::fs::write(&legacy_payload, legacy_payload_bytes).expect("backend payload sentinel");
    let (st, cp) = http_request(replica_http, "POST", "/checkpoint", None);
    assert_eq!(st, 200, "replica local checkpoint failed: {cp}");
    assert_eq!(
        std::fs::read(&legacy_payload).expect("backend payload after replica checkpoint"),
        legacy_payload_bytes
    );

    let _ = primary.stop_and_read_output();
    let foreign_head = backend_root.join("manual-promotion.serverless/HEAD.json");
    std::fs::create_dir_all(foreign_head.parent().expect("head directory"))
        .expect("create unrelated serverless directory");
    let foreign_head_bytes = b"unrelated serverless publication must remain untouched";
    std::fs::write(&foreign_head, foreign_head_bytes).expect("old serverless control object");

    let promote_body = String::from_utf8(
        FailoverPromotionRequest {
            holder_id: Some("replica-b".to_string()),
            ttl_ms: Some(30_000),
        }
        .encode_json(),
    )
    .expect("promotion request JSON");
    let promotion = poll_until(Duration::from_secs(10), 100, || {
        let (st, body) = http_request(
            replica_http,
            "POST",
            "/admin/failover/promote",
            Some(&promote_body),
        );
        if st == 200 {
            Ok(FailoverPromotionReply::decode_json(body.as_bytes())
                .expect("promotion response contract"))
        } else {
            assert_eq!(st, 409, "unexpected promotion failure: {body}");
            Err(format!("old writer lease did not expire: {body}"))
        }
    });
    assert_eq!(promotion.holder_id, "replica-b");
    assert_eq!(promotion.term, 2);
    assert!(promotion.applied_lsn > 0, "promotion={promotion:?}");

    let _ = replica.stop_and_read_output();
    let promoted_failover = mk_cfg("replica-b", promotion.term, true);
    let mut promoted = spawn_node(
        &replica_path,
        replica_http,
        replica_grpc,
        None,
        Some(&promoted_failover),
    );
    wait_health(&mut promoted, replica_http, "promoted primary");
    let (st, retention) = http_request(replica_http, "GET", "/replication/status", None);
    assert_eq!(st, 200, "promoted replication status: {retention}");
    assert!(
        retention.contains(r#""wal_retention_error":false"#),
        "promoted primary must calculate WAL retention: {retention}"
    );

    let follower_failover = mk_cfg("follower-c", promotion.term, false);
    let mut follower = spawn_node(
        &follower_path,
        follower_http,
        follower_grpc,
        Some(replica_grpc),
        Some(&follower_failover),
    );
    wait_health(
        &mut follower,
        follower_http,
        "replica following the new primary",
    );

    let rt = client_rt();
    let client = rt
        .block_on(Reddb::connect(&format!("grpc://127.0.0.1:{replica_grpc}")))
        .expect("connect public facade to promoted primary");
    rt.block_on(
        client.query("INSERT INTO failover_probe (id, name) VALUES (2, 'after-promotion')"),
    )
    .expect("post-promotion write");
    for (id, expected) in [(1, "before-promotion"), (2, "after-promotion")] {
        let res = rt
            .block_on(client.query_with_options(
                &format!("SELECT name FROM failover_probe WHERE id = {id}"),
                QueryOptions::strong(),
            ))
            .expect("strong read");
        assert!(contains_text(&res, expected), "row {id}={res:?}");
    }

    poll_until(REPLICATION_TIMEOUT, 50, || {
        let (st, row) = post_sql(
            follower_http,
            "SELECT name FROM failover_probe WHERE id = 2",
        );
        let (_, repl) = http_request(follower_http, "GET", "/replication/status", None);
        if repl.contains(r#""state":"rebootstrap_ready""#) {
            return Ok(());
        }
        assert!(
            !(st == 200 && row.contains("after-promotion")),
            "fixture must exercise bounded basebackup recovery: {repl}"
        );
        Err(format!(
            "lagging replica did not stage recovery: row={row}; replication={repl}"
        ))
    });
    let rebootstrap_marker = reddb_file::layout::rebootstrap_ready_marker_path(&follower_path);
    let rebootstrap_pending = reddb_file::layout::rebootstrap_pending_path(&follower_path);
    assert!(
        rebootstrap_marker.exists(),
        "ready state must follow durable marker publication"
    );
    assert!(
        rebootstrap_pending.exists(),
        "ready state must retain the complete pending database"
    );
    let _ = follower.stop_and_read_output();

    follower = spawn_node(
        &follower_path,
        follower_http,
        follower_grpc,
        Some(replica_grpc),
        Some(&follower_failover),
    );
    wait_live(
        &mut follower,
        follower_http,
        "replica after one explicit rebootstrap reopen",
    );
    assert!(
        !rebootstrap_marker.exists(),
        "reopen must consume the ready marker"
    );
    assert!(
        !rebootstrap_pending.exists(),
        "reopen must promote the pending database"
    );
    wait_for_follower_row(follower_http, 1, "before-promotion");
    wait_for_follower_row(follower_http, 2, "after-promotion");
    assert_eq!(
        std::fs::read(&foreign_head).expect("unrelated head after promotion"),
        foreign_head_bytes
    );

    let _ = promoted.stop_and_read_output();
    let lease_path = backend_root.join(reddb_file::serverless_writer_lease_key(
        "leases/",
        "manual-promotion",
    ));
    let expired_lease_bytes = std::fs::read(&lease_path).expect("read promoted writer lease");
    let expired_lease = reddb_file::decode_serverless_writer_lease_json(&expired_lease_bytes)
        .expect("decode promoted writer lease");
    assert_eq!(expired_lease.term, promotion.term);
    poll_until(Duration::from_secs(10), 25, || {
        let now_ms = u64::try_from(
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("system time after epoch")
                .as_millis(),
        )
        .expect("current epoch ms fit u64");
        if expired_lease.is_expired(now_ms) {
            Ok(())
        } else {
            Err(format!(
                "promoted writer lease did not expire after shutdown: {expired_lease:?}"
            ))
        }
    });

    let mut stale_primary = spawn_node(
        &primary_path,
        stale_http,
        stale_grpc,
        None,
        Some(&primary_failover),
    );
    let stale_output = wait_for_exit(&mut stale_primary, Duration::from_secs(10), "stale primary");
    assert!(
        stale_output
            .to_ascii_lowercase()
            .contains("fenced lease op"),
        "stale primary did not report term fencing:\n{stale_output}"
    );
    assert_eq!(
        std::fs::read(&lease_path).expect("lease after stale primary restart"),
        expired_lease_bytes,
        "a stale term must not mutate or reacquire an expired newer-term lease"
    );

    let mut reopened = spawn_node(
        &replica_path,
        replica_http,
        replica_grpc,
        None,
        Some(&promoted_failover),
    );
    wait_health(&mut reopened, replica_http, "restarted promoted primary");
    let client = rt
        .block_on(Reddb::connect(&format!("grpc://127.0.0.1:{replica_grpc}")))
        .expect("reconnect after a second crash");
    for (id, expected) in [(1, "before-promotion"), (2, "after-promotion")] {
        let res = rt
            .block_on(client.query_with_options(
                &format!("SELECT name FROM failover_probe WHERE id = {id}"),
                QueryOptions::strong(),
            ))
            .expect("cold acknowledged row");
        assert_eq!(res.rows.len(), 1, "row {id}: {res:?}");
        assert!(contains_text(&res, expected), "row {id}: {res:?}");
    }
    rt.block_on(client.query("INSERT INTO failover_probe (id, name) VALUES (3, 'after-restart')"))
        .expect("writer makes progress after restart");
    wait_for_follower_row(follower_http, 3, "after-restart");
    let _ = follower.stop_and_read_output();
    assert_eq!(
        open_primary_replica_dev(&follower_path, true).replication_replica_id(),
        follower_replica_id,
        "basebackup recovery must preserve the target replica identity"
    );
    let scan = rt
        .block_on(client.query_with_options(
            "SELECT id, name FROM failover_probe ORDER BY id",
            QueryOptions::strong(),
        ))
        .expect("scan agrees with cold points and new write");
    assert_eq!(scan.rows.len(), 3, "scan={scan:?}");
    for expected in ["before-promotion", "after-promotion", "after-restart"] {
        assert!(contains_text(&scan, expected), "scan={scan:?}");
    }
    let (st, cp) = http_request(replica_http, "POST", "/checkpoint", None);
    assert_eq!(st, 200, "promoted checkpoint failed: {cp}");

    let backup = open_primary_replica_dev(&backend_root.join("manual-promotion"), true);
    let catalog = backup
        .primary_replica_slot_catalog()
        .expect("read persisted promoted slots")
        .expect("promoted slot catalog");
    assert_eq!(catalog.timeline.0, 2);
    assert_eq!(
        catalog.slots.len(),
        1,
        "promoted node must not retain its former upstream slot: {catalog:?}"
    );
    assert_eq!(catalog.slots[0].replica_id, follower_replica_id);
    assert!(catalog.slots.iter().all(|s| s.timeline.0 == 2));
    backup
        .primary_replica_wal_retention_plan()
        .expect("retention catalog")
        .expect("backup retention plan");
    let restored = backup
        .execute_query("SELECT id, name FROM failover_probe ORDER BY id")
        .expect("read backup rows");
    let names: Vec<_> = restored
        .result
        .records
        .iter()
        .map(|row| {
            row.get("name")
                .and_then(|v| v.as_text())
                .expect("backup name")
        })
        .collect();
    assert_eq!(
        names,
        ["before-promotion", "after-promotion", "after-restart"]
    );
    assert_eq!(
        std::fs::read(&foreign_head).expect("unrelated head after restart"),
        foreign_head_bytes
    );
}
