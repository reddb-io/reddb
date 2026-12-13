//! Grouped integration-test harness for the related domain files.
//!
//! Cargo builds one linked binary per integration target. Keep the
//! original test files in `tests/` and include them here so test names
//! remain scoped by their source file while link count stays small.

#![allow(unexpected_cfgs)]

#[path = "../support/mod.rs"]
mod support;

pub(crate) mod repl_helpers {
    use std::fs::File;
    use std::io::{BufRead, BufReader, Read, Write};
    use std::net::{TcpListener, TcpStream};
    use std::path::{Path, PathBuf};
    use std::process::{Child, Command, Stdio};
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    use reddb::auth::policies::Policy;
    use reddb::auth::store::PrincipalRef;
    use reddb::auth::{AuthConfig, AuthStore, Role, UserId};
    use reddb::grpc::proto::red_db_client::RedDbClient;
    use reddb::grpc::proto::JsonPayloadRequest;
    use reddb::{GrpcServerOptions, RedDBGrpcServer, RedDBOptions, RedDBRuntime};
    use tonic::metadata::MetadataValue;
    use tonic::transport::Endpoint;

    pub fn red_binary() -> PathBuf {
        PathBuf::from(env!("CARGO_BIN_EXE_red"))
    }

    pub fn free_ports(count: usize) -> Vec<u16> {
        let listeners: Vec<_> = (0..count)
            .map(|_| TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port"))
            .collect();
        listeners
            .iter()
            .map(|l| l.local_addr().expect("local addr").port())
            .collect()
    }

    pub struct ChildGuard {
        pub child: Child,
        pub log_path: PathBuf,
    }

    impl ChildGuard {
        pub fn spawn_logged(mut cmd: Command, log_path: PathBuf) -> Self {
            let out = File::create(&log_path).expect("create child output log");
            let err = out.try_clone().expect("clone child output log");
            let child = cmd
                .stdin(Stdio::null())
                .stdout(Stdio::from(out))
                .stderr(Stdio::from(err))
                .spawn()
                .expect("spawn child process");
            Self { child, log_path }
        }

        pub fn has_exited(&mut self) -> bool {
            self.child.try_wait().expect("poll child").is_some()
        }

        pub fn kill_hard(&mut self) {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }

        pub fn read_log(&self) -> String {
            std::fs::read_to_string(&self.log_path).unwrap_or_default()
        }

        pub fn stop_and_read_output(&mut self) -> String {
            self.kill_hard();
            self.read_log()
        }
    }

    impl Drop for ChildGuard {
        fn drop(&mut self) {
            self.kill_hard();
        }
    }

    pub fn http_try_request(
        port: u16,
        method: &str,
        path: &str,
        body: Option<&str>,
        timeout_secs: u64,
    ) -> Result<(u16, String), String> {
        let mut stream = TcpStream::connect(("127.0.0.1", port)).map_err(|e| e.to_string())?;
        let t = Some(Duration::from_secs(timeout_secs));
        stream.set_read_timeout(t).map_err(|e| e.to_string())?;
        stream.set_write_timeout(t).map_err(|e| e.to_string())?;
        let mut req =
            format!("{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n");
        if let Some(body) = body {
            req.push_str(&format!(
                "Content-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
                body.len()
            ));
        } else {
            req.push_str("\r\n");
        }
        stream
            .write_all(req.as_bytes())
            .map_err(|e| e.to_string())?;
        let mut raw = Vec::new();
        stream.read_to_end(&mut raw).map_err(|e| e.to_string())?;
        let raw = String::from_utf8_lossy(&raw);
        let status = raw
            .split_whitespace()
            .nth(1)
            .and_then(|v| v.parse::<u16>().ok())
            .ok_or_else(|| format!("missing HTTP status in {raw}"))?;
        let body_part = raw
            .split_once("\r\n\r\n")
            .map(|(_, b)| b)
            .unwrap_or_default();
        Ok((status, body_part.to_string()))
    }

    pub fn http_request(port: u16, method: &str, path: &str, body: Option<&str>) -> (u16, String) {
        let (status, resp) = http_try_request(port, method, path, body, 5)
            .unwrap_or_else(|e| panic!("HTTP {method} {path} on port {port} failed: {e}"));
        (status, resp)
    }

    pub fn wait_for_probe(
        child: &mut ChildGuard,
        port: u16,
        name: &str,
        path: &str,
        timeout: Duration,
    ) {
        let deadline = Instant::now() + timeout;
        let mut last = String::new();
        while Instant::now() < deadline {
            if child.has_exited() {
                panic!(
                    "{name} exited before becoming healthy; output:\n{}",
                    child.stop_and_read_output()
                );
            }
            if let Ok(mut stream) = TcpStream::connect(("127.0.0.1", port)) {
                let _ = stream.set_read_timeout(Some(Duration::from_secs(1)));
                let _ = stream.set_write_timeout(Some(Duration::from_secs(1)));
                let req =
                    format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
                let _ = stream.write_all(req.as_bytes());
                let mut line = String::new();
                let _ = BufReader::new(stream).read_line(&mut line);
                if line.starts_with("HTTP/1.1 200") {
                    return;
                }
                last = line;
            }
            std::thread::sleep(Duration::from_millis(60));
        }
        panic!(
            "{name} did not become healthy on port {port}; last status={last:?}; output:\n{}",
            child.stop_and_read_output()
        );
    }

    pub fn wait_for_exit(child: &mut ChildGuard, timeout: Duration, name: &str) -> String {
        let deadline = Instant::now() + timeout;
        while Instant::now() < deadline {
            if child.has_exited() {
                return child.read_log();
            }
            std::thread::sleep(Duration::from_millis(100));
        }
        panic!(
            "{name} did not exit within {timeout:?}; output:\n{}",
            child.stop_and_read_output()
        );
    }

    pub fn open_primary_replica_dev(path: &Path, read_only: bool) -> RedDBRuntime {
        let opts = RedDBOptions::persistent(path)
            .with_storage_profile(reddb::StorageDeployPreset::PrimaryReplicaDev.selection())
            .expect("native storage profile");
        let opts = if read_only {
            opts.with_read_only(true)
        } else {
            opts
        };
        RedDBRuntime::with_options(opts).expect("open primary-replica-dev runtime")
    }

    pub async fn connect_grpc(port: u16) -> RedDbClient<tonic::transport::Channel> {
        let endpoint = Endpoint::from_shared(format!("http://127.0.0.1:{port}"))
            .expect("valid endpoint")
            .timeout(Duration::from_secs(10))
            .connect_timeout(Duration::from_secs(5));
        RedDbClient::new(endpoint.connect().await.expect("client connect"))
    }

    pub fn auth_store(require_auth: bool) -> Arc<AuthStore> {
        Arc::new(AuthStore::new(AuthConfig {
            enabled: require_auth,
            require_auth,
            ..AuthConfig::default()
        }))
    }

    pub fn install_policy(
        store: &AuthStore,
        username: &str,
        id: &str,
        actions: &[&str],
        resource: &str,
    ) {
        let actions_json = actions
            .iter()
            .map(|a| format!("\"{a}\""))
            .collect::<Vec<_>>()
            .join(",");
        let policy_json = format!(
            r#"{{"id":"{id}","version":1,"statements":[{{"effect":"allow","actions":[{actions_json}],"resources":["{resource}"]}}]}}"#
        );
        store
            .put_policy(Policy::from_json_str(&policy_json).expect("policy parses"))
            .expect("put policy");
        store
            .attach_policy(PrincipalRef::User(UserId::platform(username)), id)
            .expect("attach policy");
    }

    pub fn add_replica_user(store: &AuthStore, username: &str, actions: &[&str]) -> String {
        store
            .create_user(username, "p", Role::Read)
            .expect("create replica user");
        let key = store
            .create_api_key(username, &format!("key-{username}"), Role::Read)
            .expect("create api key");
        install_policy(
            store,
            username,
            &format!("p_{username}_replication"),
            actions,
            "cluster:replication",
        );
        key.key
    }

    pub async fn spawn_grpc_server(
        runtime: RedDBRuntime,
        store: Arc<AuthStore>,
    ) -> (u16, tokio::task::JoinHandle<()>) {
        let port = crate::support::pick_port();
        let server = RedDBGrpcServer::with_options(
            runtime,
            GrpcServerOptions {
                bind_addr: format!("127.0.0.1:{port}"),
                tls: None,
            },
            store,
        );
        let handle = tokio::spawn(async move {
            let _ = server.serve().await;
        });
        crate::support::wait_for_port(port, 5000).await;
        (port, handle)
    }

    pub fn bearer_request<T>(message: T, token: &str) -> tonic::Request<T> {
        let mut request = tonic::Request::new(message);
        let value: MetadataValue<_> = format!("Bearer {token}").parse().expect("bearer metadata");
        request.metadata_mut().insert("authorization", value);
        request
    }

    pub fn json_request(
        payload_json: String,
        token: Option<&str>,
    ) -> tonic::Request<JsonPayloadRequest> {
        let msg = JsonPayloadRequest { payload_json };
        match token {
            Some(tok) => bearer_request(msg, tok),
            None => tonic::Request::new(msg),
        }
    }

    pub fn pull_request(
        replica_id: &str,
        since_lsn: u64,
        max_count: usize,
        await_data: Option<u64>,
        token: Option<&str>,
    ) -> tonic::Request<JsonPayloadRequest> {
        let payload = match await_data {
            Some(timeout_ms) => format!(
                r#"{{"replica_id":"{replica_id}","since_lsn":{since_lsn},"max_count":{max_count},"await_data":true,"await_timeout_ms":{timeout_ms}}}"#
            ),
            None => format!(
                r#"{{"replica_id":"{replica_id}","since_lsn":{since_lsn},"max_count":{max_count}}}"#
            ),
        };
        json_request(payload, token)
    }

    pub fn ack_request(
        replica_id: &str,
        applied_lsn: u64,
        durable_lsn: u64,
        token: Option<&str>,
    ) -> tonic::Request<JsonPayloadRequest> {
        json_request(
            format!(
                r#"{{"replica_id":"{replica_id}","applied_lsn":{applied_lsn},"durable_lsn":{durable_lsn}}}"#
            ),
            token,
        )
    }

    pub fn metric_value(body: &str, prefix: &str) -> u64 {
        for line in body.lines() {
            if let Some(value) = line.strip_prefix(prefix) {
                return value
                    .trim()
                    .parse::<u64>()
                    .unwrap_or_else(|_| panic!("invalid metric value for {prefix:?}: {line}"));
            }
        }
        panic!("metric line not found: {prefix:?}\n{body}");
    }
}

#[path = "chaos/chaos_replica_apply_divergence.rs"]
mod chaos_replica_apply_divergence;

#[path = "chaos/chaos_replica_apply_gap.rs"]
mod chaos_replica_apply_gap;

#[path = "../e2e_issue_596_materialized_view_replica_replay.rs"]
mod e2e_issue_596_materialized_view_replica_replay;

#[path = "../e2e_issue_835_replication_stale_term_fence.rs"]
mod e2e_issue_835_replication_stale_term_fence;

#[path = "replication/e2e_issue_813_replica_repull_idempotent.rs"]
mod e2e_issue_813_replica_repull_idempotent;

#[path = "replication/e2e_issue_815_replica_responsive_under_apply.rs"]
mod e2e_issue_815_replica_responsive_under_apply;

#[path = "replication/e2e_issue_817_replication_metrics.rs"]
mod e2e_issue_817_replication_metrics;

#[path = "replication/e2e_issue_820_replication_auth.rs"]
mod e2e_issue_820_replication_auth;

#[path = "replication/e2e_issue_824_replication_ttl.rs"]
mod e2e_issue_824_replication_ttl;

#[path = "replication/e2e_issue_826_replication_flow_control.rs"]
mod e2e_issue_826_replication_flow_control;

#[path = "replication/e2e_issue_827_causal_bookmarks.rs"]
mod e2e_issue_827_causal_bookmarks;

#[path = "replication/e2e_issue_828_replication_tail_follow.rs"]
mod e2e_issue_828_replication_tail_follow;

#[path = "replication/e2e_issue_829_replication_mtls_identity.rs"]
mod e2e_issue_829_replication_mtls_identity;

#[path = "replication/e2e_issue_830_replication_bootstrap.rs"]
mod e2e_issue_830_replication_bootstrap;

#[path = "replication/e2e_issue_833_replication_failover.rs"]
mod e2e_issue_833_replication_failover;

#[path = "replication/e2e_issue_840_replication_auto_rollback.rs"]
mod e2e_issue_840_replication_auto_rollback;

#[path = "replication/e2e_issue_1836_ownership_admission.rs"]
mod e2e_issue_1836_ownership_admission;

#[path = "replication/e2e_issue_1843_replica_authority_divergence.rs"]
mod e2e_issue_1843_replica_authority_divergence;

#[path = "replication/e2e_issue_2134_term_fence_apply.rs"]
mod e2e_issue_2134_term_fence_apply;

#[path = "replication/e2e_cli_primary_replica.rs"]
mod e2e_cli_primary_replica;

#[path = "replication/e2e_cli_supervisor_failover.rs"]
mod e2e_cli_supervisor_failover;

#[path = "replication/e2e_cli_sharded_cluster.rs"]
mod e2e_cli_sharded_cluster;

#[path = "replication/e2e_replica_readonly.rs"]
mod e2e_replica_readonly;

#[path = "replication/jepsen_black_box_harness.rs"]
mod jepsen_black_box_harness;

#[path = "replication/maelstrom_protocol_model.rs"]
mod maelstrom_protocol_model;
