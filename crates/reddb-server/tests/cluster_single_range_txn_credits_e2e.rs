//! ADR 0089 Step 4 Workload 3 — Multi-Table SQL AI Credits Escrow E2E suite:
//! 1. `step4_colocated_ai_credits_escrow_txn_commits_rolls_back_and_rejects_cross_range`:
//!    3-node cluster with `credit_accounts`, `credit_holds`, and `credit_ledger` placed
//!    on the same single range owner and explicitly co-located via
//!    `configure_colocated_collections("default", "credit_holds", "credit_accounts")` and
//!    `configure_colocated_collections("default", "credit_ledger", "credit_accounts")`,
//!    plus non-co-located `unrelated_audit` on a different owner/range. Exercises
//!    `BEGIN ... UPDATE credit_accounts ... INSERT INTO credit_holds ... INSERT INTO
//!    credit_ledger ... COMMIT`, verifies exact conservation (`balance + active_holds ==
//!    initial_balance`), verifies `ROLLBACK` leaves all 3 tables untouched, and verifies
//!    that touching both `credit_accounts` and `unrelated_audit` in one transaction fails
//!    closed with zero partial state.
//! 2. `step4_ai_credits_escrow_survives_owner_kill_and_persistent_restart`:
//!    Persistent 3-node RF=3 cluster running multi-table SQL escrow commits before owner
//!    kill (`kill_and_release`), failing over, committing post-failover escrow
//!    transactions, restarting the killed node on its persistent disk, and verifying 100%
//!    escrow conservation and 3-node row parity across `credit_accounts`, `credit_holds`,
//!    and `credit_ledger`.

use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use reddb_server::api::RedDBOptions;
use reddb_server::auth::{AuthConfig, AuthStore};
use reddb_server::cluster::failure_domain::{FailureDomainMap, SpreadLevel};
use reddb_server::cluster::live_coordinator::node_id_from_identity;
use reddb_server::cluster::{
    ClusterConfig, ClusterPeerInfo, CollectionId, LiveClusterCoordinator, RangeId, RangeOwnership,
};
use reddb_server::grpc::{GrpcServerOptions, RedDBGrpcServer};
use reddb_server::replication::supervisor::{SupervisorConfig, SupervisorMode, SupervisorNode};
use reddb_server::replication::{CommitPolicy, FailoverProfile};
use reddb_server::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
use reddb_server::runtime::query_request::{PreparedRegistry, QueryRequest, QueryRequestExecutor};
use reddb_server::runtime::RedDBRuntime;
use reddb_server::server::RedDBServer;
use reddb_types::Value;

const DEFAULT_DATABASE: &str = "default";

struct ConnectionIdGuard;

impl ConnectionIdGuard {
    fn enter(connection_id: u64) -> Self {
        set_current_connection_id(connection_id);
        Self
    }
}

impl Drop for ConnectionIdGuard {
    fn drop(&mut self) {
        clear_current_connection_id();
    }
}

fn bind_free_tcp() -> (TcpListener, u16) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
    let port = listener.local_addr().expect("local addr").port();
    (listener, port)
}

async fn bind_tcp_with_retry(port: u16) -> TcpListener {
    let addr = format!("127.0.0.1:{port}");
    for attempt in 0..40u32 {
        match TcpListener::bind(&addr) {
            Ok(listener) => return listener,
            Err(_) if attempt < 39 => tokio::time::sleep(Duration::from_millis(25)).await,
            Err(err) => panic!("rebind {addr} failed after retries: {err}"),
        }
    }
    unreachable!("retry loop returns or panics")
}

async fn open_runtime_with_retry(db_path: PathBuf) -> RedDBRuntime {
    for attempt in 0..40u32 {
        let path_clone = db_path.clone();
        let res = tokio::task::spawn_blocking(move || {
            RedDBRuntime::with_options(RedDBOptions::persistent(&path_clone))
        })
        .await
        .expect("join open runtime");
        match res {
            Ok(rt) => return rt,
            Err(_) if attempt < 39 => tokio::time::sleep(Duration::from_millis(25)).await,
            Err(err) => panic!("open runtime {} failed: {err}", db_path.display()),
        }
    }
    unreachable!("retry loop returns or panics")
}

fn exec_sql(
    runtime: &RedDBRuntime,
    sql: &str,
) -> Result<reddb_server::runtime::OwnedQueryResult, reddb_server::api::RedDBError> {
    let prepared = PreparedRegistry::new();
    QueryRequestExecutor::new(runtime, &prepared).execute(QueryRequest::sql(sql, Vec::new()))
}

fn is_retryable_live_err(err: &reddb_server::api::RedDBError) -> bool {
    let msg = err.to_string().to_ascii_lowercase();
    msg.contains("stale ownership epoch")
        || msg.contains("fenced by hot-mirror")
        || msg.contains("not range owner")
        || msg.contains("expected epoch")
        || msg.contains("moved")
        || msg.contains("range transfer")
        || msg.contains("quorum")
        || msg.contains("unavailable")
        || msg.contains("forwarded query outcome unknown")
        || msg.contains("timeout")
        || msg.contains("waiting for cluster admission")
        || msg.contains("local_install_pending")
}

fn exec_sql_with_retry(runtime: &RedDBRuntime, sql: &str) {
    for attempt in 0..40usize {
        match exec_sql(runtime, sql) {
            Ok(_) => return,
            Err(err) if attempt < 39 && is_retryable_live_err(&err) => {
                std::thread::sleep(Duration::from_millis(50));
            }
            Err(err) => panic!("SQL `{sql}` failed: {err}"),
        }
    }
}

fn val_as_i64(val: Option<&Value>) -> Option<i64> {
    match val? {
        Value::Integer(n) | Value::BigInt(n) => Some(*n),
        Value::UnsignedInteger(u) => i64::try_from(*u).ok(),
        _ => None,
    }
}

fn val_as_text(val: Option<&Value>) -> Option<String> {
    match val? {
        Value::Text(t) => Some(t.to_string()),
        _ => None,
    }
}

fn http_request(addr: SocketAddr, method: &str, path: &str, body: &str) -> (u16, String) {
    let mut stream = TcpStream::connect(addr).expect("connect test http server");
    stream
        .set_read_timeout(Some(Duration::from_secs(30)))
        .expect("set http read timeout");
    let request = format!(
        "{method} {path} HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\n\
         Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    stream
        .write_all(request.as_bytes())
        .expect("write http request");
    stream.flush().expect("flush http request");
    let mut raw = String::new();
    stream.read_to_string(&mut raw).expect("read http response");
    let status = raw
        .split(' ')
        .nth(1)
        .and_then(|code| code.parse::<u16>().ok())
        .unwrap_or_else(|| panic!("malformed HTTP response: {raw}"));
    let body_text = raw
        .split_once("\r\n\r\n")
        .map(|(_, b)| b.to_owned())
        .unwrap_or_default();
    (status, body_text)
}

async fn http_query_json_with_retry(runtime: RedDBRuntime, sql: &str) -> serde_json::Value {
    let body = serde_json::json!({ "query": sql }).to_string();
    for attempt in 0..25usize {
        let rt_clone = runtime.clone();
        let body_clone = body.clone();
        let (status, resp_body) = tokio::task::spawn_blocking(move || {
            let (listener, _) = bind_free_tcp();
            let addr = listener.local_addr().expect("http addr");
            let server = RedDBServer::new(rt_clone);
            let handle = std::thread::spawn(move || {
                let _ = server.serve_one_on(listener);
            });
            let reply = http_request(addr, "POST", "/query", &body_clone);
            let _ = handle.join();
            reply
        })
        .await
        .expect("join http_query_once");

        if (status == 503 || status == 504) && attempt < 24 {
            tokio::time::sleep(Duration::from_millis(60)).await;
            continue;
        }
        assert_eq!(
            status, 200,
            "POST /query for `{sql}` returned status {status}: {resp_body}"
        );
        let parsed: serde_json::Value = serde_json::from_str(&resp_body)
            .unwrap_or_else(|err| panic!("invalid JSON for `{sql}`: {err}: {resp_body}"));
        assert_eq!(
            parsed["ok"].as_bool(),
            Some(true),
            "POST /query `{sql}` returned ok != true: {parsed}"
        );
        return parsed;
    }
    unreachable!("retry loop returns or panics")
}

struct LiveClusterNode {
    node_id: String,
    grpc_port: u16,
    db_path: PathBuf,
    runtime: RedDBRuntime,
    supervisor: Arc<SupervisorNode>,
    coordinator: Arc<LiveClusterCoordinator>,
    grpc_task: Option<tokio::task::JoinHandle<()>>,
    node_rt: Option<tokio::runtime::Runtime>,
}

impl LiveClusterNode {
    async fn kill_and_release(mut self) {
        self.supervisor.stop();
        if let Some(task) = self.grpc_task.take() {
            task.abort();
            let _ = task.await;
        }
        self.runtime.detach_cluster_coordinator();
        let rt = self.runtime.clone();
        let node_rt = self.node_rt.take();
        drop(self);
        let _ = tokio::task::spawn_blocking(move || {
            if let Some(nrt) = node_rt {
                nrt.shutdown_timeout(Duration::from_secs(2));
            }
            let _ = rt.graceful_shutdown(false);
            drop(rt);
        })
        .await;
    }
}

impl Drop for LiveClusterNode {
    fn drop(&mut self) {
        self.supervisor.stop();
        if let Some(task) = self.grpc_task.take() {
            task.abort();
        }
        if let Some(nrt) = self.node_rt.take() {
            nrt.shutdown_background();
        }
    }
}

struct NodeBootParams {
    cluster_id: String,
    node_id: String,
    grpc_port: u16,
    listener: TcpListener,
    db_path: PathBuf,
    peers: Vec<ClusterPeerInfo>,
    domains: BTreeMap<String, FailureDomainMap>,
    spread_key: Option<SpreadLevel>,
    replication_factor: usize,
    ranges_per_collection: usize,
    commit_policy: CommitPolicy,
    failover_unreachable_ms: u64,
    lease_window_ms: u64,
    lease_safety_margin_ms: u64,
}

async fn boot_single_node(params: NodeBootParams) -> LiveClusterNode {
    if let Some(parent) = params.db_path.parent() {
        std::fs::create_dir_all(parent).expect("mkdir node dir");
    }
    let runtime = open_runtime_with_retry(params.db_path.clone()).await;
    let grpc_addr = format!("http://127.0.0.1:{}", params.grpc_port);
    let sup_peers: Vec<_> = params
        .peers
        .iter()
        .map(ClusterPeerInfo::to_supervisor_peer)
        .collect();
    let sup_cfg = SupervisorConfig::from_failover_profile(
        params.node_id.clone(),
        grpc_addr.clone(),
        sup_peers,
        FailoverProfile::AGGRESSIVE,
    )
    .with_cluster_id(params.cluster_id.clone())
    .with_mode(SupervisorMode::ShardedCluster)
    .with_timings(
        40,
        360,
        80,
        params.lease_window_ms,
        params.lease_safety_margin_ms,
    );
    let supervisor = SupervisorNode::new_data(runtime.clone(), sup_cfg);

    let mut cluster_cfg = ClusterConfig::new(
        params.cluster_id,
        params.node_id.clone(),
        grpc_addr,
        String::new(),
        String::new(),
        params.peers,
    )
    .with_replication_factor(params.replication_factor)
    .with_ranges_per_collection(params.ranges_per_collection)
    .with_default_commit_policy(params.commit_policy)
    .with_failover_unreachable_ms(params.failover_unreachable_ms)
    .with_failure_domains(params.domains);
    if let Some(level) = params.spread_key {
        cluster_cfg = cluster_cfg.with_spread_key(level);
    }

    let node_rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("build per-node tokio runtime");
    let node_handle = node_rt.handle().clone();

    let coordinator = LiveClusterCoordinator::new(cluster_cfg, Arc::clone(&supervisor));
    coordinator
        .attach_runtime(runtime.clone(), node_handle.clone())
        .expect("attach runtime");

    let auth_store = Arc::new(AuthStore::new(AuthConfig {
        enabled: false,
        require_auth: false,
        ..AuthConfig::default()
    }));
    let grpc_server = RedDBGrpcServer::with_options(
        runtime.clone(),
        GrpcServerOptions {
            bind_addr: format!("127.0.0.1:{}", params.grpc_port),
            tls: None,
        },
        auth_store,
    )
    .with_supervisor(Arc::clone(&supervisor));

    let listener = params.listener;
    let grpc_task = node_handle.spawn(async move {
        let _ = grpc_server.serve_on(listener).await;
    });

    LiveClusterNode {
        node_id: params.node_id,
        grpc_port: params.grpc_port,
        db_path: params.db_path,
        runtime,
        supervisor,
        coordinator,
        grpc_task: Some(grpc_task),
        node_rt: Some(node_rt),
    }
}

async fn boot_regional_cluster(
    dir: &Path,
    cluster_id: &str,
    node_specs: &[(&str, &str)],
    spread_key: Option<SpreadLevel>,
    rf: usize,
    ranges_per_collection: usize,
    failover_unreachable_ms: u64,
) -> (
    Vec<LiveClusterNode>,
    Vec<ClusterPeerInfo>,
    BTreeMap<String, FailureDomainMap>,
) {
    let mut domains = BTreeMap::new();
    let mut listeners = Vec::with_capacity(node_specs.len());
    let mut peers = Vec::with_capacity(node_specs.len());

    for (node_id, fd_spec) in node_specs {
        let fd = FailureDomainMap::parse_member_spec(fd_spec).expect("valid member spec");
        let (listener, port) = bind_free_tcp();
        let grpc_addr = format!("http://127.0.0.1:{port}");
        peers.push(
            ClusterPeerInfo::data(*node_id, grpc_addr, "", "")
                .with_failure_domains(fd.as_map().clone()),
        );
        domains.insert((*node_id).to_owned(), fd);
        listeners.push(((*node_id).to_owned(), listener, port));
    }

    let mut nodes = Vec::with_capacity(listeners.len());
    for (node_id, listener, grpc_port) in listeners {
        let db_path = dir.join(&node_id).join("data.rdb");
        let node = boot_single_node(NodeBootParams {
            cluster_id: cluster_id.to_owned(),
            node_id,
            grpc_port,
            listener,
            db_path,
            peers: peers.clone(),
            domains: domains.clone(),
            spread_key: spread_key.clone(),
            replication_factor: rf,
            ranges_per_collection,
            commit_policy: CommitPolicy::Quorum,
            failover_unreachable_ms,
            lease_window_ms: 2_500,
            lease_safety_margin_ms: 2_200,
        })
        .await;
        nodes.push(node);
    }

    let expected_remote = u32::try_from(node_specs.len().saturating_sub(1)).expect("peer count");
    wait_for_cluster_ready(&nodes, expected_remote).await;
    (nodes, peers, domains)
}

async fn wait_for_cluster_ready(nodes: &[LiveClusterNode], min_peers_reachable: u32) {
    let deadline = Instant::now() + Duration::from_secs(15);
    while Instant::now() < deadline {
        let has_leader = nodes.iter().any(|n| {
            n.supervisor.is_control_leader()
                && n.supervisor.handle_status().peers_reachable >= min_peers_reachable
        });
        let all_leased = nodes.iter().all(|n| n.supervisor.has_valid_cluster_lease());
        if has_leader && all_leased {
            return;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("cluster failed to elect leader with {min_peers_reachable} reachable peers and leases");
}

async fn wait_for_data_ready(nodes: &[LiveClusterNode]) {
    let deadline = Instant::now() + Duration::from_secs(12);
    while Instant::now() < deadline {
        if nodes.iter().all(|n| {
            n.coordinator.sync_from_supervisor_log();
            n.coordinator.readiness_snapshot().data_complete
                && n.supervisor.has_valid_cluster_lease()
        }) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
}

fn sync_all_nodes(nodes: &[LiveClusterNode]) {
    for node in nodes {
        node.coordinator.sync_from_supervisor_log();
    }
}

fn find_leader(nodes: &[LiveClusterNode]) -> &LiveClusterNode {
    nodes
        .iter()
        .find(|n| n.supervisor.is_control_leader())
        .expect("active control leader")
}

fn find_node_index(nodes: &[LiveClusterNode], node_id: &str) -> usize {
    nodes
        .iter()
        .position(|n| n.node_id == node_id)
        .unwrap_or_else(|| panic!("node `{node_id}` not found"))
}

fn range_snapshot(
    coord: &LiveClusterCoordinator,
    collection: &str,
    range_id: u64,
) -> RangeOwnership {
    let coll_id = CollectionId::new(collection).expect("valid collection id");
    coord
        .catalog_snapshot()
        .range(&coll_id, RangeId::new(range_id))
        .unwrap_or_else(|| panic!("missing range {collection}/{range_id}"))
        .clone()
}

async fn ensure_range_owner(
    nodes: &[LiveClusterNode],
    collection: &str,
    range_id: u64,
    target_owner_id: &str,
) {
    sync_all_nodes(nodes);
    let current = range_snapshot(&nodes[0].coordinator, collection, range_id);
    let current_owner = node_id_from_identity(current.owner());
    if current_owner == target_owner_id {
        return;
    }
    let leader = find_leader(nodes);
    leader
        .coordinator
        .rebalance_range_online(collection, range_id, target_owner_id)
        .await
        .unwrap_or_else(|err| {
            panic!("rebalance {collection}/{range_id} to `{target_owner_id}` failed: {err}")
        });
    sync_all_nodes(nodes);
    let updated = range_snapshot(&leader.coordinator, collection, range_id);
    assert_eq!(
        node_id_from_identity(updated.owner()),
        target_owner_id,
        "range {collection}/{range_id} owner must match `{target_owner_id}`"
    );
}

fn configure_escrow_colocation(nodes: &[LiveClusterNode]) {
    for node in nodes {
        node.coordinator
            .configure_colocated_collections(DEFAULT_DATABASE, "credit_holds", "credit_accounts")
            .expect("colocate credit_holds with credit_accounts");
        node.coordinator
            .configure_colocated_collections(DEFAULT_DATABASE, "credit_ledger", "credit_accounts")
            .expect("colocate credit_ledger with credit_accounts");
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct EscrowSnapshot {
    accounts: Vec<(i64, i64)>,
    holds: Vec<(i64, i64, i64, String)>,
    ledger: Vec<(i64, i64, i64, String)>,
}

fn read_escrow_snapshot_local(runtime: &RedDBRuntime) -> EscrowSnapshot {
    let acc_res = runtime
        .execute_query("SELECT account_id, balance FROM credit_accounts ORDER BY account_id")
        .expect("local select credit_accounts");
    let accounts = acc_res
        .result
        .records
        .iter()
        .map(|r| {
            (
                val_as_i64(r.get("account_id")).expect("account_id i64"),
                val_as_i64(r.get("balance")).expect("balance i64"),
            )
        })
        .collect();

    let holds_res = runtime
        .execute_query(
            "SELECT account_id, hold_id, amount, status \
             FROM credit_holds ORDER BY account_id, hold_id",
        )
        .expect("local select credit_holds");
    let holds = holds_res
        .result
        .records
        .iter()
        .map(|r| {
            (
                val_as_i64(r.get("account_id")).expect("hold account_id i64"),
                val_as_i64(r.get("hold_id")).expect("hold_id i64"),
                val_as_i64(r.get("amount")).expect("hold amount i64"),
                val_as_text(r.get("status")).expect("hold status text"),
            )
        })
        .collect();

    let ledger_res = runtime
        .execute_query(
            "SELECT account_id, entry_id, delta, reason \
             FROM credit_ledger ORDER BY account_id, entry_id",
        )
        .expect("local select credit_ledger");
    let ledger = ledger_res
        .result
        .records
        .iter()
        .map(|r| {
            (
                val_as_i64(r.get("account_id")).expect("ledger account_id i64"),
                val_as_i64(r.get("entry_id")).expect("entry_id i64"),
                val_as_i64(r.get("delta")).expect("delta i64"),
                val_as_text(r.get("reason")).expect("reason text"),
            )
        })
        .collect();

    EscrowSnapshot {
        accounts,
        holds,
        ledger,
    }
}

async fn read_escrow_snapshot_http(runtime: RedDBRuntime) -> EscrowSnapshot {
    let acc_json = http_query_json_with_retry(
        runtime.clone(),
        "SELECT account_id, balance FROM credit_accounts ORDER BY account_id",
    )
    .await;
    let accounts = acc_json["result"]["records"]
        .as_array()
        .expect("accounts records array")
        .iter()
        .map(|rec| {
            let vals = rec["values"].as_object().expect("account values object");
            (
                vals["account_id"].as_i64().expect("account_id i64"),
                vals["balance"].as_i64().expect("balance i64"),
            )
        })
        .collect();

    let holds_json = http_query_json_with_retry(
        runtime.clone(),
        "SELECT account_id, hold_id, amount, status \
         FROM credit_holds ORDER BY account_id, hold_id",
    )
    .await;
    let holds = holds_json["result"]["records"]
        .as_array()
        .expect("holds records array")
        .iter()
        .map(|rec| {
            let vals = rec["values"].as_object().expect("hold values object");
            (
                vals["account_id"].as_i64().expect("hold account_id i64"),
                vals["hold_id"].as_i64().expect("hold_id i64"),
                vals["amount"].as_i64().expect("hold amount i64"),
                vals["status"].as_str().expect("hold status str").to_owned(),
            )
        })
        .collect();

    let ledger_json = http_query_json_with_retry(
        runtime,
        "SELECT account_id, entry_id, delta, reason \
         FROM credit_ledger ORDER BY account_id, entry_id",
    )
    .await;
    let ledger = ledger_json["result"]["records"]
        .as_array()
        .expect("ledger records array")
        .iter()
        .map(|rec| {
            let vals = rec["values"].as_object().expect("ledger values object");
            (
                vals["account_id"].as_i64().expect("ledger account_id i64"),
                vals["entry_id"].as_i64().expect("entry_id i64"),
                vals["delta"].as_i64().expect("delta i64"),
                vals["reason"].as_str().expect("reason str").to_owned(),
            )
        })
        .collect();

    EscrowSnapshot {
        accounts,
        holds,
        ledger,
    }
}

fn assert_escrow_conservation(
    snap: &EscrowSnapshot,
    initial_balances: &BTreeMap<i64, i64>,
    context: &str,
) {
    assert_eq!(
        snap.accounts.len(),
        initial_balances.len(),
        "{context}: account row count mismatch: {snap:?}"
    );
    for (account_id, initial_balance) in initial_balances {
        let balance = snap
            .accounts
            .iter()
            .find(|(id, _)| id == account_id)
            .map(|(_, bal)| *bal)
            .unwrap_or_else(|| panic!("{context}: missing account {account_id}"));
        let active_holds: i64 = snap
            .holds
            .iter()
            .filter(|(aid, _, _, status)| aid == account_id && status == "active")
            .map(|(_, _, amt, _)| *amt)
            .sum();
        let ledger_delta: i64 = snap
            .ledger
            .iter()
            .filter(|(aid, _, _, _)| aid == account_id)
            .map(|(_, _, delta, _)| *delta)
            .sum();

        assert_eq!(
            balance + active_holds,
            *initial_balance,
            "{context}: escrow conservation violated for account {account_id}: \
             balance={balance} + active_holds={active_holds} != initial={initial_balance}"
        );
        assert_eq!(
            initial_balance + ledger_delta,
            balance,
            "{context}: ledger conservation violated for account {account_id}: \
             initial={initial_balance} + ledger_delta={ledger_delta} != balance={balance}"
        );
    }
}

async fn wait_for_escrow_local_parity(nodes: &[LiveClusterNode], expected: &EscrowSnapshot) {
    let deadline = Instant::now() + Duration::from_secs(12);
    while Instant::now() < deadline {
        let mut all_match = true;
        for node in nodes {
            let rt = node.runtime.clone();
            let snap = tokio::task::spawn_blocking(move || read_escrow_snapshot_local(&rt))
                .await
                .expect("join local escrow read");
            if &snap != expected {
                all_match = false;
                break;
            }
        }
        if all_match {
            return;
        }
        tokio::time::sleep(Duration::from_millis(40)).await;
    }
    for node in nodes {
        let rt = node.runtime.clone();
        let snap = tokio::task::spawn_blocking(move || read_escrow_snapshot_local(&rt))
            .await
            .expect("join final local escrow read");
        assert_eq!(
            &snap, expected,
            "local escrow parity mismatch on `{}`",
            node.node_id
        );
    }
}

async fn execute_escrow_txn(
    owner_runtime: RedDBRuntime,
    connection_id: u64,
    account_id: i64,
    hold_id: i64,
    entry_id: i64,
    amount: i64,
    reason: &str,
    commit: bool,
) {
    let reason = reason.to_owned();
    tokio::task::spawn_blocking(move || {
        let _conn = ConnectionIdGuard::enter(connection_id);
        exec_sql(&owner_runtime, "BEGIN").expect("BEGIN escrow txn");
        exec_sql(
            &owner_runtime,
            &format!(
                "UPDATE credit_accounts SET balance = balance - {amount} \
                 WHERE account_id = {account_id}"
            ),
        )
        .expect("UPDATE credit_accounts in escrow txn");
        exec_sql(
            &owner_runtime,
            &format!(
                "INSERT INTO credit_holds (account_id, hold_id, amount, status) \
                 VALUES ({account_id}, {hold_id}, {amount}, 'active')"
            ),
        )
        .expect("INSERT INTO credit_holds in escrow txn");
        exec_sql(
            &owner_runtime,
            &format!(
                "INSERT INTO credit_ledger (account_id, entry_id, delta, reason) \
                 VALUES ({account_id}, {entry_id}, -{amount}, '{reason}')"
            ),
        )
        .expect("INSERT INTO credit_ledger in escrow txn");
        if commit {
            exec_sql(&owner_runtime, "COMMIT").expect("COMMIT escrow txn");
        } else {
            exec_sql(&owner_runtime, "ROLLBACK").expect("ROLLBACK escrow txn");
        }
    })
    .await
    .expect("join escrow txn");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn step4_colocated_ai_credits_escrow_txn_commits_rolls_back_and_rejects_cross_range() {
    let dir = tempfile::tempdir().expect("tempdir");
    let specs = [
        ("n1", "region=us-east,zone=us-east-a,host=h1,disk=d1"),
        ("n2", "region=eu-west,zone=eu-west-a,host=h2,disk=d2"),
        ("n3", "region=ap-south,zone=ap-south-a,host=h3,disk=d3"),
    ];
    let (nodes, _peers, _domains) = boot_regional_cluster(
        dir.path(),
        "step4-credits-escrow-cluster",
        &specs,
        Some(SpreadLevel::Region),
        3,
        1,
        5_000,
    )
    .await;

    configure_escrow_colocation(&nodes);

    let rt0 = nodes[0].runtime.clone();
    tokio::task::spawn_blocking(move || {
        exec_sql(
            &rt0,
            "CREATE TABLE credit_accounts (account_id INT PRIMARY KEY, balance INT)",
        )
        .expect("create credit_accounts");
        exec_sql(
            &rt0,
            "CREATE TABLE unrelated_audit (audit_id INT PRIMARY KEY, detail TEXT)",
        )
        .expect("create unrelated_audit");
        exec_sql(
            &rt0,
            "CREATE TABLE credit_holds (account_id INT, hold_id INT, amount INT, status TEXT)",
        )
        .expect("create credit_holds");
        exec_sql(
            &rt0,
            "CREATE TABLE credit_ledger (account_id INT, entry_id INT, delta INT, reason TEXT)",
        )
        .expect("create credit_ledger");
    })
    .await
    .expect("join create escrow tables");

    sync_all_nodes(&nodes);
    let accounts_range = range_snapshot(&nodes[0].coordinator, "credit_accounts", 1);
    let escrow_owner_id = node_id_from_identity(accounts_range.owner());
    let audit_target_id = nodes
        .iter()
        .find(|n| n.node_id != escrow_owner_id)
        .expect("distinct owner for unrelated_audit")
        .node_id
        .clone();

    ensure_range_owner(&nodes, "credit_holds", 1, &escrow_owner_id).await;
    ensure_range_owner(&nodes, "credit_ledger", 1, &escrow_owner_id).await;
    ensure_range_owner(&nodes, "unrelated_audit", 1, &audit_target_id).await;

    // Confirm exact single-range co-location for all 3 credit tables and distinct owner for
    // `unrelated_audit`.
    for coll in ["credit_accounts", "credit_holds", "credit_ledger"] {
        let range = range_snapshot(&nodes[0].coordinator, coll, 1);
        assert_eq!(node_id_from_identity(range.owner()), escrow_owner_id);
        assert_eq!(range.bounds(), accounts_range.bounds());
    }
    let audit_range = range_snapshot(&nodes[0].coordinator, "unrelated_audit", 1);
    assert_ne!(
        node_id_from_identity(audit_range.owner()),
        escrow_owner_id,
        "unrelated_audit must live on a different range owner than credit_accounts"
    );

    let owner_idx = find_node_index(&nodes, &escrow_owner_id);
    let initial_balances = BTreeMap::from([(1i64, 10_000i64), (2i64, 5_000i64)]);
    let rt_seed = nodes[owner_idx].runtime.clone();
    tokio::task::spawn_blocking(move || {
        exec_sql_with_retry(
            &rt_seed,
            "INSERT INTO credit_accounts (account_id, balance) VALUES (1, 10000)",
        );
        exec_sql_with_retry(
            &rt_seed,
            "INSERT INTO credit_accounts (account_id, balance) VALUES (2, 5000)",
        );
    })
    .await
    .expect("join seed credit_accounts");

    // 1. Committed multi-table AI credits escrow transactions.
    execute_escrow_txn(
        nodes[owner_idx].runtime.clone(),
        1001,
        1,
        101,
        1001,
        1_250,
        "escrow-hold-101",
        true,
    )
    .await;
    execute_escrow_txn(
        nodes[owner_idx].runtime.clone(),
        1002,
        1,
        102,
        1002,
        750,
        "escrow-hold-102",
        true,
    )
    .await;
    execute_escrow_txn(
        nodes[owner_idx].runtime.clone(),
        1003,
        2,
        201,
        2001,
        2_000,
        "escrow-hold-201",
        true,
    )
    .await;
    assert_eq!(
        nodes[owner_idx]
            .coordinator
            .single_range_txns()
            .active_txn_count(),
        0,
        "committed single-range transactions must clean up active bindings"
    );

    let expected_snapshot = EscrowSnapshot {
        accounts: vec![(1, 8_000), (2, 3_000)],
        holds: vec![
            (1, 101, 1_250, "active".to_owned()),
            (1, 102, 750, "active".to_owned()),
            (2, 201, 2_000, "active".to_owned()),
        ],
        ledger: vec![
            (1, 1001, -1_250, "escrow-hold-101".to_owned()),
            (1, 1002, -750, "escrow-hold-102".to_owned()),
            (2, 2001, -2_000, "escrow-hold-201".to_owned()),
        ],
    };
    let after_commit = read_escrow_snapshot_http(nodes[owner_idx].runtime.clone()).await;
    assert_eq!(after_commit, expected_snapshot);
    assert_escrow_conservation(&after_commit, &initial_balances, "after commit");

    // 2. Rolled-back multi-table escrow transaction must leave all 3 tables untouched.
    execute_escrow_txn(
        nodes[owner_idx].runtime.clone(),
        1004,
        1,
        999,
        9999,
        999,
        "rolled-back-hold",
        false,
    )
    .await;
    assert_eq!(
        nodes[owner_idx]
            .coordinator
            .single_range_txns()
            .active_txn_count(),
        0,
        "rolled-back single-range transaction must clean up active binding"
    );
    let after_rollback = read_escrow_snapshot_http(nodes[owner_idx].runtime.clone()).await;
    assert_eq!(
        after_rollback, expected_snapshot,
        "ROLLBACK must leave credit_accounts, credit_holds, and credit_ledger untouched"
    );
    assert_escrow_conservation(&after_rollback, &initial_balances, "after rollback");

    // 3. Cross-range / non-co-located transaction (`credit_accounts` + `unrelated_audit`)
    // must fail closed with zero partial commits.
    let rt_cross = nodes[owner_idx].runtime.clone();
    tokio::task::spawn_blocking(move || {
        let _conn = ConnectionIdGuard::enter(1005);
        exec_sql(&rt_cross, "BEGIN").expect("BEGIN cross-range test txn");
        exec_sql(
            &rt_cross,
            "UPDATE credit_accounts SET balance = balance - 500 WHERE account_id = 1",
        )
        .expect("initial local credit_accounts write admitted");
        let cross_err = exec_sql(
            &rt_cross,
            "INSERT INTO unrelated_audit (audit_id, detail) VALUES (1, 'cross-range-forbidden')",
        )
        .expect_err("touching non-colocated unrelated_audit in same txn must fail closed");
        assert!(
            !cross_err.to_string().is_empty(),
            "cross-range rejection must return a diagnostic error"
        );
        let commit_err = exec_sql(&rt_cross, "COMMIT")
            .expect_err("COMMIT after rejected cross-range write must fail closed");
        assert!(!commit_err.to_string().is_empty());
        exec_sql(&rt_cross, "ROLLBACK").expect("ROLLBACK aborted cross-range txn");
    })
    .await
    .expect("join cross-range rejection test");

    assert_eq!(
        nodes[owner_idx]
            .coordinator
            .single_range_txns()
            .active_txn_count(),
        0,
        "aborted cross-range transaction must release binding on ROLLBACK"
    );
    let after_cross = read_escrow_snapshot_http(nodes[owner_idx].runtime.clone()).await;
    assert_eq!(
        after_cross, expected_snapshot,
        "rejected cross-range txn must not mutate credit_accounts"
    );
    assert_escrow_conservation(&after_cross, &initial_balances, "after cross-range reject");

    let audit_json = http_query_json_with_retry(
        nodes[0].runtime.clone(),
        "SELECT audit_id, detail FROM unrelated_audit ORDER BY audit_id",
    )
    .await;
    assert_eq!(
        audit_json["result"]["records"]
            .as_array()
            .expect("unrelated_audit records")
            .len(),
        0,
        "rejected cross-range write must leave unrelated_audit empty"
    );

    // Confirm 3-node replicated parity across all 3 escrow tables.
    wait_for_escrow_local_parity(&nodes, &expected_snapshot).await;

    for node in nodes {
        node.kill_and_release().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn step4_ai_credits_escrow_survives_owner_kill_and_persistent_restart() {
    let dir = tempfile::tempdir().expect("tempdir");
    let specs = [
        ("n1", "region=us-east,zone=us-east-a,host=h1,disk=d1"),
        ("n2", "region=eu-west,zone=eu-west-a,host=h2,disk=d2"),
        ("n3", "region=ap-south,zone=ap-south-a,host=h3,disk=d3"),
    ];
    let (mut nodes, peers, domains) = boot_regional_cluster(
        dir.path(),
        "step4-credits-kill-restart-cluster",
        &specs,
        Some(SpreadLevel::Region),
        3,
        1,
        700,
    )
    .await;

    configure_escrow_colocation(&nodes);

    let rt0 = nodes[0].runtime.clone();
    tokio::task::spawn_blocking(move || {
        exec_sql(
            &rt0,
            "CREATE TABLE credit_accounts (account_id INT PRIMARY KEY, balance INT)",
        )
        .expect("create credit_accounts");
        exec_sql(
            &rt0,
            "CREATE TABLE credit_holds (account_id INT, hold_id INT, amount INT, status TEXT)",
        )
        .expect("create credit_holds");
        exec_sql(
            &rt0,
            "CREATE TABLE credit_ledger (account_id INT, entry_id INT, delta INT, reason TEXT)",
        )
        .expect("create credit_ledger");
    })
    .await
    .expect("join create persistent escrow tables");

    sync_all_nodes(&nodes);
    let orig_owner_id =
        node_id_from_identity(range_snapshot(&nodes[0].coordinator, "credit_accounts", 1).owner());
    ensure_range_owner(&nodes, "credit_holds", 1, &orig_owner_id).await;
    ensure_range_owner(&nodes, "credit_ledger", 1, &orig_owner_id).await;

    let pre_kill_epoch = range_snapshot(&nodes[0].coordinator, "credit_accounts", 1)
        .epoch()
        .value();
    let owner_idx = find_node_index(&nodes, &orig_owner_id);
    let initial_balances = BTreeMap::from([(1i64, 10_000i64), (2i64, 5_000i64)]);

    let rt_seed = nodes[owner_idx].runtime.clone();
    tokio::task::spawn_blocking(move || {
        exec_sql_with_retry(
            &rt_seed,
            "INSERT INTO credit_accounts (account_id, balance) VALUES (1, 10000)",
        );
        exec_sql_with_retry(
            &rt_seed,
            "INSERT INTO credit_accounts (account_id, balance) VALUES (2, 5000)",
        );
    })
    .await
    .expect("join seed persistent credit_accounts");

    // Pre-kill multi-table escrow commits + one rolled-back transaction.
    execute_escrow_txn(
        nodes[owner_idx].runtime.clone(),
        2001,
        1,
        101,
        1001,
        1_200,
        "pre-kill-hold-101",
        true,
    )
    .await;
    execute_escrow_txn(
        nodes[owner_idx].runtime.clone(),
        2002,
        1,
        102,
        1002,
        800,
        "pre-kill-hold-102",
        true,
    )
    .await;
    execute_escrow_txn(
        nodes[owner_idx].runtime.clone(),
        2003,
        2,
        201,
        2001,
        1_500,
        "pre-kill-hold-201",
        true,
    )
    .await;
    execute_escrow_txn(
        nodes[owner_idx].runtime.clone(),
        2004,
        2,
        999,
        9999,
        999,
        "pre-kill-rollback",
        false,
    )
    .await;

    let pre_kill_expected = EscrowSnapshot {
        accounts: vec![(1, 8_000), (2, 3_500)],
        holds: vec![
            (1, 101, 1_200, "active".to_owned()),
            (1, 102, 800, "active".to_owned()),
            (2, 201, 1_500, "active".to_owned()),
        ],
        ledger: vec![
            (1, 1001, -1_200, "pre-kill-hold-101".to_owned()),
            (1, 1002, -800, "pre-kill-hold-102".to_owned()),
            (2, 2001, -1_500, "pre-kill-hold-201".to_owned()),
        ],
    };
    assert_escrow_conservation(&pre_kill_expected, &initial_balances, "pre-kill");
    wait_for_escrow_local_parity(&nodes, &pre_kill_expected).await;

    // Kill the range owner (`kill_and_release`).
    let victim = nodes.remove(owner_idx);
    let victim_id = victim.node_id.clone();
    let victim_port = victim.grpc_port;
    let victim_path = victim.db_path.clone();
    victim.kill_and_release().await;

    // Wait for surviving 2 nodes to elect a leader and fail over all 3 credit tables.
    wait_for_cluster_ready(&nodes, 1).await;
    let failover_deadline = Instant::now() + Duration::from_secs(12);
    while Instant::now() < failover_deadline {
        sync_all_nodes(&nodes);
        let leader = find_leader(&nodes);
        let seen = leader
            .supervisor
            .recently_seen_peers(Duration::from_millis(700));
        if !seen.contains(&victim_id) {
            let _ = leader
                .coordinator
                .failover_unreachable_member(&victim_id)
                .await;
            sync_all_nodes(&nodes);
        }
        let still_on_victim = ["credit_accounts", "credit_holds", "credit_ledger"]
            .iter()
            .any(|coll| {
                node_id_from_identity(range_snapshot(&leader.coordinator, coll, 1).owner())
                    == victim_id
            });
        if !still_on_victim {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    sync_all_nodes(&nodes);
    let leader = find_leader(&nodes);
    let post_failover_range = range_snapshot(&leader.coordinator, "credit_accounts", 1);
    let post_failover_owner_id = node_id_from_identity(post_failover_range.owner());
    assert_ne!(
        post_failover_owner_id, victim_id,
        "credit_accounts/1 must fail over away from killed owner `{victim_id}`"
    );
    assert!(
        post_failover_range.epoch().value() > pre_kill_epoch,
        "credit_accounts/1 epoch must advance across failover"
    );

    // Ensure co-located tables share the same surviving owner after failover.
    ensure_range_owner(&nodes, "credit_holds", 1, &post_failover_owner_id).await;
    ensure_range_owner(&nodes, "credit_ledger", 1, &post_failover_owner_id).await;

    let surv_owner_idx = find_node_index(&nodes, &post_failover_owner_id);
    let after_failover = read_escrow_snapshot_http(nodes[surv_owner_idx].runtime.clone()).await;
    assert_eq!(
        after_failover, pre_kill_expected,
        "all pre-kill escrow commits must survive owner kill and failover"
    );
    assert_escrow_conservation(&after_failover, &initial_balances, "after failover");

    // Commit post-failover multi-table escrow transactions while killed node is still offline.
    execute_escrow_txn(
        nodes[surv_owner_idx].runtime.clone(),
        3001,
        1,
        103,
        1003,
        2_500,
        "post-failover-hold-103",
        true,
    )
    .await;
    execute_escrow_txn(
        nodes[surv_owner_idx].runtime.clone(),
        3002,
        2,
        202,
        2002,
        500,
        "post-failover-hold-202",
        true,
    )
    .await;

    let final_expected = EscrowSnapshot {
        accounts: vec![(1, 5_500), (2, 3_000)],
        holds: vec![
            (1, 101, 1_200, "active".to_owned()),
            (1, 102, 800, "active".to_owned()),
            (1, 103, 2_500, "active".to_owned()),
            (2, 201, 1_500, "active".to_owned()),
            (2, 202, 500, "active".to_owned()),
        ],
        ledger: vec![
            (1, 1001, -1_200, "pre-kill-hold-101".to_owned()),
            (1, 1002, -800, "pre-kill-hold-102".to_owned()),
            (1, 1003, -2_500, "post-failover-hold-103".to_owned()),
            (2, 2001, -1_500, "pre-kill-hold-201".to_owned()),
            (2, 2002, -500, "post-failover-hold-202".to_owned()),
        ],
    };
    assert_escrow_conservation(&final_expected, &initial_balances, "post-failover");

    let during_outage = read_escrow_snapshot_http(nodes[surv_owner_idx].runtime.clone()).await;
    assert_eq!(during_outage, final_expected);

    // Restart the killed node on its exact persistent disk path and port.
    let listener = bind_tcp_with_retry(victim_port).await;
    let restarted = boot_single_node(NodeBootParams {
        cluster_id: "step4-credits-kill-restart-cluster".to_owned(),
        node_id: victim_id,
        grpc_port: victim_port,
        listener,
        db_path: victim_path,
        peers,
        domains,
        spread_key: Some(SpreadLevel::Region),
        replication_factor: 3,
        ranges_per_collection: 1,
        commit_policy: CommitPolicy::Quorum,
        failover_unreachable_ms: 700,
        lease_window_ms: 2_500,
        lease_safety_margin_ms: 2_200,
    })
    .await;
    nodes.push(restarted);
    configure_escrow_colocation(&nodes);

    wait_for_cluster_ready(&nodes, 2).await;
    wait_for_data_ready(&nodes).await;
    sync_all_nodes(&nodes);

    // Verify 100% escrow conservation and 3-node local + HTTP row parity across all 3 tables.
    wait_for_escrow_local_parity(&nodes, &final_expected).await;
    for node in &nodes {
        let http_snap = read_escrow_snapshot_http(node.runtime.clone()).await;
        assert_eq!(
            http_snap, final_expected,
            "HTTP escrow parity mismatch on `{}` after kill+restart",
            node.node_id
        );
        assert_escrow_conservation(
            &http_snap,
            &initial_balances,
            &format!("post-restart HTTP on {}", node.node_id),
        );
    }

    for node in nodes {
        node.kill_and_release().await;
    }
}
