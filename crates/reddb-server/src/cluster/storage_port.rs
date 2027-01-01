#![deny(
    clippy::unwrap_used,
    clippy::too_many_lines,
    clippy::cast_possible_truncation
)]

//! Narrow storage-plane boundary (`RangeStoragePort`) between the cluster coordinator
//! and the local RedDB storage runtime.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::sync::Arc;

use parking_lot::RwLock;
use reddb_types::Value;

use crate::api::{RedDBError, RedDBResult};
use crate::runtime::{OpenXid, RedDBRuntime, RuntimeQueryResult};
use crate::storage::unified::store::RangeCursor;

/// Storage-plane persisted range replication cursor position.
///
/// Decouples cluster coordination logic from internal storage-engine cursor
/// encoding while preserving exact `(epoch, term, lsn, tail)` state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RangeCursorPosition {
    pub epoch: u64,
    pub term: u64,
    pub lsn: u64,
    pub tail: Option<[u8; 32]>,
}

impl RangeCursorPosition {
    pub(crate) fn from_store_cursor(cursor: RangeCursor) -> Self {
        Self {
            epoch: cursor.epoch,
            term: cursor.term,
            lsn: cursor.lsn,
            tail: cursor.tail,
        }
    }
}

/// Object-safe storage-plane boundary for operations the cluster coordinator
/// delegates to the local storage engine.
pub trait RangeStoragePort: Send + Sync {
    /// Returns `true` if `collection` exists in the local storage engine.
    fn collection_exists(&self, collection: &str) -> bool;

    /// Reads the persisted `(epoch, term, lsn, tail)` cursor for `(collection, range_id)`.
    fn range_cursor(
        &self,
        collection: &str,
        range_id: u64,
    ) -> RedDBResult<Option<RangeCursorPosition>>;

    /// Pins the cluster node prefix used to keep generated entity IDs globally unique.
    fn set_cluster_entity_id_prefix(&self, node_tag: u16);

    /// Returns the active writer transaction ID on the current connection, if any.
    fn current_xid(&self) -> Option<u64>;

    /// Returns the locally persisted applied LSN for `(collection, range_id)`, or `0` if absent.
    fn local_applied_lsn(&self, collection: &str, range_id: u64) -> RedDBResult<u64>;

    /// Executes a SQL statement directly against the local runtime without re-entering
    /// cluster query routing.
    fn execute_local_sql(&self, sql: &str, params: &[Value]) -> RedDBResult<RuntimeQueryResult>;
}

/// Production [`RangeStoragePort`] adapter wrapping a live [`RedDBRuntime`].
#[derive(Clone)]
pub struct RuntimeStoragePort {
    runtime: RedDBRuntime,
}

impl fmt::Debug for RuntimeStoragePort {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RuntimeStoragePort").finish_non_exhaustive()
    }
}

impl RuntimeStoragePort {
    pub fn new(runtime: RedDBRuntime) -> Self {
        Self { runtime }
    }

    pub fn runtime(&self) -> &RedDBRuntime {
        &self.runtime
    }
}

impl RangeStoragePort for RuntimeStoragePort {
    fn collection_exists(&self, collection: &str) -> bool {
        self.runtime
            .db()
            .store()
            .get_collection(collection)
            .is_some()
    }

    fn range_cursor(
        &self,
        collection: &str,
        range_id: u64,
    ) -> RedDBResult<Option<RangeCursorPosition>> {
        let cursor = self
            .runtime
            .db()
            .store()
            .range_cursor(collection, range_id)?;
        Ok(cursor.map(RangeCursorPosition::from_store_cursor))
    }

    fn set_cluster_entity_id_prefix(&self, node_tag: u16) {
        self.runtime
            .db()
            .store()
            .set_cluster_entity_id_prefix(node_tag);
    }

    fn current_xid(&self) -> Option<u64> {
        self.runtime.current_xid().map(OpenXid::for_bookkeeping)
    }

    fn local_applied_lsn(&self, collection: &str, range_id: u64) -> RedDBResult<u64> {
        let lsn = self
            .range_cursor(collection, range_id)?
            .map_or(0, |cursor| cursor.lsn);
        Ok(lsn)
    }

    fn execute_local_sql(&self, sql: &str, params: &[Value]) -> RedDBResult<RuntimeQueryResult> {
        #[cfg(all(feature = "server", not(target_family = "wasm")))]
        let _guard = crate::cluster::live_coordinator::enter_cluster_local_exec();
        self.runtime.execute_query_with_params(sql, params)
    }
}

/// Callback signature used by [`SimRangeStoragePort`] to handle local SQL deterministically.
pub type SimSqlHandler =
    Arc<dyn Fn(&str, &[Value]) -> RedDBResult<RuntimeQueryResult> + Send + Sync>;

#[derive(Default)]
struct SimRangeStorageState {
    collections: BTreeSet<String>,
    cursors: BTreeMap<(String, u64), RangeCursorPosition>,
    entity_id_prefix: Option<u16>,
    active_xid: Option<u64>,
    applied_lsns: BTreeMap<(String, u64), u64>,
    canned_results: BTreeMap<String, RuntimeQueryResult>,
    canned_errors: BTreeMap<String, String>,
    sql_handler: Option<SimSqlHandler>,
    executed_sqls: Vec<(String, Vec<Value>)>,
}

/// Deterministic, thread-safe in-memory [`RangeStoragePort`] for simulation and unit tests.
#[derive(Clone, Default)]
pub struct SimRangeStoragePort {
    state: Arc<RwLock<SimRangeStorageState>>,
}

impl fmt::Debug for SimRangeStoragePort {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let guard = self.state.read();
        f.debug_struct("SimRangeStoragePort")
            .field("collections", &guard.collections)
            .field("cursors_len", &guard.cursors.len())
            .field("entity_id_prefix", &guard.entity_id_prefix)
            .field("active_xid", &guard.active_xid)
            .field("applied_lsns_len", &guard.applied_lsns.len())
            .field("executed_sqls_len", &guard.executed_sqls.len())
            .field("has_sql_handler", &guard.sql_handler.is_some())
            .finish()
    }
}

impl SimRangeStoragePort {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_collections(self, collections: impl IntoIterator<Item = String>) -> Self {
        self.state.write().collections.extend(collections);
        self
    }

    pub fn with_sql_handler<F>(self, handler: F) -> Self
    where
        F: Fn(&str, &[Value]) -> RedDBResult<RuntimeQueryResult> + Send + Sync + 'static,
    {
        self.state.write().sql_handler = Some(Arc::new(handler));
        self
    }

    pub fn add_collection(&self, collection: impl Into<String>) {
        self.state.write().collections.insert(collection.into());
    }

    pub fn remove_collection(&self, collection: &str) -> bool {
        self.state.write().collections.remove(collection)
    }

    pub fn collections(&self) -> Vec<String> {
        self.state.read().collections.iter().cloned().collect()
    }

    pub fn set_range_cursor(
        &self,
        collection: impl Into<String>,
        range_id: u64,
        cursor: Option<RangeCursorPosition>,
    ) {
        let key = (collection.into(), range_id);
        let mut guard = self.state.write();
        match cursor {
            Some(pos) => {
                guard.cursors.insert(key, pos);
            }
            None => {
                guard.cursors.remove(&key);
            }
        }
    }

    pub fn entity_id_prefix(&self) -> Option<u16> {
        self.state.read().entity_id_prefix
    }

    pub fn set_current_xid(&self, xid: Option<u64>) {
        self.state.write().active_xid = xid;
    }

    pub fn set_applied_lsn(&self, collection: impl Into<String>, range_id: u64, lsn: u64) {
        self.state
            .write()
            .applied_lsns
            .insert((collection.into(), range_id), lsn);
    }

    pub fn set_canned_sql_result(&self, sql: impl Into<String>, result: RuntimeQueryResult) {
        let sql = sql.into();
        let mut guard = self.state.write();
        guard.canned_errors.remove(&sql);
        guard.canned_results.insert(sql, result);
    }

    pub fn set_canned_sql_error(&self, sql: impl Into<String>, message: impl Into<String>) {
        let sql = sql.into();
        let mut guard = self.state.write();
        guard.canned_results.remove(&sql);
        guard.canned_errors.insert(sql, message.into());
    }

    pub fn set_sql_handler<F>(&self, handler: F)
    where
        F: Fn(&str, &[Value]) -> RedDBResult<RuntimeQueryResult> + Send + Sync + 'static,
    {
        self.state.write().sql_handler = Some(Arc::new(handler));
    }

    pub fn clear_sql_handler(&self) {
        self.state.write().sql_handler = None;
    }

    pub fn executed_sqls(&self) -> Vec<(String, Vec<Value>)> {
        self.state.read().executed_sqls.clone()
    }

    pub fn clear_executed_sqls(&self) {
        self.state.write().executed_sqls.clear();
    }
}

impl RangeStoragePort for SimRangeStoragePort {
    fn collection_exists(&self, collection: &str) -> bool {
        self.state.read().collections.contains(collection)
    }

    fn range_cursor(
        &self,
        collection: &str,
        range_id: u64,
    ) -> RedDBResult<Option<RangeCursorPosition>> {
        Ok(self
            .state
            .read()
            .cursors
            .get(&(collection.to_owned(), range_id))
            .copied())
    }

    fn set_cluster_entity_id_prefix(&self, node_tag: u16) {
        self.state.write().entity_id_prefix = Some(node_tag);
    }

    fn current_xid(&self) -> Option<u64> {
        self.state.read().active_xid
    }

    fn local_applied_lsn(&self, collection: &str, range_id: u64) -> RedDBResult<u64> {
        let guard = self.state.read();
        let key = (collection.to_owned(), range_id);
        if let Some(&lsn) = guard.applied_lsns.get(&key) {
            return Ok(lsn);
        }
        Ok(guard.cursors.get(&key).map_or(0, |cursor| cursor.lsn))
    }

    fn execute_local_sql(&self, sql: &str, params: &[Value]) -> RedDBResult<RuntimeQueryResult> {
        let (handler, canned_error, canned_result) = {
            let mut guard = self.state.write();
            guard.executed_sqls.push((sql.to_owned(), params.to_vec()));
            (
                guard.sql_handler.clone(),
                guard.canned_errors.get(sql).cloned(),
                guard.canned_results.get(sql).cloned(),
            )
        };
        if let Some(callback) = handler {
            return callback(sql, params);
        }
        if let Some(err_msg) = canned_error {
            return Err(RedDBError::Engine(err_msg));
        }
        if let Some(result) = canned_result {
            return Ok(result);
        }
        Ok(RuntimeQueryResult::dml_result(
            sql.to_owned(),
            0,
            "sim",
            "sim-storage-port",
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn runtime_storage_port_collection_exists_execute_local_sql_and_current_xid() {
        let rt = RedDBRuntime::in_memory().expect("invariant: in-memory runtime");
        let port: Arc<dyn RangeStoragePort> = Arc::new(RuntimeStoragePort::new(rt.clone()));

        assert!(!port.collection_exists("storage_port_items"));
        assert_eq!(port.current_xid(), None);
        assert_eq!(
            port.range_cursor("storage_port_items", 1)
                .expect("read absent cursor"),
            None
        );
        assert_eq!(
            port.local_applied_lsn("storage_port_items", 1)
                .expect("read absent lsn"),
            0
        );

        port.set_cluster_entity_id_prefix(11);
        port.execute_local_sql(
            "CREATE TABLE storage_port_items (id INT PRIMARY KEY, label TEXT)",
            &[],
        )
        .expect("create table through RangeStoragePort");
        assert!(port.collection_exists("storage_port_items"));

        port.execute_local_sql(
            "INSERT INTO storage_port_items (id, label) VALUES (1, 'alpha')",
            &[],
        )
        .expect("insert row through RangeStoragePort");
        let queried = port
            .execute_local_sql(
                "SELECT label FROM storage_port_items WHERE id = $1",
                &[Value::Integer(1)],
            )
            .expect("select row through RangeStoragePort");
        assert_eq!(queried.result.records.len(), 1);

        port.execute_local_sql("BEGIN", &[])
            .expect("begin transaction through RangeStoragePort");
        let active_xid = port
            .current_xid()
            .expect("current_xid must be populated inside an open transaction");
        assert!(active_xid > 0);
        port.execute_local_sql("COMMIT", &[])
            .expect("commit transaction through RangeStoragePort");
        assert_eq!(port.current_xid(), None);

        let staged = RangeCursor {
            epoch: 3,
            term: 5,
            lsn: 42,
            tail: Some([0xabu8; 32]),
        };
        rt.db()
            .store()
            .stage_range_cursor("storage_port_items", 1, Some(staged))
            .expect("stage range cursor");
        assert_eq!(
            port.range_cursor("storage_port_items", 1)
                .expect("read staged cursor"),
            Some(RangeCursorPosition {
                epoch: 3,
                term: 5,
                lsn: 42,
                tail: Some([0xabu8; 32]),
            })
        );
        assert_eq!(
            port.local_applied_lsn("storage_port_items", 1)
                .expect("read staged lsn"),
            42
        );
    }

    #[cfg(all(feature = "server", not(target_family = "wasm")))]
    #[test]
    fn live_coordinator_exposes_storage_port_after_attach_runtime() {
        use crate::cluster::live_coordinator::{ClusterConfig, LiveClusterCoordinator};
        use crate::replication::supervisor::{
            SupervisorConfig, SupervisorMode, SupervisorNode, SupervisorPeer,
        };
        use crate::replication::{CommitPolicy, FailoverProfile};

        let tokio_rt = tokio::runtime::Runtime::new().expect("invariant: test tokio runtime");
        let rt = RedDBRuntime::in_memory().expect("invariant: in-memory runtime");
        let endpoint = "http://127.0.0.1:0/port-node";
        let mut sup_cfg = SupervisorConfig::from_failover_profile(
            "port-node",
            endpoint,
            vec![SupervisorPeer::data("port-node", endpoint)],
            FailoverProfile::AGGRESSIVE,
        );
        sup_cfg.mode = SupervisorMode::ShardedCluster;
        sup_cfg.self_fence_on_quorum_loss = false;
        let sup = SupervisorNode::new_data(rt.clone(), sup_cfg);
        let cfg = ClusterConfig::new("port-cluster", "port-node", endpoint, "", "", Vec::new())
            .with_replication_factor(1)
            .with_default_commit_policy(CommitPolicy::Local);
        let coord = LiveClusterCoordinator::new(cfg, sup);

        assert!(coord.storage_port().is_none());
        coord
            .attach_runtime(rt, tokio_rt.handle().clone())
            .expect("attach runtime");

        let port = coord
            .storage_port()
            .expect("storage_port available after attach_runtime");
        assert!(!port.collection_exists("local_port_check"));
        port.execute_local_sql("CREATE TABLE local_port_check (id INT PRIMARY KEY)", &[])
            .expect("execute_local_sql bypasses cluster routing cleanly");
        assert!(port.collection_exists("local_port_check"));
        assert!(port
            .runtime()
            .db()
            .store()
            .get_collection("local_port_check")
            .is_some());
    }

    #[test]
    fn sim_range_storage_port_supports_collections_cursors_lsns_and_sql_hooks() {
        let sim = SimRangeStoragePort::new().with_collections(["orders".to_owned()]);
        let port: Arc<dyn RangeStoragePort> = Arc::new(sim.clone());

        assert!(port.collection_exists("orders"));
        assert!(!port.collection_exists("events"));
        sim.add_collection("events");
        assert!(port.collection_exists("events"));
        assert!(sim.remove_collection("events"));
        assert!(!port.collection_exists("events"));

        assert_eq!(sim.entity_id_prefix(), None);
        port.set_cluster_entity_id_prefix(42);
        assert_eq!(sim.entity_id_prefix(), Some(42));

        assert_eq!(port.current_xid(), None);
        sim.set_current_xid(Some(99));
        assert_eq!(port.current_xid(), Some(99));
        sim.set_current_xid(None);
        assert_eq!(port.current_xid(), None);

        let pos = RangeCursorPosition {
            epoch: 2,
            term: 4,
            lsn: 120,
            tail: Some([0x55u8; 32]),
        };
        sim.set_range_cursor("orders", 7, Some(pos));
        assert_eq!(
            port.range_cursor("orders", 7).expect("read cursor"),
            Some(pos)
        );
        assert_eq!(
            port.local_applied_lsn("orders", 7).expect("fallback lsn"),
            120
        );

        sim.set_applied_lsn("orders", 7, 135);
        assert_eq!(
            port.local_applied_lsn("orders", 7).expect("explicit lsn"),
            135
        );

        let canned = RuntimeQueryResult::ok_records(
            "SELECT id FROM orders WHERE id = $1".to_owned(),
            vec!["id".to_owned()],
            vec![vec![("id".to_owned(), Value::Integer(7))]],
            "select",
        );
        sim.set_canned_sql_result("SELECT id FROM orders WHERE id = $1", canned);
        let res = port
            .execute_local_sql("SELECT id FROM orders WHERE id = $1", &[Value::Integer(7)])
            .expect("canned SQL succeeds");
        assert_eq!(res.result.records.len(), 1);

        sim.set_canned_sql_error("SELECT fail", "injected storage error");
        assert!(port.execute_local_sql("SELECT fail", &[]).is_err());

        let default_res = port
            .execute_local_sql("INSERT INTO orders VALUES (1)", &[])
            .expect("default fallback succeeds");
        assert_eq!(default_res.engine, "sim-storage-port");

        sim.set_sql_handler(|sql: &str, params: &[Value]| {
            let count = u64::try_from(params.len()).expect("param count fits u64");
            Ok(RuntimeQueryResult::dml_result(
                sql.to_owned(),
                count,
                "custom",
                "sim-callback",
            ))
        });
        let cb_res = port
            .execute_local_sql("UPDATE orders SET x = $1", &[Value::Integer(10)])
            .expect("callback SQL succeeds");
        assert_eq!(cb_res.affected_rows, 1);
        assert_eq!(cb_res.engine, "sim-callback");
        sim.clear_sql_handler();

        let log = sim.executed_sqls();
        assert_eq!(log.len(), 4);
        assert_eq!(log[0].0, "SELECT id FROM orders WHERE id = $1");
        assert_eq!(log[0].1, vec![Value::Integer(7)]);
        assert_eq!(log[3].0, "UPDATE orders SET x = $1");
        sim.clear_executed_sqls();
        assert!(sim.executed_sqls().is_empty());
    }
}
