#![deny(
    clippy::unwrap_used,
    clippy::too_many_lines,
    clippy::cast_possible_truncation
)]

//! Narrow storage-plane boundary (`RangeStoragePort`) between the cluster coordinator
//! and the local RedDB storage runtime.

use std::fmt;

use reddb_types::Value;

use crate::api::RedDBResult;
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

#[cfg(test)]
mod tests {
    use std::sync::Arc;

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
}
