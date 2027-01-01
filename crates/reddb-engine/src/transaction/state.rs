use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use parking_lot::RwLock;

use crate::transaction::snapshot::{
    Snapshot, SnapshotManager, SnapshotRetentionGuard, TxnContext, Xid,
};
use crate::transaction::IsolationLevel;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SavepointError {
    pub name: String,
}

impl std::fmt::Display for SavepointError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "savepoint {} does not exist", self.name)
    }
}

impl std::error::Error for SavepointError {}

pub struct RollbackToSavepoint {
    pub savepoint_xid: Xid,
    pub aborted_xids: Vec<Xid>,
}

pub struct TransactionState {
    snapshot_manager: Arc<SnapshotManager>,
    contexts: RwLock<HashMap<u64, TxnContext>>,
    contexts_count: AtomicUsize,
    local_tenants: RwLock<HashMap<u64, Option<String>>>,
    local_tenants_count: AtomicUsize,
}

impl TransactionState {
    pub fn new() -> Self {
        Self {
            snapshot_manager: Arc::new(SnapshotManager::new()),
            contexts: RwLock::new(HashMap::new()),
            contexts_count: AtomicUsize::new(0),
            local_tenants: RwLock::new(HashMap::new()),
            local_tenants_count: AtomicUsize::new(0),
        }
    }
    pub fn begin(&self, connection_id: u64, isolation: IsolationLevel) -> Xid {
        self.begin_with_access_mode(connection_id, isolation, false)
    }
    pub fn begin_with_access_mode(
        &self,
        connection_id: u64,
        isolation: IsolationLevel,
        read_only: bool,
    ) -> Xid {
        let (xid, snapshot) = if read_only {
            let (xid, snapshot) = self.snapshot_manager.begin_read_only_transaction();
            if isolation == IsolationLevel::Serializable {
                self.snapshot_manager.begin_serializable(xid);
            }
            (xid, snapshot)
        } else {
            let xid = self.snapshot_manager.begin_transaction();
            if isolation == IsolationLevel::Serializable {
                self.snapshot_manager.begin_serializable(xid);
            }
            let snapshot = self.snapshot_manager.snapshot(xid);
            (xid, snapshot)
        };
        let context = TxnContext {
            xid,
            started_unix_ms: crate::clock::current_unix_ms(),
            isolation,
            read_only,
            snapshot,
            savepoints: Vec::new(),
            released_sub_xids: Vec::new(),
        };
        let mut contexts = self.contexts.write();
        contexts.insert(connection_id, context);
        self.contexts_count.store(contexts.len(), Ordering::Release);
        xid
    }
    pub fn characteristics(&self, connection_id: u64) -> Option<(IsolationLevel, bool)> {
        if self.contexts_count.load(Ordering::Acquire) == 0 {
            return None;
        }
        self.contexts
            .read()
            .get(&connection_id)
            .map(|context| (context.isolation, context.read_only))
    }
    pub fn commit<E, Publication>(
        &self,
        connection_id: u64,
        prepare: impl FnOnce(&TxnContext) -> Result<Publication, E>,
    ) -> Result<Option<TxnContext>, E> {
        {
            let mut tenants = self.local_tenants.write();
            if tenants.remove(&connection_id).is_some() {
                self.local_tenants_count
                    .store(tenants.len(), Ordering::Release);
            }
        }
        let context = {
            let mut contexts = self.contexts.write();
            let removed = contexts.remove(&connection_id);
            if removed.is_some() {
                self.contexts_count.store(contexts.len(), Ordering::Release);
            }
            removed
        };
        let Some(context) = context else {
            return Ok(None);
        };
        let _publication = match prepare(&context) {
            Ok(publication) => publication,
            Err(error) => {
                self.rollback_context(&context);
                return Err(error);
            }
        };
        for (_, xid) in &context.savepoints {
            self.snapshot_manager.commit(*xid);
        }
        for xid in &context.released_sub_xids {
            self.snapshot_manager.commit(*xid);
        }
        self.snapshot_manager.commit(context.xid);
        Ok(Some(context))
    }
    pub fn rollback(&self, connection_id: u64) -> Option<TxnContext> {
        {
            let mut tenants = self.local_tenants.write();
            if tenants.remove(&connection_id).is_some() {
                self.local_tenants_count
                    .store(tenants.len(), Ordering::Release);
            }
        }
        let context = {
            let mut contexts = self.contexts.write();
            let removed = contexts.remove(&connection_id);
            if removed.is_some() {
                self.contexts_count.store(contexts.len(), Ordering::Release);
            }
            removed
        }?;
        self.rollback_context(&context);
        Some(context)
    }
    fn rollback_context(&self, context: &TxnContext) {
        for (_, xid) in &context.savepoints {
            self.snapshot_manager.rollback(*xid);
        }
        for xid in &context.released_sub_xids {
            self.snapshot_manager.rollback(*xid);
        }
        self.snapshot_manager.rollback(context.xid);
    }
    pub fn has_savepoint(&self, connection_id: u64, name: &str) -> bool {
        self.contexts
            .read()
            .get(&connection_id)
            .is_some_and(|context| {
                context
                    .savepoints
                    .iter()
                    .any(|(existing, _)| existing == name)
            })
    }
    pub fn savepoint(&self, connection_id: u64, name: &str) -> Option<Xid> {
        let mut contexts = self.contexts.write();
        let context = contexts.get_mut(&connection_id)?;
        let xid = if context.read_only {
            self.snapshot_manager.begin_read_only_transaction().0
        } else {
            self.snapshot_manager.begin_transaction()
        };
        context.savepoints.push((name.to_string(), xid));
        Some(xid)
    }
    pub fn release_savepoint(
        &self,
        connection_id: u64,
        name: &str,
    ) -> Result<Option<usize>, SavepointError> {
        let mut contexts = self.contexts.write();
        let Some(context) = contexts.get_mut(&connection_id) else {
            return Ok(None);
        };
        let position = context
            .savepoints
            .iter()
            .rposition(|(savepoint_name, _)| savepoint_name == name)
            .ok_or_else(|| SavepointError {
                name: name.to_string(),
            })?;
        let released = context.savepoints.len() - position;
        context.released_sub_xids.extend(
            context
                .savepoints
                .split_off(position)
                .into_iter()
                .map(|(_, xid)| xid),
        );
        Ok(Some(released))
    }
    pub fn rollback_to_savepoint(
        &self,
        connection_id: u64,
        name: &str,
    ) -> Result<Option<RollbackToSavepoint>, SavepointError> {
        self.rollback_to_savepoint_with(connection_id, name, |_| Ok::<_, SavepointError>(()))
            .map(|rollback| rollback.map(|(rollback, ())| rollback))
    }
    pub fn restart_savepoint_with<T, E: From<SavepointError>>(
        &self,
        connection_id: u64,
        name: &str,
        prepare: impl FnOnce(&RollbackToSavepoint) -> Result<T, E>,
    ) -> Result<Option<(RollbackToSavepoint, T)>, E> {
        let undone = self.rollback_to_savepoint_with(connection_id, name, prepare)?;
        if undone.is_some() {
            self.savepoint(connection_id, name);
        }
        Ok(undone)
    }
    pub fn rollback_to_savepoint_with<T, E: From<SavepointError>>(
        &self,
        connection_id: u64,
        name: &str,
        prepare: impl FnOnce(&RollbackToSavepoint) -> Result<T, E>,
    ) -> Result<Option<(RollbackToSavepoint, T)>, E> {
        let mut contexts = self.contexts.write();
        let Some(context) = contexts.get_mut(&connection_id) else {
            return Ok(None);
        };
        let position = context
            .savepoints
            .iter()
            .rposition(|(savepoint_name, _)| savepoint_name == name)
            .ok_or_else(|| SavepointError {
                name: name.to_string(),
            })?;
        let savepoint_xid = context.savepoints[position].1;
        let mut aborted_xids = context
            .savepoints
            .split_off(position)
            .into_iter()
            .map(|(_, xid)| xid)
            .collect::<Vec<_>>();
        context.released_sub_xids.retain(|&xid| {
            if xid < savepoint_xid {
                return true;
            }
            aborted_xids.push(xid);
            false
        });
        drop(contexts);
        let rollback = RollbackToSavepoint {
            savepoint_xid,
            aborted_xids,
        };
        let prepared = prepare(&rollback);
        for xid in &rollback.aborted_xids {
            self.snapshot_manager.rollback(*xid);
        }
        prepared.map(|prepared| Some((rollback, prepared)))
    }
    pub fn context(&self, connection_id: u64) -> Option<TxnContext> {
        if self.contexts_count.load(Ordering::Acquire) == 0 {
            return None;
        }
        self.contexts.read().get(&connection_id).cloned()
    }
    #[inline]
    pub fn with_context<R>(
        &self,
        connection_id: u64,
        visit: impl FnOnce(&TxnContext) -> R,
    ) -> Option<R> {
        if self.contexts_count.load(Ordering::Acquire) == 0 {
            return None;
        }
        let contexts = self.contexts.read();
        contexts.get(&connection_id).map(visit)
    }
    #[inline]
    pub fn has_active_transactions(&self) -> bool {
        self.contexts_count.load(Ordering::Acquire) != 0
    }
    pub fn is_open(&self, xid: Xid) -> bool {
        if self.contexts_count.load(Ordering::Acquire) == 0 {
            return false;
        }
        self.contexts.read().values().any(|context| {
            context.xid == xid
                || context.savepoints.iter().any(|(_, sub)| *sub == xid)
                || context.released_sub_xids.contains(&xid)
        })
    }
    pub fn in_transaction(&self, connection_id: u64) -> bool {
        if self.contexts_count.load(Ordering::Acquire) == 0 {
            return false;
        }
        self.contexts.read().contains_key(&connection_id)
    }
    pub fn current_snapshot(&self, connection_id: u64) -> Snapshot {
        if let Some(context) = self.context(connection_id) {
            if context.isolation == IsolationLevel::ReadCommitted {
                return self.snapshot_manager.fresh_read_snapshot();
            }
            return context.snapshot;
        }
        self.snapshot_manager.fresh_read_snapshot()
    }
    pub fn retained_current_snapshot(
        &self,
        connection_id: u64,
    ) -> (Snapshot, SnapshotRetentionGuard) {
        if let Some(context) = self.context(connection_id) {
            if context.isolation != IsolationLevel::ReadCommitted {
                return self.snapshot_manager.retain_snapshot(context.snapshot);
            }
        }
        self.snapshot_manager.fresh_retained_snapshot()
    }
    pub fn writer_xid(&self, connection_id: u64) -> Option<Xid> {
        if self.contexts_count.load(Ordering::Acquire) == 0 {
            return None;
        }
        self.contexts
            .read()
            .get(&connection_id)
            .map(TxnContext::writer_xid)
    }
    pub fn own_xids(&self, connection_id: u64) -> HashSet<Xid> {
        let mut xids = HashSet::new();
        if let Some(context) = self.context(connection_id) {
            xids.insert(context.xid);
            xids.extend(context.savepoints.into_iter().map(|(_, xid)| xid));
            xids.extend(context.released_sub_xids);
        }
        xids
    }
    pub fn set_local_tenant(&self, connection_id: u64, tenant: Option<String>) {
        let mut tenants = self.local_tenants.write();
        tenants.insert(connection_id, tenant);
        self.local_tenants_count
            .store(tenants.len(), Ordering::Release);
    }
    pub fn local_tenant(&self, connection_id: u64) -> Option<Option<String>> {
        if self.local_tenants_count.load(Ordering::Acquire) == 0 {
            return None;
        }
        self.local_tenants.read().get(&connection_id).cloned()
    }
    pub fn snapshot_manager(&self) -> Arc<SnapshotManager> {
        Arc::clone(&self.snapshot_manager)
    }
    #[inline]
    pub fn snapshot_manager_ref(&self) -> &Arc<SnapshotManager> {
        &self.snapshot_manager
    }
}

#[cfg(test)]
mod tests {
    use super::SavepointError;
    use super::TransactionState;
    use crate::transaction::IsolationLevel;
    #[test]
    fn begin_commit_and_rollback_update_snapshot_state() {
        let state = TransactionState::new();
        let committed_xid = state.begin(11, IsolationLevel::SnapshotIsolation);
        assert!(state.in_transaction(11));
        assert_eq!(state.writer_xid(11), Some(committed_xid));
        assert!(state.snapshot_manager().is_active(committed_xid));
        let committed = state.commit(11, |_| Ok::<_, ()>(())).expect("").expect("");
        assert_eq!(committed.xid, committed_xid);
        assert!(!state.in_transaction(11));
        assert!(!state.snapshot_manager().is_active(committed_xid));
        assert!(!state.snapshot_manager().is_aborted(committed_xid));
        let aborted_xid = state.begin(11, IsolationLevel::ReadCommitted);
        let aborted = state.rollback(11).expect("");
        assert_eq!(aborted.xid, aborted_xid);
        assert!(!state.in_transaction(11));
        assert!(state.snapshot_manager().is_aborted(aborted_xid));
    }
    #[test]
    fn savepoint_undo_retains_active_xids_until_preparation_finishes_even_on_error() {
        for fail in [false, true] {
            let state = TransactionState::new();
            state.begin(21, IsolationLevel::SnapshotIsolation);
            let xid = state.savepoint(21, "undo").expect("");
            let result = state.rollback_to_savepoint_with(21, "undo", |rollback| {
                assert_eq!(rollback.aborted_xids, vec![xid]);
                assert!(state.snapshot_manager().is_active(xid));
                assert!(!state.snapshot_manager().is_aborted(xid));
                if fail {
                    Err(SavepointError {
                        name: "undo failed".into(),
                    })
                } else {
                    Ok(())
                }
            });
            assert_eq!(result.is_err(), fail);
            assert!(!state.snapshot_manager().is_active(xid));
            assert!(state.snapshot_manager().is_aborted(xid));
            assert!(state.in_transaction(21));
        }
    }
    #[test]
    fn savepoint_release_and_rollback_follow_nested_sequence() {
        let state = TransactionState::new();
        let parent_xid = state.begin(21, IsolationLevel::SnapshotIsolation);
        let prior = state.savepoint(21, "prior").unwrap();
        state.release_savepoint(21, "prior").unwrap();
        let outer_xid = state.savepoint(21, "outer").expect("");
        let released_xid = state.savepoint(21, "released").expect("");
        assert_eq!(state.release_savepoint(21, "released").expect(""), Some(1));
        assert_eq!(state.writer_xid(21), Some(outer_xid));
        let nested_xid = state.savepoint(21, "nested").expect("");
        let rolled_back = state
            .rollback_to_savepoint(21, "outer")
            .expect("")
            .expect("");
        assert_eq!(rolled_back.savepoint_xid, outer_xid);
        assert_eq!(
            rolled_back.aborted_xids,
            vec![outer_xid, nested_xid, released_xid]
        );
        assert_eq!(state.writer_xid(21), Some(parent_xid));
        assert!(state.snapshot_manager().is_aborted(outer_xid));
        assert!(state.snapshot_manager().is_aborted(nested_xid));
        state.commit(21, |_| Ok::<_, ()>(())).expect("").expect("");
        assert!(!state.snapshot_manager().is_active(parent_xid));
        assert!(!state.snapshot_manager().is_active(released_xid));
        assert!(state.snapshot_manager().is_aborted(released_xid));
        assert!(!state.snapshot_manager().is_aborted(prior));
        assert!(!state.snapshot_manager().is_active(prior));
    }
    #[test]
    fn connections_keep_transaction_and_local_tenant_state_isolated() {
        let state = TransactionState::new();
        let first_xid = state.begin(31, IsolationLevel::SnapshotIsolation);
        let second_xid = state.begin(32, IsolationLevel::ReadCommitted);
        let first_savepoint = state.savepoint(31, "first_only").expect("");
        assert_eq!(state.writer_xid(31), Some(first_savepoint));
        assert_eq!(state.writer_xid(32), Some(second_xid));
        assert_eq!(state.context(31).expect("").xid, first_xid);
        assert_eq!(state.context(32).expect("").xid, second_xid);
        state.set_local_tenant(31, Some("tenant-a".to_string()));
        state.set_local_tenant(32, Some("tenant-b".to_string()));
        assert_eq!(
            state.local_tenant(31).flatten().as_deref(),
            Some("tenant-a")
        );
        assert_eq!(
            state.local_tenant(32).flatten().as_deref(),
            Some("tenant-b")
        );
        state.rollback(31).expect("");
        assert!(!state.in_transaction(31));
        assert!(state.in_transaction(32));
        assert_eq!(state.local_tenant(31), None);
        assert_eq!(
            state.local_tenant(32).flatten().as_deref(),
            Some("tenant-b")
        );
        state.commit(32, |_| Ok::<_, ()>(())).expect("").expect("");
        assert_eq!(state.local_tenant(32), None);
    }
    #[test]
    fn read_only_transaction_and_savepoints_leave_active_writers_idle() {
        let state = TransactionState::new();
        let mgr = state.snapshot_manager();
        let ro = state.begin_with_access_mode(41, IsolationLevel::SnapshotIsolation, true);
        assert!(state.in_transaction(41));
        assert!(!mgr.is_active(ro));
        assert!(mgr.is_idle_for_point_read());
        assert!(mgr.oldest_required_xid().is_some());

        let sp = state
            .savepoint(41, "sp_ro")
            .expect("invariant: savepoint in active tx must succeed");
        assert!(!mgr.is_active(sp));
        assert!(mgr.is_idle_for_point_read());
        state
            .rollback_to_savepoint(41, "sp_ro")
            .expect("invariant: rollback to existing savepoint must succeed");
        assert!(!mgr.is_aborted(sp));
        assert!(mgr.is_idle_for_point_read());

        state
            .rollback(41)
            .expect("invariant: rollback must return context");
        assert!(!mgr.is_aborted(ro));
        assert_eq!(mgr.oldest_required_xid(), None);
        assert!(mgr.is_idle_for_point_read());
    }
}
