//! Per-connection transaction state and lifecycle transitions.
//!
//! This module owns the connection-to-transaction and transaction-local
//! tenant maps. Runtime dispatch supplies commit-time validation and pending
//! write finalization, while transaction and savepoint state changes stay
//! behind this interface.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use parking_lot::RwLock;

use crate::transaction::snapshot::{
    Snapshot, SnapshotManager, SnapshotRetentionGuard, TxnContext, Xid,
};
use crate::transaction::IsolationLevel;

/// A requested savepoint is absent from the active transaction.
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

/// Why the open transaction keeps its isolation level and access mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CharacteristicsError {
    NoTransaction,
    /// A statement has run.
    Used,
    /// `ROLLBACK TO SAVEPOINT` could not take the change back.
    InSavepoint,
}

pub struct RollbackToSavepoint {
    pub savepoint_xid: Xid,
    pub aborted_xids: Vec<Xid>,
}

/// The isolation level a connection chose for the transactions it begins without
/// naming one. `None` is the level of the server.
#[derive(Debug, Clone, Default)]
struct ChosenIsolation {
    /// What the connection began with. `RESET` returns to it.
    initial: Option<IsolationLevel>,
    chosen: Option<IsolationLevel>,
    /// `chosen` before the open transaction changed it, for a rollback.
    before: Option<Option<IsolationLevel>>,
    /// Until the open transaction ends.
    local: Option<Option<IsolationLevel>>,
    /// What a `ROLLBACK TO SAVEPOINT` returns to.
    savepoints: Vec<KeptIsolation>,
}

#[derive(Debug, Clone, Copy)]
struct KeptIsolation {
    /// The number of open savepoints when the level first changed under them.
    open: usize,
    chosen: Option<IsolationLevel>,
    local: Option<Option<IsolationLevel>>,
}

impl ChosenIsolation {
    /// Call it before a change, with the number of open savepoints.
    fn keep_for_savepoint(&mut self, open: usize) {
        if self.savepoints.last().map_or(0, |last| last.open) < open {
            self.savepoints.push(KeptIsolation {
                open,
                chosen: self.chosen,
                local: self.local,
            });
        }
    }

    /// Forget the changes under more than `position` savepoints, and return
    /// what was chosen before the first of them.
    fn take_changes_after(&mut self, position: usize) -> Option<KeptIsolation> {
        let first = self
            .savepoints
            .iter()
            .position(|kept| kept.open > position)?;
        let kept = self.savepoints[first];
        self.savepoints.truncate(first);
        Some(kept)
    }
}

/// Volatile connection state for a host transaction dispatcher.
///
/// The host serializes lifecycle calls per connection and validates transaction
/// control before calling this layer. Commit preparation supplies write-conflict
/// validation and durable publication; this state machine performs neither I/O
/// nor recovery, and its visibility transitions alone do not acknowledge a write.
pub struct TransactionState {
    snapshot_manager: Arc<SnapshotManager>,
    contexts: RwLock<HashMap<u64, TxnContext>>,
    /// Lock-free count of active explicit transactions (`contexts.len()`) so
    /// autocommit queries skip `contexts.read()` on every statement (`M-14`).
    contexts_count: AtomicUsize,
    local_tenants: RwLock<HashMap<u64, Option<String>>>,
    /// Lock-free count of `local_tenants.len()` (`M-14`).
    local_tenants_count: AtomicUsize,
    chosen_isolation: RwLock<HashMap<u64, ChosenIsolation>>,
    /// Lock-free count of `chosen_isolation.len()`.
    chosen_isolation_count: AtomicUsize,
}

impl TransactionState {
    pub fn new() -> Self {
        Self {
            snapshot_manager: Arc::new(SnapshotManager::new()),
            contexts: RwLock::new(HashMap::new()),
            contexts_count: AtomicUsize::new(0),
            local_tenants: RwLock::new(HashMap::new()),
            local_tenants_count: AtomicUsize::new(0),
            chosen_isolation: RwLock::new(HashMap::new()),
            chosen_isolation_count: AtomicUsize::new(0),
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
        let xid = self.snapshot_manager.begin_transaction();
        if isolation == IsolationLevel::Serializable {
            self.snapshot_manager.begin_serializable(xid);
        }
        let context = TxnContext {
            xid,
            started_unix_ms: crate::clock::current_unix_ms(),
            isolation,
            read_only,
            snapshot: self.snapshot_manager.snapshot(xid),
            savepoints: Vec::new(),
            released_sub_xids: Vec::new(),
            used: Default::default(),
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

    /// Change the open transaction, as if it had begun with these. `None` keeps
    /// what it has. Only `READ ONLY` may come after its first statement.
    pub fn set_characteristics(
        &self,
        connection_id: u64,
        level: Option<IsolationLevel>,
        read_only: Option<bool>,
    ) -> Result<(), CharacteristicsError> {
        let mut contexts = self.contexts.write();
        let context = contexts
            .get_mut(&connection_id)
            .ok_or(CharacteristicsError::NoTransaction)?;
        let level = level.filter(|level| *level != context.isolation);
        let read_only = read_only.filter(|read_only| *read_only != context.read_only);
        if level.is_none() && read_only.is_none() {
            return Ok(());
        }
        if !context.savepoints.is_empty() {
            return Err(CharacteristicsError::InSavepoint);
        }
        if context.used.get() && (level.is_some() || read_only == Some(false)) {
            return Err(CharacteristicsError::Used);
        }
        if let Some(level) = level {
            if level == IsolationLevel::Serializable {
                self.snapshot_manager.begin_serializable(context.xid);
            } else if context.isolation == IsolationLevel::Serializable {
                self.snapshot_manager.leave_serializable(context.xid);
            }
            context.isolation = level;
        }
        if let Some(read_only) = read_only {
            context.read_only = read_only;
        }
        Ok(())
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

        // A writer can return its publication guard after validation and WAL
        // append. Keep it through the transaction's visibility transition.
        let _publication = match prepare(&context) {
            Ok(publication) => publication,
            Err(error) => {
                self.rollback_context(&context);
                self.end_isolation_changes(connection_id, false);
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
        self.end_isolation_changes(connection_id, true);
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
        self.end_isolation_changes(connection_id, false);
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
        let xid = self.snapshot_manager.begin_transaction();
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
        self.release_isolation_changes(connection_id, position);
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

    /// SQL rollback keeps the target available for another rollback or release.
    /// Restart it only after undo has finished and the old XIDs are aborted.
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

    /// Keep subtransactions active while the host restores rows and indexes.
    /// Failed undo still aborts their visibility before returning the error.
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
        // RELEASE removes the name, but the enclosing savepoint still owns
        // the child's changes, including its deferred physical and logical WAL.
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
        self.undo_isolation_changes(connection_id, position);
        for xid in &rollback.aborted_xids {
            self.snapshot_manager.rollback(*xid);
        }
        prepared.map(|prepared| Some((rollback, prepared)))
    }

    pub fn context(&self, connection_id: u64) -> Option<TxnContext> {
        if self.contexts_count.load(Ordering::Acquire) == 0 {
            return None;
        }
        let contexts = self.contexts.read();
        let context = contexts.get(&connection_id)?;
        context.used.set();
        Some(context.clone())
    }

    #[inline]
    pub fn has_active_transactions(&self) -> bool {
        self.contexts_count.load(Ordering::Acquire) != 0
    }

    /// Whether `xid` belongs to an explicit transaction that waits for its
    /// next statement or runs one. A transaction that is committing or rolling
    /// back is no longer open, although its writes are still active.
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
        let contexts = self.contexts.read();
        let context = contexts.get(&connection_id)?;
        context.used.set();
        Some(context.writer_xid())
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

    fn change_isolation(&self, connection_id: u64, change: impl FnOnce(&mut ChosenIsolation)) {
        let mut all = self.chosen_isolation.write();
        let entry = all.entry(connection_id).or_default();
        change(entry);
        let unused = entry.initial.is_none()
            && entry.chosen.is_none()
            && entry.before.is_none()
            && entry.local.is_none()
            && entry.savepoints.is_empty();
        if unused {
            all.remove(&connection_id);
        }
        self.chosen_isolation_count
            .store(all.len(), Ordering::Release);
    }

    /// The level for transactions of this connection that name none. `None` if
    /// it chose none.
    pub fn chosen_isolation(&self, connection_id: u64) -> Option<IsolationLevel> {
        if self.chosen_isolation_count.load(Ordering::Acquire) == 0 {
            return None;
        }
        let all = self.chosen_isolation.read();
        let entry = all.get(&connection_id)?;
        entry.local.unwrap_or(entry.chosen)
    }

    /// The level the connection begins with, and returns to with `RESET`.
    pub fn set_initial_isolation(&self, connection_id: u64, level: Option<IsolationLevel>) {
        self.change_isolation(connection_id, |entry| {
            entry.initial = level;
            entry.chosen = level;
        });
    }

    /// Choose a level, or with `None` the one the connection began with. A
    /// rollback of the open transaction takes the choice back.
    pub fn choose_isolation(&self, connection_id: u64, level: Option<IsolationLevel>) {
        let in_transaction = self.in_transaction(connection_id);
        let savepoints = self.open_savepoints(connection_id);
        self.change_isolation(connection_id, |entry| {
            entry.keep_for_savepoint(savepoints);
            if in_transaction {
                entry.before.get_or_insert(entry.chosen);
            }
            entry.local = None;
            entry.chosen = level.or(entry.initial);
        });
    }

    /// The same until the open transaction ends. Without one it does nothing.
    pub fn choose_local_isolation(&self, connection_id: u64, level: Option<IsolationLevel>) {
        if self.in_transaction(connection_id) {
            let savepoints = self.open_savepoints(connection_id);
            self.change_isolation(connection_id, |entry| {
                entry.keep_for_savepoint(savepoints);
                entry.local = Some(level.or(entry.initial));
            });
        }
    }

    fn open_savepoints(&self, connection_id: u64) -> usize {
        let contexts = self.contexts.read();
        contexts
            .get(&connection_id)
            .map_or(0, |context| context.savepoints.len())
    }

    /// After `ROLLBACK TO` the savepoint at `position`.
    fn undo_isolation_changes(&self, connection_id: u64, position: usize) {
        if self.chosen_isolation_count.load(Ordering::Acquire) == 0 {
            return;
        }
        self.change_isolation(connection_id, |entry| {
            if let Some(kept) = entry.take_changes_after(position) {
                entry.chosen = kept.chosen;
                entry.local = kept.local;
            }
        });
    }

    /// After `RELEASE` of the savepoint at `position`: its changes now belong
    /// to the savepoint around it, or to the transaction.
    fn release_isolation_changes(&self, connection_id: u64, position: usize) {
        if self.chosen_isolation_count.load(Ordering::Acquire) == 0 {
            return;
        }
        self.change_isolation(connection_id, |entry| {
            let Some(kept) = entry.take_changes_after(position) else {
                return;
            };
            if entry.savepoints.last().map_or(0, |last| last.open) < position {
                entry.savepoints.push(KeptIsolation {
                    open: position,
                    ..kept
                });
            }
        });
    }

    /// For a connection that closes.
    pub fn forget_isolation(&self, connection_id: u64) {
        if self.chosen_isolation_count.load(Ordering::Acquire) > 0 {
            self.change_isolation(connection_id, |entry| *entry = ChosenIsolation::default());
        }
    }

    fn end_isolation_changes(&self, connection_id: u64, committed: bool) {
        if self.chosen_isolation_count.load(Ordering::Acquire) == 0 {
            return;
        }
        self.change_isolation(connection_id, |entry| {
            entry.savepoints.clear();
            entry.local = None;
            if let Some(before) = entry.before.take().filter(|_| !committed) {
                entry.chosen = before;
            }
        });
    }

    pub fn snapshot_manager(&self) -> Arc<SnapshotManager> {
        Arc::clone(&self.snapshot_manager)
    }
}

#[cfg(test)]
mod tests {
    use super::SavepointError;
    use crate::transaction::IsolationLevel;

    use super::TransactionState;

    #[test]
    fn a_transaction_changes_only_before_its_first_statement() {
        use super::CharacteristicsError::{InSavepoint, NoTransaction, Used};
        use IsolationLevel::{ReadCommitted, Serializable, SnapshotIsolation};
        let state = TransactionState::new();
        assert_eq!(
            state.set_characteristics(1, None, Some(true)),
            Err(NoTransaction)
        );
        state.begin(1, SnapshotIsolation);
        for level in [Serializable, ReadCommitted, SnapshotIsolation, Serializable] {
            assert_eq!(state.set_characteristics(1, Some(level), None), Ok(()));
        }
        assert_eq!(state.set_characteristics(1, None, Some(true)), Ok(()));
        assert_eq!(state.set_characteristics(1, None, Some(false)), Ok(()));
        assert_eq!(state.characteristics(1), Some((Serializable, false)));

        state.savepoint(1, "a");
        assert_eq!(
            state.set_characteristics(1, None, Some(true)),
            Err(InSavepoint)
        );
        state.release_savepoint(1, "a").unwrap();

        state.current_snapshot(1);
        assert_eq!(
            state.set_characteristics(1, Some(ReadCommitted), None),
            Err(Used)
        );
        // What it has is no change.
        let same = state.set_characteristics(1, Some(Serializable), Some(false));
        assert_eq!(same, Ok(()));
        assert_eq!(state.set_characteristics(1, None, Some(true)), Ok(()));
        assert_eq!(state.set_characteristics(1, None, Some(false)), Err(Used));
        assert_eq!(state.characteristics(1), Some((Serializable, true)));
        state.rollback(1);

        // A write asks for the number, not for the snapshot.
        state.begin(1, SnapshotIsolation);
        state.writer_xid(1);
        assert_eq!(
            state.set_characteristics(1, Some(Serializable), None),
            Err(Used)
        );
    }

    #[test]
    fn a_rollback_to_a_savepoint_takes_the_chosen_level_back() {
        use IsolationLevel::{ReadCommitted, ReadUncommitted, Serializable, SnapshotIsolation};
        let state = TransactionState::new();
        let chosen = || state.chosen_isolation(1);
        state.choose_isolation(1, Some(ReadCommitted));
        state.begin(1, SnapshotIsolation);
        state.savepoint(1, "a");
        state.choose_isolation(1, Some(Serializable));
        state.savepoint(1, "b");
        state.choose_local_isolation(1, Some(ReadUncommitted));
        state.choose_isolation(1, Some(SnapshotIsolation));
        state.rollback_to_savepoint(1, "b").unwrap();
        assert_eq!(chosen(), Some(Serializable));

        // The changes of a released savepoint belong to the one around it.
        state.savepoint(1, "c");
        state.choose_isolation(1, Some(ReadUncommitted));
        state.release_savepoint(1, "c").unwrap();
        assert_eq!(chosen(), Some(ReadUncommitted));
        state.rollback_to_savepoint(1, "a").unwrap();
        assert_eq!(chosen(), Some(ReadCommitted));

        // Released into the transaction, only its own rollback undoes them.
        state.savepoint(1, "d");
        state.choose_isolation(1, Some(Serializable));
        state.release_savepoint(1, "d").unwrap();
        state.savepoint(1, "e");
        state.rollback_to_savepoint(1, "e").unwrap();
        assert_eq!(chosen(), Some(Serializable));
        state.rollback(1);
        assert_eq!(chosen(), Some(ReadCommitted));
        state.choose_isolation(1, None);
        assert!(state.chosen_isolation.read().is_empty());
    }

    #[test]
    fn begin_commit_and_rollback_update_snapshot_state() {
        let state = TransactionState::new();

        let committed_xid = state.begin(11, IsolationLevel::SnapshotIsolation);
        assert!(state.in_transaction(11));
        assert_eq!(state.writer_xid(11), Some(committed_xid));
        assert!(state.snapshot_manager().is_active(committed_xid));

        let committed = state
            .commit(11, |_| Ok::<_, ()>(()))
            .expect("commit preparation should succeed")
            .expect("connection should have an active transaction");
        assert_eq!(committed.xid, committed_xid);
        assert!(!state.in_transaction(11));
        assert!(!state.snapshot_manager().is_active(committed_xid));
        assert!(!state.snapshot_manager().is_aborted(committed_xid));

        let aborted_xid = state.begin(11, IsolationLevel::ReadCommitted);
        let aborted = state
            .rollback(11)
            .expect("connection should have an active transaction");
        assert_eq!(aborted.xid, aborted_xid);
        assert!(!state.in_transaction(11));
        assert!(state.snapshot_manager().is_aborted(aborted_xid));
    }

    #[test]
    fn savepoint_undo_retains_active_xids_until_preparation_finishes_even_on_error() {
        for fail in [false, true] {
            let state = TransactionState::new();
            state.begin(21, IsolationLevel::SnapshotIsolation);
            let xid = state.savepoint(21, "undo").expect("savepoint");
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
        let outer_xid = state
            .savepoint(21, "outer")
            .expect("transaction should accept a savepoint");
        let released_xid = state
            .savepoint(21, "released")
            .expect("transaction should accept a nested savepoint");

        assert_eq!(
            state
                .release_savepoint(21, "released")
                .expect("savepoint should exist"),
            Some(1)
        );
        assert_eq!(state.writer_xid(21), Some(outer_xid));

        let nested_xid = state
            .savepoint(21, "nested")
            .expect("transaction should accept another nested savepoint");
        let rolled_back = state
            .rollback_to_savepoint(21, "outer")
            .expect("savepoint should exist")
            .expect("connection should have an active transaction");
        assert_eq!(rolled_back.savepoint_xid, outer_xid);
        assert_eq!(
            rolled_back.aborted_xids,
            vec![outer_xid, nested_xid, released_xid]
        );
        assert_eq!(state.writer_xid(21), Some(parent_xid));
        assert!(state.snapshot_manager().is_aborted(outer_xid));
        assert!(state.snapshot_manager().is_aborted(nested_xid));

        state
            .commit(21, |_| Ok::<_, ()>(()))
            .expect("commit preparation should succeed")
            .expect("connection should have an active transaction");
        assert!(!state.snapshot_manager().is_active(parent_xid));
        assert!(!state.snapshot_manager().is_active(released_xid));
        assert!(state.snapshot_manager().is_aborted(released_xid));
        assert!(!state.snapshot_manager().is_aborted(prior));
        assert!(!state.snapshot_manager().is_active(prior));
    }

    #[test]
    fn a_chosen_isolation_follows_its_connection_and_its_transaction() {
        use IsolationLevel::{ReadCommitted, Serializable, SnapshotIsolation};
        let state = TransactionState::new();
        assert_eq!(state.chosen_isolation(1), None);
        state.choose_isolation(1, Some(ReadCommitted));
        assert_eq!(state.chosen_isolation(1), Some(ReadCommitted));
        assert_eq!(state.chosen_isolation(2), None);

        // A rollback takes the change back, a commit keeps it.
        state.begin(1, SnapshotIsolation);
        state.choose_isolation(1, Some(Serializable));
        state.choose_isolation(1, None);
        assert_eq!(state.chosen_isolation(1), None);
        state.rollback(1);
        assert_eq!(state.chosen_isolation(1), Some(ReadCommitted));
        state.begin(1, SnapshotIsolation);
        state.choose_isolation(1, Some(Serializable));
        assert!(state.commit(1, |_| Ok::<_, ()>(())).is_ok());
        assert_eq!(state.chosen_isolation(1), Some(Serializable));
        state.begin(1, SnapshotIsolation);
        state.choose_isolation(1, Some(ReadCommitted));
        assert!(state.commit(1, |_| Err::<(), _>("refused")).is_err());
        assert_eq!(state.chosen_isolation(1), Some(Serializable));

        // A local one ends with its transaction, and needs one.
        state.choose_local_isolation(1, Some(ReadCommitted));
        assert_eq!(state.chosen_isolation(1), Some(Serializable));
        state.begin(1, SnapshotIsolation);
        state.choose_local_isolation(1, Some(ReadCommitted));
        assert_eq!(state.chosen_isolation(1), Some(ReadCommitted));
        assert!(state.commit(1, |_| Ok::<_, ()>(())).is_ok());
        assert_eq!(state.chosen_isolation(1), Some(Serializable));

        // RESET returns to what the connection began with.
        state.set_initial_isolation(2, Some(ReadCommitted));
        state.choose_isolation(2, Some(Serializable));
        state.choose_isolation(2, None);
        assert_eq!(state.chosen_isolation(2), Some(ReadCommitted));
        state.forget_isolation(1);
        state.forget_isolation(2);
        assert_eq!(state.chosen_isolation(1), None);
        assert_eq!(state.chosen_isolation(2), None);
        assert!(state.chosen_isolation.read().is_empty());
    }

    #[test]
    fn connections_keep_transaction_and_local_tenant_state_isolated() {
        let state = TransactionState::new();
        let first_xid = state.begin(31, IsolationLevel::SnapshotIsolation);
        let second_xid = state.begin(32, IsolationLevel::ReadCommitted);
        let first_savepoint = state
            .savepoint(31, "first_only")
            .expect("first connection should have an active transaction");

        assert_eq!(state.writer_xid(31), Some(first_savepoint));
        assert_eq!(state.writer_xid(32), Some(second_xid));
        assert_eq!(state.context(31).expect("first context").xid, first_xid);
        assert_eq!(state.context(32).expect("second context").xid, second_xid);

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

        state
            .rollback(31)
            .expect("first transaction should roll back");
        assert!(!state.in_transaction(31));
        assert!(state.in_transaction(32));
        assert_eq!(state.local_tenant(31), None);
        assert_eq!(
            state.local_tenant(32).flatten().as_deref(),
            Some("tenant-b")
        );

        state
            .commit(32, |_| Ok::<_, ()>(()))
            .expect("commit preparation should succeed")
            .expect("connection should have an active transaction");
        assert_eq!(state.local_tenant(32), None);
    }
}
