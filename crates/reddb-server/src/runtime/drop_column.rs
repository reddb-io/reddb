//! What `ALTER TABLE ... DROP COLUMN` does to the rows that exist.
//!
//! The values are removed from the rows, and so are the indexes on the column.
//! Otherwise queries would still show the values, also under a new column with
//! the same name.
//!
//! The definition changes first and the rows follow in batches. Writers of the
//! table wait for one batch, not for all of them. Until the last batch is done
//! the table remembers which columns still have values, so that no new column
//! and no index can bring them back. If the server stops in between, the same
//! statement removes the rest.

use std::collections::{BTreeSet, HashSet, VecDeque};
use std::sync::Arc;
use std::time::{Duration, Instant};

use reddb_rql::ast::{
    AlterOperation, AlterTableQuery, CreatePolicyQuery, Filter, QueryExpr, TableQuery,
};
use reddb_types::Value;

use super::access_rules;
use super::authz::policy_columns::collect_filter_columns;
use super::authz::privilege::collect_nested_reads;
use super::impl_core::current_connection_id;
use super::impl_core_result_cache_scopes::{collect_table_refs, reads_universal_source};
use super::lock_manager::LockMode;
use super::locking::{AcquireError, LockerGuard, Resource};
use super::RedDBRuntime;
use crate::api::{RedDBError, RedDBResult};
use crate::catalog::CollectionModel;
use crate::replication::cdc::ChangeOperation;
use crate::storage::unified::memory_size::entity_bytes;
use crate::storage::unified::store::RowPublication;
use crate::storage::{EntityData, EntityId, RowData, UnifiedStore};

/// The most rows of one commit, and about the most bytes.
const BATCH_ROWS: usize = 1_000;
const BATCH_BYTES: usize = 4 * 1024 * 1024;

/// How long a batch waits for one long write or transaction to end.
const LONGEST_WAIT: Duration = Duration::from_secs(60);

/// The pause after a batch, for the writes that waited for it. Each save writes
/// the rows that changed since the last one while all writes wait, so batches
/// that follow each other too fast make that wait longer.
const SHORTEST_PAUSE: Duration = Duration::from_millis(75);
const LONGEST_PAUSE: Duration = Duration::from_millis(200);

/// The most ids to look up one by one. Above it, reading the rows is faster.
const MOST_IDS: u64 = 1_000_000;

/// The columns that a statement drops, and the rows that have them.
pub(super) struct DroppedColumns {
    names: Vec<String>,
    /// None until somebody looked for them.
    rows: Option<VecDeque<EntityId>>,
    /// Rows from this id on were stored later than `rows`.
    newer: u64,
    /// The ids don't tell which rows are newer, so all rows are read again when
    /// `rows` is empty.
    read_again: bool,
    /// Those of `names` that an earlier statement did not finish.
    unfinished: Vec<String>,
}

const KEY_PREFIX: &str = "dropped_columns.";

/// The setting that names the columns whose values are being removed.
pub(super) fn dropped_columns_key(table: &str) -> String {
    format!("{KEY_PREFIX}{table}")
}

fn columns_with_values(store: &UnifiedStore, table: &str) -> RedDBResult<BTreeSet<String>> {
    named_columns(table, store.try_get_config(&dropped_columns_key(table))?)
}

fn named_columns(table: &str, setting: Option<Value>) -> RedDBResult<BTreeSet<String>> {
    match setting {
        None | Some(Value::Null) => Ok(BTreeSet::new()),
        Some(Value::Text(names)) => crate::serde_json::from_str::<Vec<String>>(&names)
            .map(BTreeSet::from_iter)
            .map_err(|error| RedDBError::Internal(format!("dropped columns of {table}: {error}"))),
        Some(other) => Err(RedDBError::Internal(format!(
            "dropped columns of {table}: {other:?}"
        ))),
    }
}

fn save_columns_with_values(
    store: &UnifiedStore,
    table: &str,
    names: &BTreeSet<String>,
) -> RedDBResult<()> {
    let value = if names.is_empty() {
        crate::json!(null)
    } else {
        let names: Vec<_> = names.iter().cloned().collect();
        let names = crate::serde_json::to_string(&names).map_err(RedDBError::Internal)?;
        crate::json!(names)
    };
    store.try_set_config_tree(&dropped_columns_key(table), &value)?;
    Ok(())
}

/// `table` is gone, with all its values.
pub(super) fn forget_dropped_columns(store: &UnifiedStore, table: &str) -> RedDBResult<()> {
    match store.try_get_config(&dropped_columns_key(table))? {
        None | Some(Value::Null) => Ok(()),
        Some(_) => save_columns_with_values(store, table, &BTreeSet::new()),
    }
}

/// Whether `row` has a field of `names`.
fn has_field(row: &RowData, schema: Option<&Arc<Vec<String>>>, names: &[String]) -> bool {
    match &row.named {
        Some(named) => names.iter().any(|name| named.contains_key(name)),
        None => row
            .schema
            .as_ref()
            .or(schema)
            .is_some_and(|own| own.iter().any(|name| names.contains(name))),
    }
}

impl RedDBRuntime {
    /// The columns that `query` drops. It refuses the statement if their values
    /// can't be removed now. Call it before anything is changed.
    ///
    /// The caller keeps every other statement away from the table, so this looks
    /// at the rows only if the answer depends on them.
    ///
    /// None if no column is dropped, and for a collection that keeps its rows as
    /// they are: the history of a versioned table, signed rows, and every
    /// collection that is no ordinary table.
    pub(super) fn find_dropped_columns(
        &self,
        query: &AlterTableQuery,
    ) -> RedDBResult<Option<DroppedColumns>> {
        let names: Vec<String> = query
            .operations
            .iter()
            .filter_map(|operation| match operation {
                AlterOperation::DropColumn(name) => Some(name.clone()),
                _ => None,
            })
            .collect();
        if names.is_empty() {
            return Ok(None);
        }
        let table = query.name.as_str();
        let db = self.inner.db.snapshot();
        let store = db.store();
        let Some(manager) = store.get_collection(table) else {
            return Ok(None);
        };
        let ordinary = db
            .collection_contract_arc(table)
            .is_none_or(|contract| contract.declared_model == CollectionModel::TABLE);
        if !ordinary
            || db.hypertables().get(table).is_some()
            || self.has_contract_of_a_view(table)?
            || self.vcs_is_versioned(table)?
            || super::signed_writes_kind::try_is_signed(&store, table)?
        {
            return Ok(None);
        }

        let marked = columns_with_values(&store, table)?;
        let unfinished = names.iter().filter(|name| marked.contains(*name));
        let mut dropped = DroppedColumns {
            unfinished: unfinished.cloned().collect(),
            newer: store.next_entity_id_snapshot(),
            read_again: false,
            rows: None,
            names,
        };
        let names = &dropped.names;
        // New rows could have values of the new column before the old values are
        // gone.
        let used_again = names.iter().find(|name| {
            query.operations.iter().any(|operation| match operation {
                AlterOperation::AddColumn(column) => column.name.eq_ignore_ascii_case(name),
                AlterOperation::RenameColumn { to, .. } => to.eq_ignore_ascii_case(name),
                _ => false,
            })
        });
        // Without the lock of the table another write could bring a value back,
        // or lose its own change.
        let locked = self.config_bool("concurrency.locking.enabled", true)
            && !UnifiedStore::deferred_store_wal_capture_active();
        let own_transaction = self
            .inner
            .transaction_state
            .in_transaction(current_connection_id());
        if used_again.is_none()
            && locked
            && !own_transaction
            && !names
                .iter()
                .any(|name| self.rule_that_reads(table, name).is_some())
        {
            return Ok(Some(dropped));
        }

        let snapshots = self.snapshot_manager();
        let schema = manager.column_schema();
        let mut rows = VecDeque::new();
        let mut uncommitted = false;
        manager.try_for_each_entity(usize::MAX, |entity| {
            let EntityData::Row(row) = &entity.data else {
                return true;
            };
            if !has_field(row, schema.as_ref(), names) || snapshots.is_aborted(entity.xmin) {
                return true;
            }
            uncommitted = snapshots.is_active(entity.xmin) || snapshots.is_active(entity.xmax);
            rows.push_back(entity.id);
            !uncommitted
        })?;
        let used_again = used_again.cloned();
        dropped.rows = Some(rows);
        if dropped.is_done() {
            return Ok(Some(dropped));
        }
        if uncommitted {
            return Err(RedDBError::Query(format!(
                "serialization conflict: table '{table}' has uncommitted rows; retry the schema change"
            )));
        }
        if !locked {
            return Err(RedDBError::Query(
                "removing the values of a column requires collection locking".into(),
            ));
        }
        if let Some(name) = used_again {
            return Err(RedDBError::Query(format!(
                "column '{name}' of '{table}' has values; drop it first, and add the new column with a statement of its own"
            )));
        }
        Ok(Some(dropped))
    }

    /// Refuse what would show the values of a dropped column again, or keep
    /// them, while they are still being removed.
    pub(super) fn check_no_values_come_back(&self, query: &AlterTableQuery) -> RedDBResult<()> {
        for operation in &query.operations {
            match operation {
                AlterOperation::AddColumn(column) => {
                    self.check_values_are_gone(&query.name, &column.name)?;
                }
                AlterOperation::RenameColumn { to: column, .. }
                | AlterOperation::EnableTenancy { column } => {
                    self.check_values_are_gone(&query.name, column)?;
                }
                AlterOperation::SetVersioned(true) => {
                    let store = self.inner.db.snapshot().store();
                    if let Some(name) = columns_with_values(&store, &query.name)?.first() {
                        return Err(values_are_left(&query.name, name));
                    }
                }
                _ => {}
            }
        }
        Ok(())
    }

    /// Refuse to use `column` if it was dropped and some rows still have its
    /// values.
    pub(super) fn check_values_are_gone(&self, table: &str, column: &str) -> RedDBResult<()> {
        let db = self.inner.db.snapshot();
        let marked = columns_with_values(&db.store(), table)?;
        let Some(name) = marked.iter().find(|name| names_column(column, name)) else {
            return Ok(());
        };
        // A stop before the definition changed leaves a column that is in use.
        let declared = db.collection_contract_arc(table).is_some_and(|contract| {
            let mut columns = contract.declared_columns.iter();
            columns.any(|declared| declared.name == *name)
        });
        if declared {
            return Ok(());
        }
        Err(values_are_left(table, name))
    }

    /// Whether `column` was dropped and its values are being removed. Ask only
    /// about a column that `table` doesn't declare.
    pub(super) fn is_being_dropped(&self, table: &str, column: &str) -> RedDBResult<bool> {
        let store = self.inner.db.snapshot().store();
        Ok(columns_with_values(&store, table)?.contains(column))
    }

    /// Remember that rows of `table` have values of these columns, unless a view,
    /// the condition of its events or a rule needs them. The caller holds the
    /// publication lock, so that no new one comes in between.
    pub(super) fn start_to_drop_columns(
        &self,
        table: &str,
        dropped: &DroppedColumns,
    ) -> RedDBResult<()> {
        let is_used = |name: &str, user: String| {
            Err(RedDBError::Query(format!(
                "column '{name}' of '{table}' is used by {user}; change that before dropping the column"
            )))
        };
        // Also if no row here has a value: another server of the cluster can
        // have one, and all of them must give the same answer.
        for name in &dropped.names {
            let views = self.views_that_name(table, name);
            if let Some(view) = views.iter().find(|v| self.caller_may_list_collection(v)) {
                return is_used(name, format!("the view '{view}'"));
            }
            if !views.is_empty() {
                return Err(RedDBError::Query(format!(
                    "column '{name}' of '{table}' is used by a view that you may not see; an administrator can change it"
                )));
            }
            if let Some(queue) = self.events_that_name(table, name) {
                return is_used(name, format!("the condition of the events to '{queue}'"));
            }
        }
        if dropped.is_done() {
            return Ok(());
        }
        for name in &dropped.names {
            if let Some(user) = self.rule_that_reads(table, name) {
                return is_used(name, user);
            }
        }
        if dropped.names.len() == dropped.unfinished.len() {
            return Ok(());
        }
        let store = self.inner.db.snapshot().store();
        let mut names = columns_with_values(&store, table)?;
        names.extend(dropped.names.iter().cloned());
        save_columns_with_values(&store, table, &names)
    }

    /// The statement was refused, so the columns stay. The caller holds the
    /// publication lock.
    pub(super) fn keep_columns(&self, table: &str, dropped: &DroppedColumns) -> RedDBResult<()> {
        if dropped.names.len() == dropped.unfinished.len() || dropped.is_done() {
            return Ok(());
        }
        let store = self.inner.db.snapshot().store();
        let mut names = columns_with_values(&store, table)?;
        names.retain(|name| !dropped.names.contains(name) || dropped.unfinished.contains(name));
        save_columns_with_values(&store, table, &names)
    }

    /// Remove the indexes on the columns and the values from the rows. The
    /// definition of the table no longer has the columns.
    pub(super) fn remove_dropped_columns(
        &self,
        table: &str,
        mut dropped: DroppedColumns,
        lock: Option<LockerGuard>,
    ) -> RedDBResult<()> {
        let names = &dropped.names;
        {
            let topology = self.inner.index_store.collection_topology_lock(table);
            let _topology = topology.write();
            for index in self.inner.index_store.list_indices(table) {
                if index.columns.iter().any(|column| names.contains(column)) {
                    self.remove_index(table, &index.name)?;
                }
            }
        }
        if dropped.is_done() {
            return Ok(());
        }
        let removed = self.remove_values(table, &mut dropped, lock);
        // Also after an error: some rows have changed.
        self.invalidate_result_cache();
        removed
    }

    fn remove_values(
        &self,
        table: &str,
        dropped: &mut DroppedColumns,
        lock: Option<LockerGuard>,
    ) -> RedDBResult<()> {
        let mut one_by_one = LockerGuard::new(self.inner.lock_manager.clone());
        one_by_one
            .acquire(Resource::DroppedValues, LockMode::Shared)
            .map_err(|error| not_finished(table, &error.to_string()))?;
        drop(lock);
        self.find_rows(table, dropped)?;
        #[cfg(test)]
        tests::after_the_search();

        let mut layouts = HashSet::new();
        let mut open = VecDeque::new();
        let mut open_since = None;
        loop {
            let started;
            let others_write;
            {
                let _writers = self.keep_writers_out(table)?;
                started = Instant::now();
                let store = self.inner.db.snapshot().store();
                // Nothing may remove a row between its read and its commit.
                let _publication = store.vault_publication_lock.lock();
                // Another statement can have done it all, or dropped the table.
                let marked = columns_with_values(&store, table)?;
                dropped.names.retain(|name| marked.contains(name));
                if dropped.names.is_empty() {
                    return Ok(());
                }
                others_write = self.find_newer_rows(table, &store, dropped, open.is_empty())?;
                let changed = self.remove_batch(table, &store, dropped, &mut layouts, &mut open)?;
                if changed == 0 && open.is_empty() && !dropped.read_again {
                    if let Some(rows) = store.get_collection(table) {
                        rows.forget_row_fields(&dropped.names);
                    }
                    let mut names = marked;
                    names.retain(|name| !dropped.names.contains(name));
                    save_columns_with_values(&store, table, &names)?;
                    return self.publish_definition(table);
                }
                if changed != 0 {
                    open_since = None;
                }
            }
            #[cfg(test)]
            if std::env::var_os(tests::STOP_AFTER_A_BATCH).is_some() {
                println!("stopped");
                std::process::abort();
            }
            // Give the others twice the time that the batch took.
            if others_write {
                let pause = started.elapsed() * 2;
                std::thread::sleep(pause.clamp(SHORTEST_PAUSE, LONGEST_PAUSE));
            }
            let rows = dropped.rows.get_or_insert_default();
            if rows.is_empty() && !open.is_empty() {
                if open_since.get_or_insert_with(Instant::now).elapsed() > LONGEST_WAIT {
                    return Err(not_finished(table, "a transaction with such rows is open"));
                }
                std::thread::sleep(Duration::from_millis(20));
                rows.append(&mut open);
            }
        }
    }

    /// Wait until no statement writes to `table`, and let none start. Reads go
    /// on. A write that waits gets its turn when the guard ends, and before the
    /// next batch.
    fn keep_writers_out(&self, table: &str) -> RedDBResult<LockerGuard> {
        let manager = &self.inner.lock_manager;
        // A write that comes after this request waits as long as this one, so
        // end the request before that write gives up.
        let longest = manager.config().default_timeout / 2;
        let mut wait = longest.min(Duration::from_millis(100));
        let start = Instant::now();
        loop {
            let mut guard = LockerGuard::new(manager.clone());
            let locked = guard
                .acquire_within(Resource::Global, LockMode::IntentExclusive, wait)
                .and_then(|()| {
                    let table = Resource::Collection(table.to_owned());
                    guard.acquire_within(table, LockMode::Shared, wait)
                });
            match locked {
                Ok(()) => return Ok(guard),
                Err(AcquireError::Timeout | AcquireError::Deadlock(_))
                    if start.elapsed() < LONGEST_WAIT => {}
                Err(error) => return Err(not_finished(table, &error.to_string())),
            }
            drop(guard);
            std::thread::sleep(Duration::from_millis(10));
            wait = (wait * 2).min(longest);
        }
    }

    /// Find the rows that have the values. Other statements go on: what they
    /// store in the meantime is found with the newer rows.
    fn find_rows(&self, table: &str, dropped: &mut DroppedColumns) -> RedDBResult<()> {
        let store = self.inner.db.snapshot().store();
        let (None, Some(manager)) = (&dropped.rows, store.get_collection(table)) else {
            return Ok(());
        };
        let every_id = store.has_ids_of_a_cluster();
        let schema = manager.column_schema();
        let mut rows = VecDeque::new();
        manager.try_for_each_entity(usize::MAX, |entity| {
            if let EntityData::Row(row) = &entity.data {
                if (every_id || entity.id.raw() < dropped.newer)
                    && has_field(row, schema.as_ref(), &dropped.names)
                {
                    rows.push_back(entity.id);
                }
            }
            true
        })?;
        dropped.rows = Some(rows);
        Ok(())
    }

    /// Add the rows that were stored since the last batch: an UPDATE of a row
    /// with the old values stores a new version that has them too. Tells
    /// whether somebody stored any row since then, in this table or another.
    /// `is_last`: no other row waits for its turn.
    fn find_newer_rows(
        &self,
        table: &str,
        store: &UnifiedStore,
        dropped: &mut DroppedColumns,
        is_last: bool,
    ) -> RedDBResult<bool> {
        let next = store.next_entity_id_snapshot();
        let Some(manager) = store.get_collection(table) else {
            return Ok(false);
        };
        let schema = manager.column_schema();
        let newer = std::mem::replace(&mut dropped.newer, next)..next;
        // The rows of a cluster come from several servers, each with ids of its
        // own.
        dropped.read_again |=
            store.has_ids_of_a_cluster() || newer.end.saturating_sub(newer.start) > MOST_IDS;
        let DroppedColumns {
            names,
            rows,
            read_again,
            ..
        } = dropped;
        let rows = rows.get_or_insert_default();
        if *read_again {
            if rows.is_empty() && is_last {
                *read_again = false;
                manager.try_for_each_entity(usize::MAX, |entity| {
                    if let EntityData::Row(row) = &entity.data {
                        if has_field(row, schema.as_ref(), names) {
                            rows.push_back(entity.id);
                        }
                    }
                    true
                })?;
            }
            return Ok(!newer.is_empty());
        }
        let ids: Vec<_> = newer.map(EntityId::new).collect();
        manager.try_for_each_sorted_id(&ids, usize::MAX, |_, entity| {
            if let EntityData::Row(row) = &entity.data {
                if has_field(row, schema.as_ref(), names) {
                    rows.push_back(entity.id);
                }
            }
            true
        })?;
        Ok(!ids.is_empty())
    }

    /// Remove the values from the next rows, as one commit, and tell how many
    /// rows that were. Rows of an open transaction go to `open`: the
    /// transaction decides which of their versions stay.
    fn remove_batch(
        &self,
        table: &str,
        store: &UnifiedStore,
        dropped: &mut DroppedColumns,
        layouts: &mut HashSet<Arc<Vec<String>>>,
        open: &mut VecDeque<EntityId>,
    ) -> RedDBResult<usize> {
        let snapshots = self.snapshot_manager();
        let mut batch = RowPublication::default();
        let mut bytes = 0;
        while batch.replacements.len() < BATCH_ROWS && bytes < BATCH_BYTES {
            let Some(id) = dropped.rows.as_mut().and_then(VecDeque::pop_front) else {
                break;
            };
            // An old version of a row can be cleaned up in the meantime.
            let Some(mut entity) = store.try_get(table, id, usize::MAX)? else {
                continue;
            };
            if snapshots.is_aborted(entity.xmin) {
                continue;
            }
            if snapshots.is_active(entity.xmin) || snapshots.is_active(entity.xmax) {
                open.push_back(id);
                continue;
            }
            if let EntityData::Row(row) = &mut entity.data {
                remove_fields(row, &dropped.names, layouts);
            }
            entity.field_bloom =
                reddb_engine::storage::entity::compute_entity_field_bloom(&entity.data);
            let metadata = store.try_get_metadata(table, id, usize::MAX)?;
            bytes += entity_bytes(&entity);
            batch
                .replacements
                .push((table.to_owned(), entity, metadata));
        }
        let changed: Vec<_> = batch
            .replacements
            .iter()
            .map(|(_, row, _)| row.id)
            .collect();
        if changed.is_empty() {
            return Ok(0);
        }
        let searchable: Vec<_> = if store.context_index().is_collection_enabled(table) {
            let rows = batch.replacements.iter();
            rows.map(|(_, row, _)| row.clone()).collect()
        } else {
            Vec::new()
        };
        store.publish_rows(batch)?;
        store.context_index().index_entities(table, &searchable);
        self.publish_rows(ChangeOperation::Update, table, &changed)?;
        Ok(changed.len())
    }

    /// Refuse a row policy that reads a column whose values are being removed.
    /// The caller holds the publication lock.
    pub(super) fn check_policy_reads_no_dropped_column(
        &self,
        policy: &CreatePolicyQuery,
    ) -> RedDBResult<()> {
        let settings = access_rules::stored_settings(&self.inner.db.snapshot().store())?;
        for (key, value) in settings {
            let Some(table) = key.strip_prefix(KEY_PREFIX) else {
                continue;
            };
            for name in named_columns(table, Some(value))? {
                if self.policy_reads(&policy.table, &policy.using, table, &name) {
                    self.check_values_are_gone(table, &name)?;
                }
            }
        }
        Ok(())
    }

    /// The tenancy or the row policy that reads `column` of `table`. Without the
    /// values it would decide in another way about the rows.
    fn rule_that_reads(&self, table: &str, column: &str) -> Option<String> {
        let tenant = self.tenant_column(table);
        if tenant.is_some_and(|key| names_column(&key, column)) {
            return Some(format!("the tenancy of '{table}'"));
        }
        let policies: Vec<_> = self
            .inner
            .rls_policies
            .read()
            .iter()
            .map(|((of, name), policy)| (of.clone(), name.clone(), Arc::clone(policy)))
            .collect();
        policies
            .into_iter()
            .find(|(of, _, policy)| self.policy_reads(of, &policy.using, table, column))
            .map(|(of, name, _)| {
                if of == table || self.caller_may_list_collection(&of) {
                    format!("the row policy '{name}' on '{of}'")
                } else {
                    "a row policy on a table that you may not see".to_string()
                }
            })
    }

    /// Whether `condition`, a condition on the rows of `of`, may read `column` of
    /// `table`.
    fn policy_reads(&self, of: &str, condition: &Filter, table: &str, column: &str) -> bool {
        let mut read = BTreeSet::new();
        if of == table {
            collect_filter_columns(condition, table, None, &mut read);
        }
        read.iter().any(|name| names_column(name, column))
            || self.subquery_reads(of, condition, table, column)
    }

    /// Whether a subquery of `condition`, a condition on the rows of `of`, may
    /// read `column` of `table`. It can do that through a view, and with a `*`.
    fn subquery_reads(&self, of: &str, condition: &Filter, table: &str, column: &str) -> bool {
        let mut query = TableQuery::new(of);
        query.filter = Some(condition.clone());
        let query = QueryExpr::Table(query);
        let mut names = Vec::new();
        collect_nested_reads(&query, &mut names);
        if names.is_empty() {
            return false;
        }
        // After an error nobody knows which tables the condition reads.
        let tables = self.tables_of_subqueries(&query);
        let mut reads_table = tables.map_or(true, |tables| tables.iter().any(|name| name == table))
            || reads_universal_source(&query);
        // The name can stand at any depth, so look for it in the written tree.
        let mut text = format!("{condition:?}");
        let views = self.inner.views.read();
        let mut seen = HashSet::new();
        while let Some(name) = names.pop() {
            let Some(view) = views.get(&name) else {
                continue;
            };
            if seen.insert(name) {
                text.push_str(&format!("{:?}", view.query));
                reads_table |= reads_universal_source(&view.query);
                names.extend(collect_table_refs(&view.query));
                collect_nested_reads(&view.query, &mut names);
            }
        }
        if of != table && !reads_table {
            return false;
        }
        let is_star = |part: &str| {
            part == "*"
                || part
                    .split(|letter: char| !letter.is_alphanumeric() && letter != '_')
                    .any(|word| matches!(word, "Wildcard" | "All"))
        };
        text.split('"')
            .any(|part| names_column(part, column) || (reads_table && is_star(part)))
    }
}

impl DroppedColumns {
    /// Whether it is known that no row has a value, and no earlier statement is
    /// left to finish.
    fn is_done(&self) -> bool {
        self.rows.as_ref().is_some_and(VecDeque::is_empty) && self.unfinished.is_empty()
    }
}

fn values_are_left(table: &str, column: &str) -> RedDBError {
    RedDBError::Query(format!(
        "the values of the dropped column '{column}' of '{table}' are not removed yet; wait for the ALTER TABLE that removes them, or run ALTER TABLE {table} DROP COLUMN {column} again if it was interrupted"
    ))
}

fn not_finished(table: &str, reason: &str) -> RedDBError {
    RedDBError::Query(format!(
        "the column of '{table}' is dropped, but some rows still have its values: {reason}; run the statement again"
    ))
}

/// Whether `name` is `column` or a path that has it.
fn names_column(name: &str, column: &str) -> bool {
    name.eq_ignore_ascii_case(column)
        || name
            .split('.')
            .any(|part| part.eq_ignore_ascii_case(column))
}

/// Remove the fields `names` from `row`. Rows with the same columns share the
/// list of their names, as before: `layouts` keeps the lists.
fn remove_fields(row: &mut RowData, names: &[String], layouts: &mut HashSet<Arc<Vec<String>>>) {
    if let Some(named) = &mut row.named {
        named.retain(|name, _| !names.contains(name));
        row.columns.clear();
        row.schema = None;
        return;
    }
    let Some(schema) = row.schema.take() else {
        return;
    };
    let (kept, values): (Vec<String>, Vec<Value>) = schema
        .iter()
        .cloned()
        .zip(std::mem::take(&mut row.columns))
        .filter(|(name, _)| !names.contains(name))
        .unzip();
    if kept.is_empty() {
        row.named = Some(Box::default());
        return;
    }
    let layout = match layouts.get(&kept) {
        Some(layout) => Arc::clone(layout),
        None => {
            let layout = Arc::new(kept);
            layouts.insert(Arc::clone(&layout));
            layout
        }
    };
    row.columns = values;
    row.schema = Some(layout);
}

#[cfg(test)]
mod tests {
    use crate::{RedDBOptions, RedDBRuntime};
    use reddb_types::Value;
    use std::cell::RefCell;

    pub(super) const STOP_AFTER_A_BATCH: &str = "REDDB_TEST_STOP_DURING_DROP_COLUMN";
    const ROWS: i64 = 2_500;

    thread_local! {
        static AFTER_THE_SEARCH: RefCell<Option<Box<dyn FnOnce()>>> = const { RefCell::new(None) };
    }

    pub(super) fn after_the_search() {
        if let Some(run) = AFTER_THE_SEARCH.take() {
            run();
        }
    }

    fn exec(runtime: &RedDBRuntime, sql: &str) {
        if let Err(error) = runtime.execute_query(sql) {
            panic!("{sql}: {error}");
        }
    }

    fn count(runtime: &RedDBRuntime, condition: &str) -> i64 {
        let sql = format!("SELECT COUNT(*) AS n FROM t WHERE {condition}");
        let answer = runtime.execute_query(&sql).expect(&sql);
        let n = answer.result.records[0].get("n");
        n.and_then(Value::as_integer).expect("a count")
    }

    /// The rows are searched without a lock, so a write can store a value of the
    /// column in a row that the search has passed.
    #[test]
    fn a_value_that_is_written_after_the_search_is_removed_too() {
        let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
        exec(
            &runtime,
            "CREATE TABLE t (id INT PRIMARY KEY, phone TEXT, name TEXT)",
        );
        exec(
            &runtime,
            "INSERT INTO t (id, phone, name) VALUES (1, 'old', 'a'), (2, 'old', 'b')",
        );
        exec(
            &runtime,
            "INSERT INTO t (id, name) VALUES (3, 'c'), (4, 'd')",
        );
        let writer = runtime.clone();
        AFTER_THE_SEARCH.set(Some(Box::new(move || {
            std::thread::spawn(move || {
                for sql in [
                    "INSERT INTO t (id, phone, name) VALUES (5, 'late', 'e')",
                    "UPDATE t SET phone = 'late' WHERE id = 1",
                    "UPDATE t SET phone = 'late' WHERE id = 3",
                    "UPDATE t SET name = 'new' WHERE id = 2",
                    "INSERT INTO t (id, name) VALUES (4, 'x') ON CONFLICT (id) DO UPDATE SET phone = 'late'",
                ] {
                    exec(&writer, sql);
                }
                assert_eq!(count(&writer, "phone IS NOT NULL"), 5);
            })
            .join()
            .expect("writer");
        })));
        exec(&runtime, "ALTER TABLE t DROP COLUMN phone");
        assert!(AFTER_THE_SEARCH.take().is_none(), "the writer has run");
        assert_eq!(count(&runtime, "phone IS NOT NULL"), 0);
        assert_eq!(count(&runtime, "id > 0"), 5);
        assert_eq!(count(&runtime, "name = 'new'"), 1);
    }

    /// In a cluster the rows come from several servers. The upper bits of their
    /// ids name the server, so a new row can have a smaller id than an old one.
    #[test]
    fn values_of_rows_from_other_servers_are_removed_too() {
        let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
        exec(&runtime, "CREATE TABLE t (id INT, phone TEXT, name TEXT)");
        let from_server = |runtime: &RedDBRuntime, server: u16, id: i64| {
            let store = runtime.db().store();
            store.set_cluster_entity_id_prefix(server);
            let sql = format!("INSERT INTO t (id, phone, name) VALUES ({id}, 'old', 'a')");
            exec(runtime, &sql);
            store.set_cluster_entity_id_prefix(2);
        };
        for (server, id) in [(1, 1), (2, 2), (3, 3)] {
            from_server(&runtime, server, id);
        }
        let writer = runtime.clone();
        AFTER_THE_SEARCH.set(Some(Box::new(move || {
            std::thread::spawn(move || {
                for (server, id) in [(1, 4), (2, 5), (3, 6)] {
                    from_server(&writer, server, id);
                }
                exec(&writer, "UPDATE t SET name = 'b' WHERE id = 1");
                assert_eq!(count(&writer, "phone IS NOT NULL"), 6);
            })
            .join()
            .expect("writer");
        })));
        exec(&runtime, "ALTER TABLE t DROP COLUMN phone");
        assert!(AFTER_THE_SEARCH.take().is_none(), "the writer has run");
        assert_eq!(count(&runtime, "phone IS NOT NULL"), 0);
        assert_eq!(count(&runtime, "id > 0"), 6);
        assert_eq!(count(&runtime, "name = 'b'"), 1);
    }

    /// Every row has the value when these writes look at the table, and loses it
    /// before they get their lock.
    #[test]
    fn a_write_beside_the_removal_does_not_read_the_column() {
        let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
        exec(&runtime, "CREATE TABLE t (id INT PRIMARY KEY, phone TEXT)");
        let rows = "INSERT INTO t (id, phone) VALUES (1, 'old'), (2, 'old')";
        exec(&runtime, rows);
        assert_eq!(count(&runtime, "NOT (phone = 'old')"), 0);
        let writer = runtime.clone();
        AFTER_THE_SEARCH.set(Some(Box::new(move || {
            std::thread::spawn(move || {
                for sql in [
                    "DELETE FROM t WHERE NOT (phone = 'old')",
                    "UPDATE t SET id = 9 WHERE phone IS NULL",
                ] {
                    let error = writer.execute_query(sql).expect_err(sql).to_string();
                    assert!(error.contains("unknown column 'phone'"), "{sql}: {error}");
                }
                exec(&writer, "UPDATE t SET id = 3 WHERE id = 2");
            })
            .join()
            .expect("writer");
        })));
        exec(&runtime, "ALTER TABLE t DROP COLUMN phone");
        assert!(AFTER_THE_SEARCH.take().is_none(), "the writer has run");
        assert_eq!(count(&runtime, "id IN (1, 3)"), 2);
        assert!(runtime
            .execute_query("DELETE FROM t WHERE NOT (phone = 'old')")
            .is_err());
        assert_eq!(count(&runtime, "id > 0"), 2);
    }

    /// The child stops with `abort` after the first batch, as a killed server
    /// does. The same statement then removes the values that are left.
    #[test]
    fn the_same_statement_goes_on_after_a_stop_in_between() {
        const CHILD: &str = "REDDB_TEST_DROP_COLUMN_PATH";
        let open = |path: &std::path::Path| {
            let one_file = path.ends_with("file.rdb");
            let options = if one_file {
                RedDBOptions::embedded_single_file(path).expect("options")
            } else {
                RedDBOptions::persistent(path)
            };
            RedDBRuntime::with_options(options).expect("runtime")
        };
        if let Some(path) = std::env::var_os(CHILD) {
            let runtime = open(std::path::Path::new(&path));
            exec(&runtime, "CREATE TABLE t (id INT, phone TEXT, name TEXT)");
            exec(&runtime, "CREATE INDEX by_phone ON t (phone)");
            exec(&runtime, "CREATE TABLE other (id INT)");
            let rows: Vec<_> = (1..=ROWS)
                .map(|id| format!("({id}, 'secret {id}', 'name {id}')"))
                .collect();
            let rows = rows.join(", ");
            exec(
                &runtime,
                &format!("INSERT INTO t (id, phone, name) VALUES {rows}"),
            );
            exec(&runtime, "ALTER TABLE t DROP COLUMN phone");
            return;
        }
        for name in ["folder.rdb", "file.rdb"] {
            let directory = tempfile::tempdir().expect("directory");
            let path = directory.path().join(name);
            let child = std::process::Command::new(std::env::current_exe().expect("test binary"))
                .args([
                    "--exact",
                    "--nocapture",
                    "runtime::drop_column::tests::the_same_statement_goes_on_after_a_stop_in_between",
                ])
                .env(CHILD, &path)
                .env(STOP_AFTER_A_BATCH, "1")
                .output()
                .expect("child");
            assert!(
                String::from_utf8_lossy(&child.stdout).contains("stopped"),
                "{name}: {}",
                String::from_utf8_lossy(&child.stderr)
            );

            let runtime = open(&path);
            let left = count(&runtime, "phone IS NOT NULL");
            assert_eq!(left, ROWS - super::BATCH_ROWS as i64, "{name}");
            // Nothing brings the values back before the statement has run again.
            for sql in [
                "ALTER TABLE t ADD COLUMN phone TEXT",
                "ALTER TABLE t RENAME COLUMN name TO phone",
                "CREATE INDEX by_phone ON t (phone)",
                "ALTER TABLE t SET VERSIONED = true",
                "CREATE POLICY p ON t USING (phone IS NULL)",
                "CREATE POLICY p ON other USING (id IN (SELECT id FROM t WHERE phone IS NULL))",
            ] {
                let error = runtime.execute_query(sql).expect_err(sql).to_string();
                assert!(error.contains("not removed yet"), "{name}: {sql}: {error}");
            }
            exec(&runtime, "INSERT INTO t (id, name) VALUES (0, 'late')");
            exec(&runtime, "CREATE POLICY p ON other USING (id = 1)");
            exec(&runtime, "ALTER TABLE t DROP COLUMN phone");
            assert_eq!(count(&runtime, "phone IS NOT NULL"), 0, "{name}");
            assert_eq!(count(&runtime, "name LIKE 'name %'"), ROWS, "{name}");
            drop(runtime);
            let runtime = open(&path);
            assert_eq!(count(&runtime, "phone IS NOT NULL"), 0, "{name}: again");
            assert_eq!(count(&runtime, "id >= 0"), ROWS + 1, "{name}: again");
            exec(&runtime, "ALTER TABLE t ADD COLUMN phone TEXT");
            exec(&runtime, "CREATE INDEX by_phone ON t (phone)");
            assert_eq!(count(&runtime, "phone IS NOT NULL"), 0, "{name}: new");
        }
    }
}
