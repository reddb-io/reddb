//! The keys that a statement or a transaction touches.
//!
//! A foreign key holds as long as no child has a key that no parent has. Only
//! two changes can break it: a child gets a key, or a parent loses one. So a
//! statement checks the keys of the rows that it changes, and not the tables.
//!
//! What was right for the statement can be wrong at `COMMIT`, because another
//! transaction has removed the parent, or added a child. A transaction keeps
//! the keys that it touched, and `COMMIT` looks at each of them once more,
//! with a fresh view and under the publication fence.

use super::super::execution_context::{current_connection_id, CurrentSnapshotGuard};
use super::super::memory_admission::QueryBufferReservation;
use super::*;
use crate::storage::transaction::snapshot::SnapshotRetentionGuard;
use crate::storage::unified::hash_index::HashCandidates;
use reddb_rql::ast::{CompareOp, FieldRef, Filter};
use std::collections::HashMap;

/// Keys by their encoded form, with the value of each column. A row with a
/// NULL in one of the columns has no key (`MATCH SIMPLE`).
type Keys = HashMap<Vec<u8>, Vec<Value>>;

/// The rows of one `INSERT`, `UPDATE` or `DELETE`, seen by one foreign key.
struct KeyChange<'a> {
    child: &'a str,
    parent: &'a str,
    key: &'a Constraint,
    /// Keys that child rows get.
    gained: Keys,
    /// Keys that parent rows lose.
    lost: Keys,
    /// Keys of the new parent rows, if they can matter to `gained` or `lost`.
    new_parents: HashSet<Vec<u8>>,
    /// Keys of the new child rows of a table that refers to itself.
    new_children: HashSet<Vec<u8>>,
}

impl<'a> KeyChange<'a> {
    fn of(child: &'a str, key: &'a Constraint) -> RedDBResult<Self> {
        Ok(Self {
            child,
            parent: parent_of(key)?,
            key,
            gained: Keys::new(),
            lost: Keys::new(),
            new_parents: HashSet::new(),
            new_children: HashSet::new(),
        })
    }

    /// One row of `table`: `old` goes away and `new` comes. `same_row` says
    /// that they are two versions of one row. Returns the bytes that it keeps.
    fn add(
        &mut self,
        table: &str,
        old: Option<&UnifiedEntity>,
        new: Option<&UnifiedEntity>,
        same_row: bool,
        max_bytes: usize,
    ) -> RedDBResult<usize> {
        let refers_to_itself = self.child == self.parent;
        let mut kept = 0;
        if self.child == table {
            let columns = &self.key.columns;
            if let Some((key, values)) = key_of(new, columns, max_bytes)? {
                if refers_to_itself {
                    kept += key.len();
                    self.new_children.insert(key.clone());
                }
                let had_it = same_row
                    && key_of(old, columns, max_bytes)?.is_some_and(|(before, _)| before == key);
                if !had_it {
                    kept += key.len();
                    self.gained.insert(key, values);
                }
            }
        }
        if self.parent == table {
            let columns = parent_columns(self.key)?;
            let before = key_of(old, columns, max_bytes)?;
            let now = key_of(new, columns, max_bytes)?;
            let same =
                same_row && before.as_ref().map(|(key, _)| key) == now.as_ref().map(|(key, _)| key);
            if let Some((key, _)) = now.filter(|_| refers_to_itself || (same_row && !same)) {
                kept += key.len();
                self.new_parents.insert(key);
            }
            if let Some((key, values)) = before.filter(|_| !same) {
                kept += key.len();
                self.lost.insert(key, values);
            }
        }
        Ok(kept)
    }

    fn is_empty(&self) -> bool {
        self.gained.is_empty() && self.lost.is_empty()
    }
}

/// The keys of one foreign key that a transaction has touched.
#[derive(Default)]
struct Touched {
    keys: Keys,
    /// There was no memory for all of them, so `COMMIT` checks every row.
    whole: bool,
}

/// The keys that an open transaction has touched, by child table and name of
/// the foreign key. A key of a statement or a savepoint that was taken back can
/// be among them: `COMMIT` looks at what is there, whoever left it.
#[derive(Default)]
pub(in crate::runtime) struct TouchedKeys {
    by_constraint: HashMap<(String, String), Touched>,
    memory: Vec<QueryBufferReservation>,
}

impl TouchedKeys {
    fn add(&mut self, runtime: &RedDBRuntime, change: &KeyChange<'_>) {
        let touched = self
            .by_constraint
            .entry((change.child.to_owned(), change.key.name.clone()))
            .or_default();
        if touched.whole {
            return;
        }
        for (key, values) in change.gained.iter().chain(&change.lost) {
            if touched.keys.contains_key(key) {
                continue;
            }
            let bytes = key.len().saturating_mul(2).saturating_add(96);
            let fits = match self.memory.first_mut() {
                Some(memory) => memory.try_grow(bytes),
                None => runtime
                    .try_reserve_query_buffer_from_sample(bytes)
                    .map(|memory| self.memory.push(memory))
                    .is_some(),
            };
            if !fits {
                touched.whole = true;
                touched.keys = Keys::new();
                return;
            }
            touched.keys.insert(key.clone(), values.clone());
        }
    }

    fn append(&mut self, other: Self) {
        self.memory.extend(other.memory);
        for (constraint, added) in other.by_constraint {
            let touched = self.by_constraint.entry(constraint).or_default();
            touched.whole |= added.whole;
            if touched.whole {
                touched.keys = Keys::new();
            } else {
                touched.keys.extend(added.keys);
            }
        }
    }
}

fn parent_of(key: &Constraint) -> RedDBResult<&str> {
    key.ref_table
        .as_deref()
        .ok_or_else(|| RedDBError::Query("foreign key missing referenced table".into()))
}

fn parent_columns(key: &Constraint) -> RedDBResult<&[String]> {
    key.ref_columns
        .as_deref()
        .ok_or_else(|| RedDBError::Query("foreign key missing referenced columns".into()))
}

fn key_of(
    entity: Option<&UnifiedEntity>,
    columns: &[String],
    max_bytes: usize,
) -> RedDBResult<Option<(Vec<u8>, Vec<Value>)>> {
    let Some(entity) = entity else {
        return Ok(None);
    };
    let Some(key) = reference_key(entity, columns, max_bytes)? else {
        return Ok(None);
    };
    let row = entity.data.as_row();
    let values = columns
        .iter()
        .filter_map(|column| row?.get_field(column).cloned())
        .collect();
    Ok(Some((key, values)))
}

fn violation(child: &str, key: &Constraint) -> RedDBError {
    RedDBError::Query(format!(
        "foreign key violation: constraint '{}' on '{child}' references '{}'",
        key.name,
        key.ref_table.as_deref().unwrap_or_default()
    ))
}

impl RedDBRuntime {
    /// Refuse the change of a statement that breaks a foreign key: `added` are
    /// the new rows of `table` and `removed` the row versions that go away. An
    /// `UPDATE` names both versions of a row at the same place.
    ///
    /// The caller holds the publication fence until the rows become visible.
    pub(crate) fn validate_foreign_key_changes(
        &self,
        table: &str,
        added: &[&UnifiedEntity],
        removed: &[EntityId],
    ) -> RedDBResult<()> {
        if !self.participates_in_foreign_key(table) || self.importing_dump(table) {
            #[cfg(test)]
            reached(PausePoint::Unreferenced);
            return Ok(());
        }
        let catalog = self.db().contract_cache_map();
        let (changes, _memory) = self.key_changes(&catalog, table, added, removed)?;
        if changes.is_empty() {
            return Ok(());
        }
        self.keep_touched_keys(&changes);
        let removed: HashSet<_> = removed.iter().copied().collect();
        let (view, _retention) = self.reference_view()?;
        for change in changes {
            self.check_key_change(table, change, &removed, &view)?;
        }
        #[cfg(test)]
        reached(PausePoint::Checked);
        Ok(())
    }

    fn check_key_change(
        &self,
        table: &str,
        mut change: KeyChange<'_>,
        removed: &HashSet<EntityId>,
        view: &SnapshotContext,
    ) -> RedDBResult<()> {
        let none = HashSet::new();
        let gone = |name: &str| if name == table { removed } else { &none };
        let (child, parent, key) = (change.child, change.parent, change.key);
        let remote = parent_columns(key)?;
        let held = |keys: &Keys| self.held_keys(parent, remote, keys, view, gone(parent));

        let new_parents = change.new_parents;
        change
            .gained
            .retain(|bytes, _| !new_parents.contains(bytes));
        if held(&change.gained)?.len() < change.gained.len() {
            return Err(violation(child, key));
        }

        change.lost.retain(|bytes, _| !new_parents.contains(bytes));
        let mut children = self.held_keys(child, &key.columns, &change.lost, view, gone(child))?;
        children.extend(change.new_children);
        change.lost.retain(|bytes, _| children.contains(bytes));
        if held(&change.lost)?.len() < change.lost.len() {
            return Err(violation(child, key));
        }
        Ok(())
    }

    /// Refuse a transaction that leaves a child without its parent. The caller
    /// holds the publication fence until the transaction is visible.
    pub(in crate::runtime) fn check_touched_keys(&self, touched: &TouchedKeys) -> RedDBResult<()> {
        let catalog = self.db().contract_cache_map();
        let none = HashSet::new();
        let (view, _retention) = self.reference_view()?;
        for ((child, name), touched) in &touched.by_constraint {
            // A table that is gone by now has no row without a parent.
            let Some(key) = catalog
                .get(child)
                .and_then(|contract| keys(contract).find(|key| key.name == *name))
            else {
                continue;
            };
            if touched.whole {
                self.visit_broken_references(Some((child, name)), |child, key, _| {
                    Err(violation(child, key))
                })?;
                continue;
            }
            let parents = self.held_keys(
                parent_of(key)?,
                parent_columns(key)?,
                &touched.keys,
                &view,
                &none,
            )?;
            let missing: Keys = touched
                .keys
                .iter()
                .filter(|(bytes, _)| !parents.contains(*bytes))
                .map(|(bytes, values)| (bytes.clone(), values.clone()))
                .collect();
            let orphans = self.held_keys(child, &key.columns, &missing, &view, &none)?;
            if !orphans.is_empty() {
                return Err(violation(child, key));
            }
        }
        #[cfg(test)]
        reached(PausePoint::Checked);
        Ok(())
    }

    /// What `added` and `removed` do to the keys of the foreign keys that
    /// `table` is a part of. Those without a change are left out.
    fn key_changes<'a>(
        &self,
        catalog: &'a HashMap<String, Arc<CollectionContract>>,
        table: &str,
        added: &[&UnifiedEntity],
        removed: &[EntityId],
    ) -> RedDBResult<(Vec<KeyChange<'a>>, Option<QueryBufferReservation>)> {
        let mut changes = catalog
            .values()
            .flat_map(|contract| keys(contract).map(move |key| (contract.name.as_str(), key)))
            .filter(|(child, key)| *child == table || key.ref_table.as_deref() == Some(table))
            .map(|(child, key)| KeyChange::of(child, key))
            .collect::<RedDBResult<Vec<_>>>()?;
        let mut memory = self.try_reserve_query_buffer_from_sample(0);
        let store = self.db().store();
        let max_bytes = self.index_read_bytes_max();
        let same_row = added.len() == removed.len();
        for place in 0..added.len().max(removed.len()) {
            let old = match removed.get(place) {
                Some(id) => {
                    row_read();
                    store.try_get(table, *id, max_bytes)?
                }
                None => None,
            };
            let new = added.get(place).copied();
            let mut kept = 0;
            for change in &mut changes {
                kept += change.add(table, old.as_ref(), new, same_row, max_bytes)?;
            }
            if kept > 0 && !grow(&mut memory, kept) {
                return Err(RedDBError::Query(
                    "foreign key validation exceeds query memory budget".into(),
                ));
            }
        }
        changes.retain(|change| !change.is_empty());
        Ok((changes, memory))
    }

    /// A transaction checks these keys again at `COMMIT`.
    fn keep_touched_keys(&self, changes: &[KeyChange<'_>]) {
        if changes.is_empty() || self.current_xid().is_none() {
            return;
        }
        let mut transactions = self.inner.touched_foreign_keys.lock();
        let touched = transactions.entry(current_connection_id()).or_default();
        for change in changes {
            touched.add(self, change);
        }
    }

    /// The new table `child` refers to its parents from now on. A transaction
    /// that has already taken rows from them kept no keys, so its `COMMIT`
    /// checks every row.
    ///
    /// The caller holds the topologies of the parents. A statement holds one
    /// while it changes rows, and `COMMIT` before it looks for these keys.
    pub(in crate::runtime) fn check_open_changes_at_commit(&self, child: &str) {
        let Some(contract) = self.db().collection_contract_arc(child) else {
            return;
        };
        for key in keys(&contract) {
            let of_parent = |table: &String| key.ref_table.as_ref() == Some(table);
            let mut writers = HashSet::new();
            for (connection, rows) in self.inner.pending_tombstones.read().iter() {
                if rows.iter().any(|(table, ..)| of_parent(table)) {
                    writers.insert(*connection);
                }
            }
            for (connection, rows) in self.inner.pending_versioned_updates.read().iter() {
                if rows.iter().any(|(table, ..)| of_parent(table)) {
                    writers.insert(*connection);
                }
            }
            let mut transactions = self.inner.touched_foreign_keys.lock();
            for connection in writers {
                transactions
                    .entry(connection)
                    .or_default()
                    .by_constraint
                    .insert(
                        (child.to_owned(), key.name.clone()),
                        Touched {
                            keys: Keys::new(),
                            whole: true,
                        },
                    );
            }
        }
    }

    /// The rows `ids` of `table` go away in a transaction that checks their
    /// keys later.
    pub(super) fn keep_keys_of_removed(&self, table: &str, ids: &[EntityId]) -> RedDBResult<()> {
        let catalog = self.db().contract_cache_map();
        let (changes, _memory) = self.key_changes(&catalog, table, &[], ids)?;
        self.keep_touched_keys(&changes);
        Ok(())
    }

    /// The keys that the transaction of `connection_id` has touched since the
    /// last call. `None` if there are none.
    pub(in crate::runtime) fn take_touched_keys(&self, connection_id: u64) -> Option<TouchedKeys> {
        self.inner
            .touched_foreign_keys
            .lock()
            .remove(&connection_id)
    }

    /// Give keys back that [`Self::take_touched_keys`] returned.
    pub(super) fn return_touched_keys(&self, connection_id: u64, touched: Option<TouchedKeys>) {
        if let Some(touched) = touched {
            self.inner
                .touched_foreign_keys
                .lock()
                .entry(connection_id)
                .or_default()
                .append(touched);
        }
    }

    /// The newest committed rows and those of the running transaction.
    pub(super) fn reference_view(&self) -> RedDBResult<(SnapshotContext, SnapshotRetentionGuard)> {
        let (mut view, retention) = self.native_read_snapshot()?;
        view.snapshot = self.snapshot_manager().fresh_read_snapshot();
        view.own_xids = self.own_transaction_xids();
        // The view hides writers that are not done, and nothing else. An index
        // answers for such a view, together with the list of closed rows.
        let hides = view.manager.snapshot_hides_real_writers(&view.snapshot);
        view.requires_index_fallback = hides || !view.own_xids.is_empty();
        view.hidden_writers_only = hides && view.own_xids.is_empty();
        Ok((view, retention))
    }

    /// Those of `wanted` that a row of `table` has, without the versions `gone`.
    fn held_keys(
        &self,
        table: &str,
        columns: &[String],
        wanted: &Keys,
        view: &SnapshotContext,
        gone: &HashSet<EntityId>,
    ) -> RedDBResult<HashSet<Vec<u8>>> {
        let mut held = HashSet::new();
        self.visit_rows_with_keys(table, columns, wanted, view, |entity, key| {
            if !gone.contains(&entity.id) {
                held.insert(key);
            }
            Ok(held.len() < wanted.len())
        })?;
        Ok(held)
    }

    /// Every row of `table` that `view` sees and that has one of the keys
    /// `wanted` in `columns`, until `visit` returns false.
    pub(super) fn visit_rows_with_keys(
        &self,
        table: &str,
        columns: &[String],
        wanted: &Keys,
        view: &SnapshotContext,
        mut visit: impl FnMut(&UnifiedEntity, Vec<u8>) -> RedDBResult<bool>,
    ) -> RedDBResult<()> {
        if wanted.is_empty() {
            return Ok(());
        }
        let store = self.db().store();
        let manager = store
            .get_collection(table)
            .ok_or_else(|| RedDBError::NotFound(format!("table '{table}'")))?;
        let mut check = |entity: &UnifiedEntity, max_bytes: usize| -> RedDBResult<bool> {
            row_read();
            if !entity_visibility_check(view, entity) {
                return Ok(true);
            }
            match reference_key(entity, columns, max_bytes)? {
                Some(key) if wanted.contains_key(&key) => visit(entity, key),
                _ => Ok(true),
            }
        };
        if let Some(ids) = self.rows_by_index(table, columns, wanted, view, manager.count()) {
            let (_memory, max_bytes) =
                self.reserve_index_probe_with_limit(self.index_read_bytes_max(), 1)?;
            for id in ids {
                super::super::query_budget::charge(1)?;
                if let Some(entity) = store.try_get(table, id, max_bytes)? {
                    if !check(&entity, max_bytes)? {
                        break;
                    }
                }
            }
            return Ok(());
        }
        self.index_key_later(table, columns, manager.count());
        let (_memory, max_bytes) = self.reserve_index_scan(&manager)?;
        super::super::function_budget::try_scan_result(
            |visit| manager.try_for_each_entity(max_bytes, visit),
            |entity| check(entity, max_bytes),
        )?;
        Ok(())
    }

    /// The ids of all rows of `table` that can have one of the keys `wanted`,
    /// or `None` if a pass over its `rows` rows is needed or costs less.
    fn rows_by_index(
        &self,
        table: &str,
        columns: &[String],
        wanted: &Keys,
        view: &SnapshotContext,
        rows: usize,
    ) -> Option<Vec<EntityId>> {
        if wanted.len() > (rows / 8).max(1) {
            return None;
        }
        let _view = CurrentSnapshotGuard::install(view.clone());
        super::super::closed_rows::candidates(self.index_store_ref(), view, table, rows, || {
            let mut found = Vec::new();
            for values in wanted.values() {
                let Some(ids) = self.index_entries_of_key(table, columns, values)? else {
                    return Ok(None);
                };
                found.extend_from_slice(&ids);
            }
            Ok(Some(found.into()))
        })
    }

    /// The index entries of the rows that have `values` in `columns`, or `None`
    /// without an index that can tell.
    fn index_entries_of_key(
        &self,
        table: &str,
        columns: &[String],
        values: &[Value],
    ) -> RedDBResult<Option<HashCandidates>> {
        let indexes = self.index_store_ref();
        if let Some(index) = self.index_of_key(table, columns) {
            let fields: Vec<_> = columns
                .iter()
                .cloned()
                .zip(values.iter().cloned())
                .collect();
            let Some(key) = self.index_key(&index, &fields) else {
                return Ok(None);
            };
            return indexes
                .hash_lookup(table, &index.hash_lookup_name(), &key)
                .map(Some)
                .map_err(RedDBError::Internal);
        }
        let filter = columns
            .iter()
            .zip(values)
            .map(|(column, value)| Filter::Compare {
                field: FieldRef::TableColumn {
                    table: String::new(),
                    column: column.clone(),
                },
                op: CompareOp::Eq,
                value: value.clone(),
            })
            .reduce(|left, right| Filter::And(Box::new(left), Box::new(right)));
        let Some(filter) = filter else {
            return Ok(None);
        };
        let found = super::super::dml_target_scan::table_index_candidates(self, table, &filter)?;
        // Some values are in the index under another form. Then "nothing" is
        // not an answer.
        Ok(found.filter(|ids| {
            !ids.is_empty()
                || super::super::query_exec::hash_miss_answers_filter(&self.db(), table, &filter)
        }))
    }

    /// The keys that the rows `ids` of `table` have in `columns`.
    pub(super) fn keys_of_rows(
        &self,
        table: &str,
        ids: &[EntityId],
        columns: &[String],
    ) -> RedDBResult<(Keys, Option<QueryBufferReservation>)> {
        let store = self.db().store();
        let max_bytes = self.index_read_bytes_max();
        let mut memory = self.try_reserve_query_buffer_from_sample(0);
        let mut found = Keys::new();
        for id in ids {
            row_read();
            let entity = store.try_get(table, *id, max_bytes)?;
            if let Some((key, values)) = key_of(entity.as_ref(), columns, max_bytes)? {
                if !grow(&mut memory, key.len()) {
                    return Err(RedDBError::Query(
                        "foreign key cascade exceeds query memory budget".into(),
                    ));
                }
                found.insert(key, values);
            }
        }
        Ok((found, memory))
    }
}

/// Room for a key of `bytes` more.
fn grow(memory: &mut Option<QueryBufferReservation>, bytes: usize) -> bool {
    memory
        .as_mut()
        .is_some_and(|memory| memory.try_grow(bytes.saturating_add(64)))
}
