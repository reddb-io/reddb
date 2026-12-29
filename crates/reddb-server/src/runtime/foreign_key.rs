//! Immediate MATCH SIMPLE / NO ACTION foreign keys for declared SQL tables.
use super::*;
use crate::physical::CollectionContract;
use reddb_engine::transaction::read::{entity_visibility_check, SnapshotContext};
use reddb_types::{Constraint, ConstraintType, TableDef};
use std::collections::HashSet;

fn keys(contract: &CollectionContract) -> impl Iterator<Item = &Constraint> {
    contract
        .table_def
        .iter()
        .flat_map(|table| &table.constraints)
        .filter(|key| key.constraint_type.is_foreign_key())
}

/// Whether rows that `key` connects belong to the same tenant.
fn keeps_tenant(key: &Constraint, child: Option<&str>, parent: Option<&str>) -> bool {
    (child.is_none() && parent.is_none())
        || key
            .columns
            .iter()
            .zip(key.ref_columns.iter().flatten())
            .any(|(from, to)| {
                child.is_none_or(|column| column == from)
                    && parent.is_none_or(|column| column == to)
            })
}

/// How to find the rows of `child` whose parent is missing. `NOT EXISTS` also
/// works when the parent table is empty.
fn orphan_query(child: &str, key: &Constraint) -> String {
    use reddb_rql::renderer::render_identifier as name;
    let columns = key.columns.iter();
    let remote = key.ref_columns.iter().flatten();
    let present: Vec<_> = columns
        .clone()
        .map(|column| format!("{} IS NOT NULL", name(column)))
        .collect();
    let same: Vec<_> = columns
        .zip(remote)
        .map(|(column, remote)| format!("p.{} = {}.{}", name(remote), name(child), name(column)))
        .collect();
    format!(
        "Add the parents, or remove these rows with one DELETE. Until then, other changes to \
         this table fail. To find them: SELECT * FROM {} WHERE {} AND NOT EXISTS (SELECT 1 FROM \
         {} AS p WHERE {}). Rows:",
        name(child),
        present.join(" AND "),
        name(key.ref_table.as_deref().unwrap_or_default()),
        same.join(" AND "),
    )
}

impl RedDBRuntime {
    pub(crate) fn participates_in_foreign_key(&self, table: &str) -> bool {
        self.db().has_foreign_keys(Some(table))
    }

    pub(super) fn validate_foreign_key_definition(
        &self,
        contract: &CollectionContract,
        tenant: Option<&str>,
    ) -> RedDBResult<()> {
        let db = self.db();
        let catalog = db.contract_cache_map();
        for key in keys(contract) {
            let child = contract.table_def.as_ref().expect("key belongs to a table");
            let parent_name = key.ref_table.as_deref().ok_or_else(|| {
                RedDBError::Query("foreign key requires a referenced table".into())
            })?;
            let parent = if parent_name == contract.name {
                child
            } else {
                catalog
                    .get(parent_name)
                    .and_then(|c| c.table_def.as_ref())
                    .ok_or_else(|| {
                        RedDBError::Query(format!(
                            "referenced table '{parent_name}' does not exist"
                        ))
                    })?
            };
            let parent_columns = key.ref_columns.as_deref().unwrap_or_default();
            if parent_columns.is_empty()
                || key.columns.len() != parent_columns.len()
                || !parent.constraints.iter().any(|c| {
                    matches!(
                        c.constraint_type,
                        ConstraintType::PrimaryKey | ConstraintType::Unique
                    ) && c.columns == parent_columns
                })
            {
                return Err(RedDBError::Query(format!(
                    "foreign key '{}' requires a matching primary or unique key in '{parent_name}'",
                    key.name
                )));
            }
            for (local, remote) in key.columns.iter().zip(parent_columns) {
                let column_type =
                    |table: &TableDef, col: &str| table.get_column(col).map(|c| c.data_type);
                let local_type = column_type(child, local);
                if local_type.is_none() || local_type != column_type(parent, remote) {
                    return Err(RedDBError::Query(format!(
                        "incompatible columns in foreign key '{}'",
                        key.name
                    )));
                }
                // The key compares the place in the list (B-424).
                let list = |table: &TableDef, column: &str| {
                    table
                        .get_column(column)
                        .map(|column| column.enum_variants.clone())
                        .unwrap_or_default()
                };
                if !super::enum_lists::fit(&list(child, local), &list(parent, remote)) {
                    return Err(RedDBError::Query(format!(
                        "foreign key '{}' connects two ENUM columns with different lists of \
                         values. Give both columns the same list",
                        key.name
                    )));
                }
            }
            if child
                .constraints
                .iter()
                .filter(|other| other.name == key.name)
                .count()
                != 1
            {
                return Err(RedDBError::Query(format!(
                    "duplicate constraint '{}'",
                    key.name
                )));
            }
            // A tenant key must participate in the reference on both sides.
            if let Some(discriminator) = tenant {
                let parent_tenant = if parent_name == contract.name {
                    Some(discriminator.to_owned())
                } else {
                    self.tenant_column(parent_name)
                };
                if !key.columns.iter().zip(parent_columns).any(|(a, b)| {
                    a == discriminator && Some(b.as_str()) == parent_tenant.as_deref()
                }) {
                    return Err(RedDBError::Query(
                        "foreign key must include both tenant discriminators".into(),
                    ));
                }
            } else if self.tenant_column(parent_name).is_some() {
                return Err(RedDBError::Query(
                    "foreign key must include both tenant discriminators".into(),
                ));
            }
            if self.vcs_is_versioned(parent_name)?
                || db.collection_default_ttl_ms(parent_name).is_some()
                || catalog
                    .get(parent_name)
                    .is_some_and(|p| p.retention_duration_ms.is_some())
                || (parent_name == contract.name && contract.default_ttl_ms.is_some())
            {
                return Err(RedDBError::Query(
                    "foreign key requires an unversioned referenced table without expiration"
                        .into(),
                ));
            }
        }
        Ok(())
    }

    /// Whether tenancy on `table` may change to `column`. A reference must stay
    /// inside one tenant, so the referenced table gets tenancy first and loses
    /// it last.
    pub(super) fn check_foreign_key_tenancy(
        &self,
        table: &str,
        column: Option<&str>,
    ) -> RedDBResult<()> {
        if self.tenant_column(table).as_deref() == column {
            return Ok(());
        }
        let db = self.db();
        let tenant = |name: &str| {
            if name == table {
                column.map(str::to_owned)
            } else {
                self.tenant_column(name)
            }
        };
        for contract in db.contract_cache_map().values() {
            for key in keys(contract) {
                let child = contract.name.as_str();
                let parent = key.ref_table.as_deref().unwrap_or_default();
                if child != table && parent != table {
                    continue;
                }
                let (child_tenant, parent_tenant) = (tenant(child), tenant(parent));
                if child_tenant.is_some() && parent_tenant.is_none() {
                    return Err(RedDBError::Query(if child == table {
                        format!(
                            "foreign key '{}' references '{parent}': enable tenancy on '{parent}' first",
                            key.name
                        )
                    } else {
                        format!(
                            "foreign key '{}' of '{child}' references '{table}': disable tenancy on '{child}' first",
                            key.name
                        )
                    }));
                }
                if column.is_some()
                    && !keeps_tenant(key, child_tenant.as_deref(), parent_tenant.as_deref())
                {
                    return Err(RedDBError::Query(format!(
                        "foreign key '{}' of '{child}' must include the tenant column of both tables",
                        key.name
                    )));
                }
            }
        }
        Ok(())
    }

    /// Tables from before `check_foreign_key_tenancy` keep working as they did.
    pub(super) fn warn_about_foreign_key_tenancy(&self) {
        let db = self.db();
        if !db.has_foreign_keys(None) {
            return;
        }
        for contract in db.contract_cache_map().values() {
            for key in keys(contract) {
                let parent = key.ref_table.as_deref().unwrap_or_default();
                let (child_tenant, parent_tenant) = (
                    self.tenant_column(&contract.name),
                    self.tenant_column(parent),
                );
                if (child_tenant.is_some() && parent_tenant.is_none())
                    || !keeps_tenant(key, child_tenant.as_deref(), parent_tenant.as_deref())
                {
                    tracing::warn!(
                        table = %contract.name,
                        foreign_key = %key.name,
                        "foreign key does not include the tenant column of both tables, so a delete can reach rows of another tenant"
                    );
                }
            }
        }
    }

    pub(super) fn refuse_referenced_table_ddl(&self, table: &str) -> RedDBResult<()> {
        if self.db().contract_cache_map().values().any(|contract| {
            contract.name != table
                && keys(contract).any(|key| key.ref_table.as_deref() == Some(table))
        }) {
            return Err(RedDBError::Query(format!(
                "cannot change table '{table}' because a foreign key depends on it"
            )));
        }
        Ok(())
    }

    pub(super) fn column_in_foreign_key(&self, table: &str, column: &str) -> bool {
        self.db().contract_cache_map().values().any(|contract| {
            keys(contract).any(|key| {
                (contract.name == table && key.columns.iter().any(|name| name == column))
                    || (key.ref_table.as_deref() == Some(table)
                        && key.ref_columns.iter().flatten().any(|name| name == column))
            })
        })
    }

    // The caller holds the publication fence until the proposed writes become visible.
    // At COMMIT, validate the writer's versions with a fresh snapshot under the same fence.
    pub(crate) fn validate_foreign_key_changes(
        &self,
        changed: Option<&str>,
        added: &[&UnifiedEntity],
        removed: &[EntityId],
    ) -> RedDBResult<()> {
        let db = self.db();
        if !db.has_foreign_keys(changed) || changed.is_some_and(|t| self.importing_dump(t)) {
            return Ok(());
        }
        self.visit_broken_references(changed, added, removed, |child, key, _| {
            Err(RedDBError::Query(format!(
                "foreign key violation: constraint '{}' on '{child}' references '{}'",
                key.name,
                key.ref_table.as_deref().unwrap_or_default()
            )))
        })
    }

    /// Check every foreign key once, after [`Self::import_dump_row`]. For each
    /// key that doesn't hold, an error says which rows, and how to find them.
    pub fn check_imported_references(&self) -> RedDBResult<()> {
        const NAMED: usize = 20;
        if !self.db().has_foreign_keys(None) {
            return Ok(());
        }
        let mut broken = std::collections::BTreeMap::<(String, String), (usize, String)>::new();
        self.visit_broken_references(None, &[], &[], |child, key, entity| {
            let (count, message) = broken
                .entry((child.to_owned(), key.name.clone()))
                .or_insert_with(|| (0, orphan_query(child, key)));
            *count += 1;
            if *count <= NAMED {
                let row = entity.data.as_row();
                let id = (!key.columns.iter().any(|column| column == "id")).then_some("id");
                let fields: Vec<_> = id
                    .into_iter()
                    .chain(key.columns.iter().map(String::as_str))
                    .filter_map(|name| {
                        let value = row?.get_field(name)?;
                        Some(format!("{name} = {value}"))
                    })
                    .collect();
                message.push_str(&format!(" ({})", fields.join(", ")));
            } else if *count == NAMED + 1 {
                message.push_str(" and more");
            }
            Ok(())
        })?;
        if broken.is_empty() {
            return Ok(());
        }
        let messages: Vec<_> = broken
            .into_iter()
            .map(|((child, key), (count, message))| {
                format!("{count} row(s) of '{child}' have no parent (constraint {key}). {message}")
            })
            .collect();
        Err(RedDBError::Query(messages.join("; ")))
    }

    fn visit_broken_references(
        &self,
        changed: Option<&str>,
        added: &[&UnifiedEntity],
        removed: &[EntityId],
        mut broken: impl FnMut(&str, &Constraint, &UnifiedEntity) -> RedDBResult<()>,
    ) -> RedDBResult<()> {
        let db = self.db();
        let catalog = db.contract_cache_map();
        let relevant = |child: &str, key: &Constraint| {
            changed.is_none() || changed == Some(child) || changed == key.ref_table.as_deref()
        };
        let mut constraints = catalog
            .values()
            .flat_map(|contract| keys(contract).map(move |key| (contract.name.as_str(), key)))
            .filter(|(child, key)| relevant(child, key))
            .peekable();
        if constraints.peek().is_none() {
            return Ok(());
        }
        let (mut context, _retention) = self.native_read_snapshot()?;
        context.snapshot = self.snapshot_manager().fresh_read_snapshot();
        context.own_xids = self.own_transaction_xids();
        let removed: HashSet<_> = removed.iter().copied().collect();
        for (child, key) in constraints {
            let parent = key
                .ref_table
                .as_deref()
                .ok_or_else(|| RedDBError::Query("foreign key missing referenced table".into()))?;
            let parent_columns = key.ref_columns.as_deref().ok_or_else(|| {
                RedDBError::Query("foreign key missing referenced columns".into())
            })?;
            use crate::storage::unified::hash_index::InlineIndexKey;
            let mut parents = HashSet::new();
            let mut memory = self.try_reserve_query_buffer_from_sample(0);
            self.visit_reference_keys(
                parent,
                parent_columns,
                &context,
                changed,
                added,
                &removed,
                |_, bytes| {
                    if !parents.contains(bytes.as_ref()) {
                        if !memory.as_mut().is_some_and(|reservation| {
                            reservation.try_grow(bytes.len().saturating_add(64))
                        }) {
                            return Err(RedDBError::Query(
                                "foreign key validation exceeds query memory budget".into(),
                            ));
                        }
                        parents.insert(match bytes {
                            std::borrow::Cow::Borrowed(key) => InlineIndexKey::from_slice(key),
                            std::borrow::Cow::Owned(key) => InlineIndexKey::from_vec(key),
                        });
                    }
                    Ok(())
                },
            )?;
            self.visit_reference_keys(
                child,
                &key.columns,
                &context,
                changed,
                added,
                &removed,
                |entity, bytes| {
                    if parents.contains(bytes.as_ref()) {
                        return Ok(());
                    }
                    broken(child, key, entity)
                },
            )?;
        }
        Ok(())
    }

    fn visit_reference_keys(
        &self,
        table: &str,
        columns: &[String],
        snapshot: &SnapshotContext,
        changed: Option<&str>,
        added: &[&UnifiedEntity],
        removed: &HashSet<EntityId>,
        mut visit: impl FnMut(&UnifiedEntity, std::borrow::Cow<'_, [u8]>) -> RedDBResult<()>,
    ) -> RedDBResult<()> {
        let store = self.db().store();
        let manager = store
            .get_collection(table)
            .ok_or_else(|| RedDBError::NotFound(format!("table '{table}'")))?;
        let (_memory, max_bytes) = self.reserve_index_scan(&manager)?;
        let mut stack = [0; 16];
        let mut read_key = |entity: &UnifiedEntity| -> RedDBResult<()> {
            if let Some(bytes) = reference_key_bytes(entity, columns, max_bytes, &mut stack)? {
                visit(entity, bytes)?;
            }
            Ok(())
        };
        super::function_budget::try_scan_result(
            |visit| manager.try_for_each_entity(max_bytes, visit),
            |entity| {
                if (changed != Some(table) || !removed.contains(&entity.id))
                    && entity_visibility_check(snapshot, entity)
                {
                    read_key(entity)?;
                }
                Ok(true)
            },
        )?;
        if changed == Some(table) {
            for entity in added {
                read_key(entity)?;
            }
        }
        Ok(())
    }
}

impl RedDBRuntime {
    fn cascades_from(&self, parent: &str) -> bool {
        self.participates_in_foreign_key(parent)
            && self.db().contract_cache_map().values().any(|c| {
                keys(c).any(|key| {
                    key.ref_table.as_deref() == Some(parent)
                        && key.constraint_type == ConstraintType::ForeignKeyOnDeleteCascade
                })
            })
    }

    /// `table` and all tables that can lose rows with one of its rows, sorted.
    pub(super) fn cascade_tables(&self, table: &str) -> std::collections::BTreeSet<String> {
        let mut tables = std::collections::BTreeSet::from([table.to_owned()]);
        if !self.participates_in_foreign_key(table) {
            return tables;
        }
        let db = self.db();
        let catalog = db.contract_cache_map();
        let mut open = vec![table.to_owned()];
        while let Some(parent) = open.pop() {
            for child in catalog.values() {
                let loses_rows = keys(child).any(|key| {
                    key.ref_table.as_ref() == Some(&parent)
                        && key.constraint_type == ConstraintType::ForeignKeyOnDeleteCascade
                });
                if loses_rows && tables.insert(child.name.clone()) {
                    open.push(child.name.clone());
                }
            }
        }
        tables
    }

    pub(super) fn execute_delete_statement(
        &self,
        sql: &str,
        query: &DeleteQuery,
    ) -> RedDBResult<RuntimeQueryResult> {
        if let Some(source) = &query.source {
            return self.execute_joined_delete(sql, query, source);
        }
        let execute =
            || self.with_deferred_store_wal_for_delete(query, || self.execute_delete(sql, query));
        if !self.cascades_from(&query.table) {
            return execute();
        }
        let locks = self.locks_to_change(&query.table);
        let _held = locks.lock();
        let nested = self.current_xid().is_some();
        let mut savepoint = "reddb_internal_fk_delete".to_owned();
        if let Some(context) = self
            .inner
            .transaction_state
            .context(super::execution_context::current_connection_id())
        {
            while context
                .savepoints
                .iter()
                .any(|(name, _)| name == &savepoint)
            {
                savepoint.push('_');
            }
        }
        if nested {
            self.execute_query(&format!("SAVEPOINT {savepoint}"))?;
        } else {
            self.execute_query("BEGIN")?;
        }
        let result = super::row_reservation::undone_on_error(|| {
            let result = execute()?;
            self.validate_foreign_key_changes(None, &[], &[])?;
            Ok(result)
        });
        match (nested, result.is_ok()) {
            (false, true) => self.execute_query("COMMIT")?,
            (false, false) => self.execute_query("ROLLBACK")?,
            (true, true) => self.execute_query(&format!("RELEASE SAVEPOINT {savepoint}"))?,
            (true, false) => {
                self.execute_query(&format!("ROLLBACK TO SAVEPOINT {savepoint}"))?;
                self.execute_query(&format!("RELEASE SAVEPOINT {savepoint}"))?
            }
        };
        result
    }

    /// Compute the transitive closure before publishing any descendant tombstones.
    /// Physical IDs deduplicate cycles and multiple paths to the same child.
    pub(super) fn delete_cascade_dependents(
        &self,
        table: &str,
        roots: &[EntityId],
        suppress_events: bool,
    ) -> RedDBResult<()> {
        if roots.is_empty() || !self.cascades_from(table) {
            return Ok(());
        }
        if self.current_xid().is_none() {
            return Err(RedDBError::Query(
                "cascading delete requires a transaction".into(),
            ));
        }
        let db = self.db();
        let store = db.store();
        let catalog = db.contract_cache_map();
        let (mut snapshot, _retention) = self.native_read_snapshot()?;
        snapshot.snapshot = self.snapshot_manager().fresh_read_snapshot();
        snapshot.own_xids = self.own_transaction_xids();
        let mut pending = std::collections::VecDeque::from([(table.to_owned(), roots.to_vec())]);
        let mut removed = std::collections::BTreeMap::<String, HashSet<EntityId>>::new();
        removed
            .entry(table.to_owned())
            .or_default()
            .extend(roots.iter().copied());
        let mut reservations = Vec::new();
        while let Some((parent, ids)) = pending.pop_front() {
            let parents = store
                .get_collection(&parent)
                .ok_or_else(|| RedDBError::NotFound(parent.clone()))?;
            let (_parent_memory, max_bytes) = self.reserve_index_scan(&parents)?;
            for child in catalog.values() {
                for key in keys(child).filter(|key| {
                    key.ref_table.as_ref() == Some(&parent)
                        && key.constraint_type == ConstraintType::ForeignKeyOnDeleteCascade
                }) {
                    let mut target_keys = HashSet::new();
                    let mut key_memory = Vec::new();
                    for id in &ids {
                        if let Some(entity) = parents.try_get(*id, max_bytes)? {
                            if let Some(key) = reference_key(
                                &entity,
                                key.ref_columns.as_deref().unwrap_or_default(),
                                max_bytes,
                            )? {
                                key_memory.push(
                                    self.try_reserve_query_buffer_from_sample(key.len() + 64)
                                        .ok_or_else(|| {
                                            RedDBError::Query(
                                                "foreign key cascade exceeds query memory budget"
                                                    .into(),
                                            )
                                        })?,
                                );
                                target_keys.insert(key);
                            }
                        }
                    }
                    let children = store
                        .get_collection(&child.name)
                        .ok_or_else(|| RedDBError::NotFound(child.name.clone()))?;
                    let (_child_memory, child_bytes) = self.reserve_index_scan(&children)?;
                    let mut next = Vec::new();
                    let seen = removed.entry(child.name.clone()).or_default();
                    super::function_budget::try_scan_result(
                        |visit| children.try_for_each_entity(child_bytes, visit),
                        |entity| {
                            if entity_visibility_check(&snapshot, entity)
                                && !seen.contains(&entity.id)
                                && reference_key(entity, &key.columns, child_bytes)?
                                    .is_some_and(|k| target_keys.contains(&k))
                            {
                                reservations.push(
                                    self.try_reserve_query_buffer_from_sample(128).ok_or_else(
                                        || {
                                            RedDBError::Query(
                                                "foreign key cascade exceeds query memory budget"
                                                    .into(),
                                            )
                                        },
                                    )?,
                                );
                                seen.insert(entity.id);
                                next.push(entity.id);
                            }
                            Ok(true)
                        },
                    )?;
                    if !next.is_empty() {
                        pending.push_back((child.name.clone(), next));
                    }
                }
            }
        }
        if let Some(parent) = removed.get_mut(table) {
            for id in roots {
                parent.remove(id);
            }
        }
        for (child, ids) in removed {
            if ids.is_empty() {
                continue;
            }
            let mut ids: Vec<_> = ids.into_iter().collect();
            ids.sort_unstable();
            let events = !suppress_events && self.collection_has_delete_subscriptions(&child);
            let affected = self.delete_target_rows(&child, &ids, ids.len(), None, events, None)?;
            if affected != ids.len() as u64 {
                return Err(RedDBError::Query(
                    "concurrent row change during cascading delete".into(),
                ));
            }
        }
        Ok(())
    }
}

fn reference_key_bytes<'a>(
    entity: &'a UnifiedEntity,
    columns: &[String],
    max_bytes: usize,
    stack: &'a mut [u8; 16],
) -> RedDBResult<Option<std::borrow::Cow<'a, [u8]>>> {
    if let [column] = columns {
        let Some(value) = entity.data.as_row().and_then(|row| row.get_field(column)) else {
            return Ok(None);
        };
        if matches!(value, Value::Null) {
            return Ok(None);
        }
        if matches!(
            value,
            Value::Integer(_)
                | Value::BigInt(_)
                | Value::UnsignedInteger(_)
                | Value::Float(_)
                | Value::Boolean(_)
                | Value::Text(_)
                | Value::Uuid(_)
        ) {
            let bytes = super::index_store::value_to_bytes_cow(value, stack);
            if bytes.len() <= max_bytes {
                return Ok(Some(bytes));
            }
        }
    }
    Ok(reference_key(entity, columns, max_bytes)?.map(std::borrow::Cow::Owned))
}

fn reference_key(
    entity: &UnifiedEntity,
    columns: &[String],
    max_bytes: usize,
) -> RedDBResult<Option<Vec<u8>>> {
    let Some(row) = entity.data.as_row() else {
        return Ok(None);
    };
    Ok(super::index_store::bounded_hash_index_key_from(
        columns,
        max_bytes,
        |name| {
            row.get_field(name)
                .filter(|value| !matches!(value, Value::Null))
                .map(std::borrow::Cow::Borrowed)
        },
    )?)
}

#[cfg(test)]
mod tests {
    use crate::api::RedDBOptions;
    use crate::runtime::RedDBRuntime;

    const PARENT: &str = "(id INT, org TEXT, UNIQUE (org, id))";
    const CHILD: &str = "(num INT, org TEXT, parent INT, FOREIGN KEY (org, parent) REFERENCES one (org, id) ON DELETE CASCADE)";

    #[test]
    fn borrowed_foreign_keys_keep_the_bounded_index_encoding() {
        use crate::storage::unified::entity::{EntityData, EntityId, RowData, UnifiedEntity};
        use reddb_types::Value;
        let columns = vec!["parent".to_owned()];
        let mut stack = [0; 16];
        for value in [
            Value::Integer(-42),
            Value::BigInt(i64::MIN),
            Value::UnsignedInteger(u64::MAX),
            Value::Float(-0.0),
            Value::Boolean(true),
            Value::text("olá"),
            Value::text("a foreign key beyond the inline byte limit"),
            Value::Uuid([17; 16]),
            Value::Null,
            Value::Blob(vec![1, 2, 3]),
        ] {
            let borrowed = !matches!(value, Value::Null | Value::Blob(_));
            let mut entity = UnifiedEntity::table_row(EntityId::new(1), "children", 1, vec![]);
            entity.data = EntityData::Row(RowData::with_names(vec![value], columns.clone()));
            let expected = super::reference_key(&entity, &columns, usize::MAX).unwrap();
            let size = expected.as_ref().map_or(0, Vec::len);
            let key = super::reference_key_bytes(&entity, &columns, size, &mut stack).unwrap();
            assert_eq!(key.as_deref(), expected.as_deref());
            assert_eq!(matches!(key, Some(std::borrow::Cow::Borrowed(_))), borrowed);
            if size > 0 {
                let error = super::reference_key_bytes(&entity, &columns, size - 1, &mut stack)
                    .unwrap_err();
                let bounded = super::reference_key(&entity, &columns, size - 1).unwrap_err();
                assert_eq!(error.to_string(), bounded.to_string());
            }
        }
    }

    #[test]
    fn an_earlier_orphan_is_reported_with_one_pass_over_each_table() {
        let runtime = RedDBRuntime::in_memory().unwrap();
        runtime
            .execute_query("CREATE TABLE parents (id INT PRIMARY KEY)")
            .unwrap();
        runtime.execute_query("CREATE TABLE children (id INT PRIMARY KEY, parent INT, FOREIGN KEY (parent) REFERENCES parents (id))").unwrap();
        let values = (1..=16).map(|id| format!("({id})")).collect::<Vec<_>>();
        runtime
            .execute_query(&format!(
                "INSERT INTO parents (id) VALUES {}",
                values.join(", ")
            ))
            .unwrap();
        let reddb_rql::ast::QueryExpr::Insert(row) =
            reddb_rql::parser::parse("INSERT INTO children (id, parent) VALUES (1, 300)")
                .unwrap()
                .query
        else {
            panic!("expected insert")
        };
        runtime.import_dump_row(row, false).unwrap();
        let report = runtime.check_imported_references().unwrap_err().to_string();
        assert!(
            report.contains("1 row(s) of 'children'") && report.contains("(id = 1, parent = 300)"),
            "{report}"
        );
        let insert = "INSERT INTO children (id, parent) VALUES (2, 3)";
        {
            let _budget = crate::runtime::function_budget::Scope::enter(17, 60_000).unwrap();
            let error = runtime.execute_query(insert).expect_err("existing orphan");
            assert!(
                error.to_string().contains("foreign key violation"),
                "{error}"
            );
        }
        runtime
            .execute_query("INSERT INTO parents (id) VALUES (300)")
            .unwrap();
        runtime.execute_query(insert).unwrap();
        runtime.check_imported_references().unwrap();
    }

    #[test]
    fn tenancy_starts_at_the_referenced_table() {
        let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
        let run = |sql: &str| {
            runtime
                .execute_query(sql)
                .map(|_| ())
                .map_err(|error| error.to_string())
        };
        run(&format!("CREATE TABLE one {PARENT}")).unwrap();
        run(&format!("CREATE TABLE two {CHILD}")).unwrap();
        let error = run("ALTER TABLE two ENABLE TENANCY ON (org)").unwrap_err();
        assert!(error.contains("enable tenancy on 'one' first"), "{error}");
        assert_eq!(runtime.tenant_column("two"), None);
        run("ALTER TABLE one ENABLE TENANCY ON (org)").unwrap();
        run("ALTER TABLE two ENABLE TENANCY ON (org)").unwrap();
        run("ALTER TABLE two ENABLE TENANCY ON (org)").unwrap();
        let error = run("ALTER TABLE one DISABLE TENANCY").unwrap_err();
        assert!(error.contains("disable tenancy on 'two' first"), "{error}");
        assert_eq!(runtime.tenant_column("one").as_deref(), Some("org"));
        run("ALTER TABLE two DISABLE TENANCY").unwrap();
        run("ALTER TABLE one DISABLE TENANCY").unwrap();
    }

    #[test]
    fn a_foreign_key_includes_the_tenant() {
        let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
        let run = |sql: &str| runtime.execute_query(sql).map(|_| ());
        run("CREATE TABLE one (id INT PRIMARY KEY, org TEXT)").unwrap();
        run("CREATE TABLE two (num INT, org TEXT, parent INT, FOREIGN KEY (parent) REFERENCES one (id) ON DELETE CASCADE)").unwrap();
        run("CREATE TABLE nested (id INT PRIMARY KEY, org TEXT, up INT, FOREIGN KEY (up) REFERENCES nested (id) ON DELETE CASCADE)").unwrap();
        run("CREATE TABLE forest (id INT, org TEXT, up INT, UNIQUE (org, id), FOREIGN KEY (org, up) REFERENCES forest (org, id) ON DELETE CASCADE)").unwrap();
        for table in ["one", "two", "nested"] {
            run(&format!("ALTER TABLE {table} ENABLE TENANCY ON (org)")).expect_err(table);
            assert_eq!(runtime.tenant_column(table), None, "{table}");
        }
        run("ALTER TABLE forest ENABLE TENANCY ON (org)").unwrap();
    }

    #[test]
    fn tables_that_have_tenancy_already_still_open() {
        let directory = tempfile::tempdir().expect("directory");
        let options = RedDBOptions::persistent(directory.path().join("old.rdb"));
        {
            let runtime = RedDBRuntime::with_options(options.clone()).expect("runtime");
            for sql in [
                "CREATE TABLE one (id INT PRIMARY KEY, org TEXT)",
                "CREATE TABLE two (num INT, org TEXT, parent INT, FOREIGN KEY (parent) REFERENCES one (id) ON DELETE CASCADE)",
                "INSERT INTO one (id, org) VALUES (1, 'acme')",
                "INSERT INTO two (num, org, parent) VALUES (1, 'acme', 1)",
            ] {
                runtime.execute_query(sql).expect(sql);
            }
            for table in ["one", "two"] {
                runtime
                    .db()
                    .store()
                    .try_set_config_tree(
                        &format!("tenant_tables.{table}.column"),
                        &crate::json!("org"),
                    )
                    .expect("marker");
            }
            runtime.checkpoint().expect("checkpoint");
        }
        let runtime = RedDBRuntime::with_options(options).expect("open again");
        for table in ["one", "two"] {
            assert_eq!(runtime.tenant_column(table).as_deref(), Some("org"));
            runtime
                .execute_query(&format!("ALTER TABLE {table} ENABLE TENANCY ON (org)"))
                .expect("no change");
        }
        runtime
            .execute_query("DELETE FROM one WHERE id = 1")
            .expect("DELETE");
        for table in ["two", "one"] {
            runtime
                .execute_query(&format!("ALTER TABLE {table} DISABLE TENANCY"))
                .expect("DISABLE");
        }
    }
}
