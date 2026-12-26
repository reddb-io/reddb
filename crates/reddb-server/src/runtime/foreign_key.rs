//! Immediate MATCH SIMPLE / NO ACTION foreign keys for declared SQL tables.
use super::*;
use crate::physical::CollectionContract;
use reddb_engine::transaction::read::{entity_visibility_check, SnapshotContext};
use reddb_types::{Constraint, ConstraintType, TableDef};
use std::collections::HashSet;

mod touched;
pub(super) use touched::TouchedKeys;

#[cfg(test)]
thread_local! {
    /// Rows that the checks of this thread have read to find keys.
    static ROWS_READ: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    /// Runs once, when this thread reaches the point.
    static PAUSE: std::cell::Cell<Option<(PausePoint, Box<dyn FnOnce()>)>> =
        const { std::cell::Cell::new(None) };
}

#[cfg(test)]
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum PausePoint {
    QueryEntered,
    /// A statement knows whether foreign keys refer to its table, and has
    /// changed nothing yet.
    Decided,
    /// No foreign key has refused the change of a statement, because none
    /// refers to its table. The change is not visible yet.
    Unreferenced,
    /// `COMMIT` has taken the keys that its transaction kept.
    Taken,
    /// `COMMIT` has begun and doesn't hold the publication fence yet.
    BeforeFence,
    /// The keys are checked and the fence is still held.
    Checked,
}

#[cfg(test)]
fn pause_at_next(point: PausePoint, then: impl FnOnce() + 'static) {
    PAUSE.set(Some((point, Box::new(then))));
}

#[cfg(test)]
pub(super) fn reached(point: PausePoint) {
    match PAUSE.take() {
        Some((wanted, then)) if wanted == point => then(),
        other => PAUSE.set(other),
    }
}

fn row_read() {
    #[cfg(test)]
    ROWS_READ.with(|count| count.set(count.get() + 1));
}

/// The other tables that a new table refers to.
pub(super) fn parents_of(
    table: &reddb_rql::ast::CreateTableQuery,
) -> std::collections::BTreeSet<String> {
    let parents = table.foreign_keys.iter();
    parents
        .filter_map(|key| key.ref_table.clone())
        .filter(|parent| *parent != table.name)
        .collect()
}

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
        "Add the parents, or remove these rows. To find them: SELECT * FROM {} WHERE {} AND \
         NOT EXISTS (SELECT 1 FROM {} AS p WHERE {}). Rows:",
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

    /// Check every foreign key once, after [`Self::import_dump_row`]. For each
    /// key that doesn't hold, an error says which rows, and how to find them.
    pub fn check_imported_references(&self) -> RedDBResult<()> {
        const NAMED: usize = 20;
        if !self.db().has_foreign_keys(None) {
            return Ok(());
        }
        let mut broken = std::collections::BTreeMap::<(String, String), (usize, String)>::new();
        self.visit_broken_references(None, |child, key, entity| {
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

    /// Every child without its parent, of all foreign keys or of one, by child
    /// table and name. Reads both tables.
    fn visit_broken_references(
        &self,
        only: Option<(&str, &str)>,
        mut broken: impl FnMut(&str, &Constraint, &UnifiedEntity) -> RedDBResult<()>,
    ) -> RedDBResult<()> {
        let catalog = self.db().contract_cache_map();
        let mut constraints = catalog
            .values()
            .flat_map(|contract| keys(contract).map(move |key| (contract.name.as_str(), key)))
            .filter(|(child, key)| only.is_none_or(|only| only == (*child, key.name.as_str())))
            .peekable();
        if constraints.peek().is_none() {
            return Ok(());
        }
        let (view, _retention) = self.reference_view()?;
        for (child, key) in constraints {
            let parent = key
                .ref_table
                .as_deref()
                .ok_or_else(|| RedDBError::Query("foreign key missing referenced table".into()))?;
            let parent_columns = key.ref_columns.as_deref().ok_or_else(|| {
                RedDBError::Query("foreign key missing referenced columns".into())
            })?;
            let mut parents = HashSet::new();
            let mut reservations = Vec::new();
            self.visit_reference_keys(parent, parent_columns, &view, |_, bytes| {
                if !parents.contains(&bytes) {
                    reservations.push(
                        self.try_reserve_query_buffer_from_sample(bytes.len().saturating_add(64))
                            .ok_or_else(|| {
                                RedDBError::Query(
                                    "foreign key validation exceeds query memory budget".into(),
                                )
                            })?,
                    );
                    parents.insert(bytes);
                }
                Ok(())
            })?;
            self.visit_reference_keys(child, &key.columns, &view, |entity, bytes| {
                if parents.contains(&bytes) {
                    return Ok(());
                }
                broken(child, key, entity)
            })?;
        }
        Ok(())
    }

    fn visit_reference_keys(
        &self,
        table: &str,
        columns: &[String],
        view: &SnapshotContext,
        mut visit: impl FnMut(&UnifiedEntity, Vec<u8>) -> RedDBResult<()>,
    ) -> RedDBResult<()> {
        let store = self.db().store();
        let manager = store
            .get_collection(table)
            .ok_or_else(|| RedDBError::NotFound(format!("table '{table}'")))?;
        let (_memory, max_bytes) = self.reserve_index_scan(&manager)?;
        super::function_budget::try_scan_result(
            |visit| manager.try_for_each_entity(max_bytes, visit),
            |entity| {
                row_read();
                if entity_visibility_check(view, entity) {
                    if let Some(key) = reference_key(entity, columns, max_bytes)? {
                        visit(entity, key)?;
                    }
                }
                Ok(true)
            },
        )?;
        Ok(())
    }
}

impl RedDBRuntime {
    /// Give each key that the new table `child` refers to an index, unless it
    /// has one, as a `PRIMARY KEY` does. Without it every new child reads the
    /// parents. The index isn't UNIQUE: the constraint of the parent already
    /// refuses duplicates.
    ///
    /// The table is there already. So a parent that gets no index is no error,
    /// and one can still be created by hand. In a transaction none is created.
    pub(super) fn index_referenced_keys(&self, child: &str) {
        if self.current_xid().is_some() {
            return;
        }
        let Some(contract) = self.db().collection_contract_arc(child) else {
            return;
        };
        for key in keys(&contract) {
            let (Some(parent), Some(columns)) = (&key.ref_table, &key.ref_columns) else {
                continue;
            };
            if self.index_of_key(parent, columns).is_some() {
                continue;
            }
            let index = reddb_rql::ast::CreateIndexQuery {
                concurrently: false,
                name: format!("__key_idx_{parent}_{}", columns.join("_")),
                table: parent.clone(),
                columns: columns.clone(),
                keyword_columns: Vec::new(),
                method: reddb_rql::ast::IndexMethod::Hash,
                unique: false,
                if_not_exists: true,
            };
            if let Err(error) = self.create_admitted_index("", &index, false) {
                tracing::warn!(
                    table = %parent,
                    foreign_key = %key.name,
                    %error,
                    "no index for a referenced key: each change reads the table"
                );
            }
        }
    }

    /// An index that finds rows by the whole key `columns`.
    fn index_of_key(
        &self,
        table: &str,
        columns: &[String],
    ) -> Option<super::index_store::RegisteredIndex> {
        use super::index_store::IndexMethodKind;
        let indexes = self.index_store_ref().list_indices(table);
        indexes.into_iter().find(|index| {
            let has_keys = match index.method {
                IndexMethodKind::Hash => true,
                IndexMethodKind::BTree => index.unique,
                _ => false,
            };
            has_keys
                && index.columns.len() == columns.len()
                && columns.iter().all(|column| index.columns.contains(column))
        })
    }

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
        // The rows that go with a parent can be parents themselves. The keys of
        // this statement are checked here, those of the transaction by COMMIT.
        let connection_id = super::execution_context::current_connection_id();
        let earlier = self.take_touched_keys(connection_id);
        let result = super::row_reservation::undone_on_error(|| {
            let result = execute()?;
            let touched = self.take_touched_keys(connection_id);
            if let Some(touched) = &touched {
                self.check_touched_keys(touched)?;
            }
            self.return_touched_keys(connection_id, touched);
            Ok(result)
        });
        self.return_touched_keys(connection_id, earlier);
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
        let catalog = self.db().contract_cache_map();
        let (view, _retention) = self.reference_view()?;
        let mut pending = std::collections::VecDeque::from([(table.to_owned(), roots.to_vec())]);
        let mut removed = std::collections::BTreeMap::<String, HashSet<EntityId>>::new();
        removed
            .entry(table.to_owned())
            .or_default()
            .extend(roots.iter().copied());
        let mut reservations = Vec::new();
        while let Some((parent, ids)) = pending.pop_front() {
            for child in catalog.values() {
                for key in keys(child).filter(|key| {
                    key.ref_table.as_ref() == Some(&parent)
                        && key.constraint_type == ConstraintType::ForeignKeyOnDeleteCascade
                }) {
                    let (wanted, _memory) = self.keys_of_rows(
                        &parent,
                        &ids,
                        key.ref_columns.as_deref().unwrap_or_default(),
                    )?;
                    let mut next = Vec::new();
                    let seen = removed.entry(child.name.clone()).or_default();
                    self.visit_rows_with_keys(
                        &child.name,
                        &key.columns,
                        &wanted,
                        &view,
                        |entity, _| {
                            if !seen.contains(&entity.id) {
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
            self.keep_keys_of_removed(&child, &ids)?;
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
mod races;
#[cfg(test)]
mod reads;
#[cfg(test)]
mod rules;

#[cfg(test)]
mod tests {
    use crate::api::RedDBOptions;
    use crate::runtime::RedDBRuntime;

    const PARENT: &str = "(id INT, org TEXT, UNIQUE (org, id))";
    const CHILD: &str = "(num INT, org TEXT, parent INT, FOREIGN KEY (org, parent) REFERENCES one (org, id) ON DELETE CASCADE)";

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
