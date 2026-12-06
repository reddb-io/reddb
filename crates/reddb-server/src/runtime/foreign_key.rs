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
        .filter(|key| key.constraint_type == ConstraintType::ForeignKey)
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
                let column_type = |table: &TableDef, col: &str| {
                    table.get_column(col).map(|c| c.data_type.clone())
                };
                let local_type = column_type(child, local);
                if local_type.is_none() || local_type != column_type(parent, remote) {
                    return Err(RedDBError::Query(format!(
                        "incompatible columns in foreign key '{}'",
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
            {
                return Err(RedDBError::Query(
                    "foreign key requires an unversioned referenced table without expiration"
                        .into(),
                ));
            }
        }
        Ok(())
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
        if !db.has_foreign_keys(changed) {
            return Ok(());
        }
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
            let mut parents = HashSet::new();
            let mut reservations = Vec::new();
            self.visit_reference_keys(
                parent,
                parent_columns,
                &context,
                changed,
                added,
                &removed,
                |bytes| {
                    if !parents.contains(&bytes) {
                        reservations.push(
                            self.try_reserve_query_buffer_from_sample(
                                bytes.len().saturating_add(64),
                            )
                            .ok_or_else(|| {
                                RedDBError::Query(
                                    "foreign key validation exceeds query memory budget".into(),
                                )
                            })?,
                        );
                        parents.insert(bytes);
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
                |bytes| {
                    if parents.contains(&bytes) {
                        return Ok(());
                    }
                    Err(RedDBError::Query(format!(
                        "foreign key violation: constraint '{}' on '{child}' references '{parent}'",
                        key.name
                    )))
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
        mut visit: impl FnMut(Vec<u8>) -> RedDBResult<()>,
    ) -> RedDBResult<()> {
        let store = self.db().store();
        let manager = store
            .get_collection(table)
            .ok_or_else(|| RedDBError::NotFound(format!("table '{table}'")))?;
        let (_memory, max_bytes) = self.reserve_index_scan(&manager)?;
        let mut read_key = |entity: &UnifiedEntity| -> RedDBResult<()> {
            if let Some(row) = entity.data.as_row() {
                let key =
                    super::index_store::bounded_hash_index_key_from(columns, max_bytes, |name| {
                        row.get_field(name)
                            .filter(|value| !matches!(value, Value::Null))
                            .map(std::borrow::Cow::Borrowed)
                    })?;
                if let Some(key) = key {
                    visit(key)?;
                }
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
