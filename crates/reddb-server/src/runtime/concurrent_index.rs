use super::index_store::{IndexMethodKind, IndexStore, RegisteredIndex};
use super::mvcc::current_connection_id;
use super::*;
use crate::storage::{EntityData, EntityId, UnifiedEntity};
use std::collections::{HashMap, HashSet};

fn projected_fields(row: &UnifiedEntity, columns: &[String]) -> Vec<(String, Value)> {
    let EntityData::Row(data) = &row.data else {
        return Vec::new();
    };
    columns
        .iter()
        .filter_map(|name| {
            data.get_field(name)
                .map(|value| (name.clone(), value.clone()))
        })
        .collect()
}

impl RedDBRuntime {
    pub(super) fn create_concurrent_btree(
        &self,
        sql: &str,
        query: &CreateIndexQuery,
    ) -> RedDBResult<RuntimeQueryResult> {
        crate::bail_if!(
            self.connection_in_transaction(current_connection_id()),
            RedDBError::query("CREATE INDEX CONCURRENTLY cannot run inside a transaction block")
        );
        let table = &query.table;
        let live = self.index_store_ref();
        let topology = live.collection_topology_lock(table);
        let guard = topology.write();
        let store = self.inner.db.snapshot().store();
        let manager = store
            .get_collection(table)
            .ok_or_else(|| crate::err!(NotFound, "table '{table}' not found"))?;
        let exists = || {
            live.list_indices(table)
                .iter()
                .any(|idx| idx.name == query.name)
        };
        let existing_result = || {
            if query.if_not_exists {
                Ok(RuntimeQueryResult::ok_message(
                    sql.into(),
                    &format!("index '{}' already exists; skipped", query.name),
                    "create",
                ))
            } else {
                Err(crate::err!(Query, "index '{}' already exists", query.name))
            }
        };
        if exists() {
            return existing_result();
        }
        let contract = self.db().collection_contract_arc(table);
        let unsupported = || {
            RedDBError::query("CREATE INDEX CONCURRENTLY supports only non-unique BTREE indexes on declared table columns")
        };
        let definition = contract
            .as_ref()
            .and_then(|c| c.table_def.as_ref())
            .ok_or_else(unsupported)?;
        crate::bail_if!(
            query.unique
                || query.method != IndexMethod::BTree
                || query.columns.iter().any(|c| c.contains('.')),
            unsupported()
        );
        if let Some(missing) = query
            .columns
            .iter()
            .find(|c| !definition.columns.iter().any(|d| d.name == **c))
        {
            crate::bail!(Query, "column '{missing}' does not exist");
        }
        let compiled_predicate = match (&query.predicate, &query.predicate_sql) {
            (Some(expr), raw_opt) => {
                let raw_sql = match raw_opt {
                    Some(raw) => raw.clone(),
                    None => super::partial_index::render_predicate_expr_sql(expr.as_ref())?,
                };
                let pred = super::partial_index::CompiledIndexPredicate::compile_from_expr(
                    expr.as_ref(),
                    &raw_sql,
                    table,
                    contract.as_deref(),
                )?;
                if let Some(contract) = contract.as_deref() {
                    for col in pred.columns.iter() {
                        crate::bail_if!(col.contains('.'), unsupported());
                        crate::bail_if!(
                            contract.declared_columns.iter().any(|d| {
                                d.name.eq_ignore_ascii_case(col)
                                    && d.generated.as_ref().is_some_and(|e| e.is_virtual())
                            }),
                            Query,
                            "virtual generated column '{col}' cannot be referenced in a partial index predicate; use STORED instead"
                        );
                        crate::bail_if!(
                            !definition.columns.iter().any(|d| d.name == *col),
                            Query,
                            "column '{col}' does not exist"
                        );
                    }
                }
                Some(std::sync::Arc::new(pred))
            }
            (None, _) => None,
        };
        let mut projection_columns = query.columns.clone();
        if let Some(pred) = &compiled_predicate {
            for col in pred.columns.iter() {
                if !projection_columns.iter().any(|c| c == col) {
                    projection_columns.push(col.clone());
                }
            }
        }
        let revisions = manager.checkpoint_revisions();
        let base = manager.backing_source();
        let removed: HashSet<_> = manager.backing_removed_rows().into_iter().collect();
        drop(guard);
        let budget_error =
            || RedDBError::invalid_op("concurrent index build exceeds the shared memory budget");
        let (mut workspace, read_limit) = self.reserve_index_scan(&manager)?;
        let prepared = IndexStore::new();
        let descriptor = RegisteredIndex {
            name: query.name.clone(),
            collection: table.clone(),
            columns: query.columns.clone(),
            method: IndexMethodKind::BTree,
            unique: false,
            predicate: compiled_predicate.clone(),
        };
        prepared.bind_uuid_columns(table, &self.db());
        prepared
            .create_index_with_predicate(
                &query.name,
                table,
                &query.columns,
                descriptor.method,
                false,
                compiled_predicate.as_deref(),
                &[],
            )
            .map_err(RedDBError::Internal)?;
        prepared.register(descriptor.clone());
        let mut ids = Vec::new();
        let mut admitted = true;
        manager.for_each_entity(|row| {
            admitted = workspace.try_grow(2 * std::mem::size_of::<EntityId>());
            if admitted {
                ids.push(row.id);
            }
            admitted
        });
        crate::bail_if!(!admitted, budget_error());
        let mut indexed = HashMap::new();
        let mut backfill = |id| -> RedDBResult<()> {
            if indexed.contains_key(&id) {
                return Ok(());
            }
            if let Some(row) = manager.try_get(id, read_limit)? {
                let fields = projected_fields(&row, &projection_columns);
                let bytes = super::memory_admission::estimate_index_growth(
                    std::slice::from_ref(&fields),
                    &query.columns,
                );
                crate::bail_if!(
                    !workspace.try_grow((bytes as usize).saturating_mul(4)),
                    budget_error()
                );
                prepared
                    .index_entity_insert(table, id, &fields)
                    .map_err(RedDBError::Internal)?;
                indexed.insert(id, fields);
                #[cfg(test)]
                if indexed.len() == 1 {
                    let hook = live.before_build.lock().clone();
                    if let Some(hook) = hook {
                        hook();
                    }
                }
            }
            Ok(())
        };
        for id in ids {
            backfill(id)?;
        }
        if let Some(source) = &base {
            let mut cursor = source.cursor()?;
            while let Some(id) = cursor.peek_id()? {
                backfill(id)?;
                cursor.skip_record()?;
            }
        }
        let _guard = topology.write();
        let retry = || {
            RedDBError::query("table changed beyond the retained mutation history; retry CREATE INDEX CONCURRENTLY")
        };
        crate::bail_if!(
            !store
                .get_collection(table)
                .is_some_and(|current| Arc::ptr_eq(&current, &manager)),
            retry()
        );
        if exists() {
            return existing_result();
        }
        let current_contract = self.db().collection_contract_arc(table);
        crate::bail_if!(
            current_contract.as_ref().and_then(|c| c.table_def.as_ref()) != Some(definition),
            retry()
        );
        if query.columns.len() == 1 {
            let equality_name = descriptor.hash_lookup_name();
            crate::bail_if!(
                live.hash
                    .list_indices(table)
                    .iter()
                    .any(|name| name == equality_name.as_ref()),
                Query,
                "index backing '{equality_name}' already exists"
            );
        }
        match (base.as_ref(), manager.backing_source()) {
            (Some(old), Some(current)) if Arc::ptr_eq(old, &current) => {}
            (None, None) => {}
            _ => return Err(retry()),
        }
        let mut changed: HashSet<_> = manager
            .checkpoint_mutations_since(&revisions)
            .ok_or_else(retry)?
            .into_iter()
            .collect();
        let now_removed: HashSet<_> = manager.backing_removed_rows().into_iter().collect();
        changed.extend(removed.symmetric_difference(&now_removed).copied());
        for id in changed {
            if let Some(old) = indexed.remove(&id) {
                prepared
                    .index_entity_delete(table, id, &old)
                    .map_err(RedDBError::Internal)?;
            }
            if let Some(row) = manager.try_get(id, read_limit)? {
                let fields = projected_fields(&row, &projection_columns);
                let bytes = super::memory_admission::estimate_index_growth(
                    std::slice::from_ref(&fields),
                    &query.columns,
                );
                crate::bail_if!(
                    !workspace.try_grow((bytes as usize).saturating_mul(4)),
                    budget_error()
                );
                prepared
                    .index_entity_insert(table, id, &fields)
                    .map_err(RedDBError::Internal)?;
            }
        }
        self.append_runtime_index_descriptor(&descriptor)?;
        live.bind_uuid_columns(table, &self.db());
        self.snapshot_manager().index_built(table);
        live.publish_concurrent_btree(table, prepared);
        self.invalidate_plan_cache();
        self.schema_vocabulary_apply(super::schema_vocabulary::DdlEvent::CreateIndex {
            collection: table.clone(),
            index: query.name.clone(),
            columns: query.columns.clone(),
        });
        Ok(RuntimeQueryResult::ok_message(
            sql.into(),
            &format!("index '{}' created", query.name),
            "create",
        ))
    }
}
