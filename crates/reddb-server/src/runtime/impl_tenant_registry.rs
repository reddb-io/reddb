use super::*;
use crate::runtime::continuous_materialized_view::MaterializedViewDescriptor;
use crate::storage::unified::EntityId;
use crate::storage::EntityData;
use crate::telemetry::operator_event::OperatorEvent;
use std::sync::atomic::Ordering;

impl RedDBRuntime {
    pub(super) fn forget_dropped_table_rls(&self, table: &str) -> RedDBResult<()> {
        let store = self.inner.db.snapshot().store();
        if self.tenant_column(table).is_some() {
            store.try_set_config_tree(
                &format!("tenant_tables.{table}.column"),
                &crate::json!(null),
            )?;
        }
        if self.inner.rls_requires_policy.read().contains(table) {
            store.try_set_config_tree(&format!("rls.enabled.{table}"), &crate::json!(null))?;
            store.try_set_config_tree(&format!("rls.required.{table}"), &crate::json!(null))?;
        }
        self.inner.tenant_tables.write().remove(table);
        self.inner
            .rls_policies
            .write()
            .retain(|(name, _), _| name != table);
        self.inner.rls_requires_policy.write().remove(table);
        {
            let mut tables = self.inner.rls_enabled_tables.write();
            tables.remove(table);
            self.inner
                .rls_enabled_count
                .store(tables.len(), Ordering::Release);
        }
        Ok(())
    }
    pub(super) fn require_application_rls_policy(&self, table: &str) -> RedDBResult<()> {
        self.db().store().try_set_config_tree(
            &format!("rls.required.{table}"),
            &crate::serde_json::Value::Bool(true),
        )?;
        self.inner.rls_requires_policy.write().insert(table.into());
        Ok(())
    }
    pub(crate) fn rehydrate_tenant_tables(&self) -> RedDBResult<()> {
        use reddb_types::Value;
        let store = self.inner.db.snapshot().store();
        let Some(manager) = store.get_collection("red.config") else {
            return Ok(());
        };
        let mut markers = std::collections::BTreeMap::new();
        manager.try_for_each_entity(usize::MAX, |entity| {
            let Some(row) = entity.data.as_row() else {
                return true;
            };
            let Some(Value::Text(key)) = row.get_field("key") else {
                return true;
            };
            if key.starts_with("tenant_tables.")
                || key.starts_with("rls.enabled.")
                || key.starts_with("rls.required.")
                || key.starts_with("durability.collection.")
            {
                let marker = markers.entry(key.clone()).or_insert((0, None));
                if entity.id.raw() >= marker.0 {
                    *marker = (entity.id.raw(), row.get_field("value").cloned());
                }
            }
            true
        })?;
        for (key, (_, value)) in markers {
            if matches!(value, Some(Value::Null)) {
                continue;
            }
            if let Some(table) = key
                .strip_prefix("tenant_tables.")
                .and_then(|s| s.strip_suffix(".column"))
            {
                if let Some(Value::Text(column)) = value {
                    self.register_tenant_table(table, &column);
                    continue;
                }
            } else if let Some(table) = key.strip_prefix("rls.enabled.") {
                if matches!(value, Some(Value::Boolean(true))) {
                    {
                        let mut tables = self.inner.rls_enabled_tables.write();
                        tables.insert(table.into());
                        self.inner
                            .rls_enabled_count
                            .store(tables.len(), Ordering::Release);
                    }
                    self.inner.rls_requires_policy.write().insert(table.into());
                    continue;
                }
            } else if let Some(table) = key.strip_prefix("rls.required.") {
                if matches!(value, Some(Value::Boolean(true))) {
                    self.inner.rls_requires_policy.write().insert(table.into());
                    continue;
                }
            } else if let Some(table) = key.strip_prefix("durability.collection.") {
                if let Some(Value::Text(spec)) = value {
                    if let Some((crate::api::DurabilityMode::Async, window_ms)) =
                        crate::api::DurabilityMode::parse_spec(&spec)
                    {
                        store.set_collection_async_window_ms(
                            table,
                            Some(window_ms.unwrap_or(1_000)),
                        );
                        continue;
                    }
                }
            }
            crate::bail!(Internal, "invalid row security marker: {key}");
        }
        let tables = self.inner.rls_requires_policy.read().clone();
        for table in tables {
            self.restore_rls_definitions(&table)?;
        }
        Ok(())
    }
    pub(crate) fn rehydrate_materialized_view_descriptors(&self) -> RedDBResult<()> {
        let store = self.inner.db.snapshot().store();
        let descriptors = crate::runtime::continuous_materialized_view::load_all(store.as_ref())?;
        for descriptor in descriptors {
            match self.load_materialized_view(&descriptor) {
                Err(RedDBError::Query(detail)) => {
                    OperatorEvent::SchemaCorruption {
                        collection:
                            crate::runtime::continuous_materialized_view::CATALOG_COLLECTION
                                .to_string(),
                        detail,
                    }
                    .emit_global();
                }
                loaded => loaded?,
            }
        }
        self.load_saved_views();
        self.invalidate_plan_cache();
        Ok(())
    }
    pub(super) fn load_materialized_view(
        &self,
        descriptor: &MaterializedViewDescriptor,
    ) -> RedDBResult<()> {
        let (parsed, _) =
            reddb_rql::parser::parse_stored(&descriptor.source_sql).map_err(|err| {
                crate::err!(
                    Query,
                    "failed to re-parse materialized-view source for {}: {err}",
                    descriptor.name
                )
            })?;
        let reddb_rql::ast::QueryExpr::CreateView(create) = parsed.query else {
            crate::bail!(
                Query,
                "materialized-view source for {} did not re-parse as CREATE VIEW",
                descriptor.name
            );
        };
        let view_name = create.name.clone();
        self.inner
            .views
            .write()
            .insert(view_name.clone(), Arc::new(create));
        use crate::storage::cache::result::{MaterializedViewDef, RefreshPolicy};
        let refresh = match descriptor.refresh_every_ms {
            Some(ms) => RefreshPolicy::Periodic(std::time::Duration::from_millis(ms)),
            None => RefreshPolicy::Manual,
        };
        let def = MaterializedViewDef {
            name: view_name.clone(),
            query: format!("<parsed view {}>", view_name),
            dependencies: descriptor.source_collections.clone(),
            refresh,
            retention_duration_ms: descriptor.retention_duration_ms,
        };
        self.register_materialized_view(def);
        self.note_altered_view(&view_name);
        self.ensure_materialized_view_backing(&view_name)
            .map_err(|err| {
                crate::err!(Query, "failed to rehydrate backing collection for materialized view {view_name}: {err}")
            })
    }
    pub(crate) fn rehydrate_declared_column_schemas(&self) {
        let store = self.inner.db.snapshot().store();
        for contract in self.inner.db.snapshot().collection_contracts() {
            let columns: Vec<String> = contract
                .declared_columns
                .iter()
                .map(|column| column.name.clone())
                .collect();
            let Some(manager) = store.get_collection(&contract.name) else {
                continue;
            };
            manager.set_column_schema_if_empty(columns.clone());
            let unnamed = manager.name_positional_rows(&columns);
            if unnamed > 0 {
                eprintln!(
                    "warning: {unnamed} rows of {} from an old version have no column names and \
                     stay without them, so queries can miss them or read the wrong column; check \
                     these rows and insert them again with column names",
                    contract.name
                );
            }
            manager.compact_recovered_rows();
        }
    }
    pub(crate) fn rehydrate_fts_indexes(&self) -> RedDBResult<()> {
        let store = self.inner.db.snapshot().store();
        if store.config().resident_memory_bytes_max.is_none() {
            return Ok(());
        }
        store
            .sync_all_fts_secondary_indices()
            .map_err(|err| RedDBError::Internal(err.to_string()))?;
        let ctx = store.context_index();
        for collection in ctx.enabled_collections() {
            if !store.has_published_fts_index(&collection) {
                ctx.set_collection_disk_backed(&collection, false);
                continue;
            }
            let Some(manager) = store.get_collection(&collection) else {
                continue;
            };
            if !manager.has_backing() {
                continue;
            }
            ctx.set_collection_disk_backed(&collection, true);
            for removed_id in manager.backing_removed_rows() {
                ctx.retire_entity_for_overlay(removed_id);
            }
            let mut live_hot: Vec<UnifiedEntity> = Vec::new();
            let mut dead_hot: Vec<EntityId> = Vec::new();
            manager.for_each_entity(|entity| {
                let deleted = entity.xmax != 0 && self.xid_is_committed(entity.xmax);
                let aborted_insert = entity.xmin != 0 && !self.xid_is_committed(entity.xmin);
                if deleted || aborted_insert {
                    dead_hot.push(entity.id);
                } else {
                    live_hot.push(entity.clone());
                }
                true
            });
            for id in dead_hot {
                ctx.retire_entity_for_overlay(id);
            }
            if !live_hot.is_empty() {
                ctx.index_entities(&collection, live_hot.iter());
            }
        }
        Ok(())
    }
    pub fn register_tenant_table(&self, table: &str, column: &str) {
        self.install_tenant_policy(table, column);
        self.ensure_tenant_index(table, column);
    }
    pub(crate) fn install_tenant_policy(&self, table: &str, column: &str) {
        use reddb_rql::ast::{CompareOp, CreatePolicyQuery, Expr, FieldRef, Filter, Span};
        let column = self.tenant_column_name(table, column);
        self.inner
            .tenant_tables
            .write()
            .insert(table.to_string(), column.clone());
        let lhs = Expr::Column {
            field: FieldRef::TableColumn {
                table: table.to_string(),
                column,
            },
            span: Span::synthetic(),
        };
        let rhs = Expr::FunctionCall {
            name: "CURRENT_TENANT".into(),
            args: Vec::new(),
            span: Span::synthetic(),
        };
        let policy_filter = Filter::CompareExpr {
            lhs,
            op: CompareOp::Eq,
            rhs,
        };
        let policy = CreatePolicyQuery {
            source_sql: None,
            name: "__tenant_iso".into(),
            table: table.to_string(),
            action: None,
            role: None,
            using: Box::new(policy_filter),
            target_kind: reddb_rql::ast::PolicyTargetKind::Table,
        };
        self.inner.rls_policies.write().insert(
            (table.to_string(), "__tenant_iso".to_string()),
            Arc::new(policy),
        );
        {
            let mut tables = self.inner.rls_enabled_tables.write();
            tables.insert(table.to_string());
            self.inner
                .rls_enabled_count
                .store(tables.len(), Ordering::Release);
        }
    }
    pub(crate) fn ensure_tenant_index(&self, table: &str, column: &str) {
        if column.contains('.') {
            return;
        }
        let column = &self.tenant_column_name(table, column);
        let topology_lock = self.inner.index_store.collection_topology_lock(table);
        let _topology_guard = topology_lock.write();
        let index_name = format!("__tenant_idx_{table}");
        let registry = self.inner.index_store.list_indices(table);
        if let Some(index) = registry.iter().find(|idx| idx.name == index_name) {
            if index.columns.first() == Some(column) {
                return;
            }
            self.inner.index_store.drop_index(&index_name, table);
        }
        if registry.iter().any(|idx| {
            !idx.is_partial() && idx.columns.first() == Some(column) && idx.name != index_name
        }) {
            return;
        }
        let store = self.inner.db.snapshot().store();
        let Some(manager) = store.get_collection(table) else {
            return;
        };
        let entities = manager.query_all(|_| true);
        let entity_fields: Vec<(EntityId, Vec<(String, reddb_types::Value)>)> = entities
            .iter()
            .map(|e| {
                let fields = match &e.data {
                    EntityData::Row(row) => {
                        if let Some(ref named) = row.named {
                            named.iter().map(|(k, v)| (k.clone(), v.clone())).collect()
                        } else if let Some(ref schema) = row.schema {
                            schema
                                .iter()
                                .zip(row.columns.iter())
                                .map(|(k, v)| (k.clone(), v.clone()))
                                .collect()
                        } else {
                            Vec::new()
                        }
                    }
                    EntityData::Node(node) => node
                        .properties
                        .iter()
                        .map(|(k, v)| (k.clone(), v.clone()))
                        .collect(),
                    _ => Vec::new(),
                };
                (e.id, fields)
            })
            .collect();
        let columns = vec![column.to_string()];
        self.snapshot_manager().index_built(table);
        if self
            .inner
            .index_store
            .create_index(
                &index_name,
                table,
                &columns,
                super::index_store::IndexMethodKind::Hash,
                false,
                &entity_fields,
            )
            .is_err()
        {
            return;
        }
        self.inner
            .index_store
            .register(super::index_store::RegisteredIndex {
                name: index_name,
                collection: table.to_string(),
                columns,
                method: super::index_store::IndexMethodKind::Hash,
                unique: false,
                predicate: None,
            });
        self.invalidate_plan_cache();
    }
    pub(crate) fn ensure_primary_key_index(&self, table: &str, pk_columns: &[String]) {
        self.ensure_primary_key_index_inner(table, pk_columns, true);
    }
    fn ensure_primary_key_index_inner(&self, table: &str, pk_columns: &[String], persist: bool) {
        if pk_columns.is_empty() || pk_columns.iter().any(|c| c.contains('.')) {
            return;
        }
        let topology_lock = self.inner.index_store.collection_topology_lock(table);
        let topology_guard = topology_lock.write();
        let index_name = format!("__pk_idx_{table}");
        let registry = self.inner.index_store.list_indices(table);
        if registry.iter().any(|idx| idx.name == index_name) {
            return;
        }
        if registry.iter().any(|idx| {
            !idx.is_partial()
                && matches!(
                    idx.method,
                    super::index_store::IndexMethodKind::Hash
                        | super::index_store::IndexMethodKind::BTree
                )
                && idx.columns.len() == pk_columns.len()
                && idx
                    .columns
                    .iter()
                    .zip(pk_columns.iter())
                    .all(|(a, b)| a.eq_ignore_ascii_case(b))
        }) {
            return;
        }
        let store = self.inner.db.snapshot().store();
        let Some(manager) = store.get_collection(table) else {
            return;
        };
        if manager.has_backing() && store.config().resident_memory_bytes_max.is_some() {
            return;
        }
        let entities = manager.query_all(|_| true);
        let entity_fields: Vec<(EntityId, Vec<(String, reddb_types::Value)>)> = entities
            .iter()
            .map(|e| {
                let fields = match &e.data {
                    EntityData::Row(row) => row
                        .iter_fields()
                        .map(|(k, v)| (k.to_string(), v.clone()))
                        .collect(),
                    _ => Vec::new(),
                };
                (e.id, fields)
            })
            .collect();
        let columns = pk_columns.to_vec();
        self.inner.index_store.bind_uuid_columns(table, &self.db());
        self.snapshot_manager().index_built(table);
        if self
            .inner
            .index_store
            .create_index(
                &index_name,
                table,
                &columns,
                super::index_store::IndexMethodKind::Hash,
                false,
                &entity_fields,
            )
            .is_err()
        {
            return;
        }
        let descriptor = super::index_store::RegisteredIndex {
            name: index_name.clone(),
            collection: table.to_string(),
            columns,
            method: super::index_store::IndexMethodKind::Hash,
            unique: true,
            predicate: None,
        };
        self.inner.index_store.register(descriptor.clone());
        drop(topology_guard);
        if persist && self.persist_runtime_index_descriptor(descriptor).is_err() {
            let _guard = topology_lock.write();
            self.inner.index_store.drop_index(&index_name, table);
            return;
        }
        self.invalidate_plan_cache();
    }
    pub(crate) fn rehydrate_primary_key_indexes(&self) {
        let contracts = self.inner.db.snapshot().collection_contracts();
        for contract in contracts {
            if contract.declared_model != crate::catalog::CollectionModel::TABLE {
                continue;
            }
            let Some(table_def) = &contract.table_def else {
                continue;
            };
            if table_def.primary_key.is_empty() {
                continue;
            }
            self.ensure_primary_key_index_inner(&contract.name, &table_def.primary_key, false);
        }
    }
    pub(super) fn drop_tenant_index(&self, table: &str) {
        let topology_lock = self.inner.index_store.collection_topology_lock(table);
        let _topology_guard = topology_lock.write();
        let index_name = format!("__tenant_idx_{table}");
        self.inner.index_store.drop_index(&index_name, table);
    }
    pub fn tenant_column(&self, table: &str) -> Option<String> {
        self.inner.tenant_tables.read().get(table).cloned()
    }
    pub fn unregister_tenant_table(&self, table: &str) {
        self.inner.tenant_tables.write().remove(table);
        self.inner
            .rls_policies
            .write()
            .remove(&(table.to_string(), "__tenant_iso".to_string()));
        self.drop_tenant_index(table);
        let has_other_policies = self
            .inner
            .rls_policies
            .read()
            .keys()
            .any(|(t, _)| t == table);
        if !has_other_policies && !self.inner.rls_requires_policy.read().contains(table) {
            let mut tables = self.inner.rls_enabled_tables.write();
            tables.remove(table);
            self.inner
                .rls_enabled_count
                .store(tables.len(), Ordering::Release);
        }
    }
    pub(crate) fn refresh_table_planner_stats(&self, table: &str) {
        if table == crate::storage::query::planner::stats_catalog::STATS_COLLECTION
            || table == crate::storage::cache::blob::INTERNAL_L2_COLLECTION
        {
            return;
        }
        let store = self.inner.db.snapshot().store();
        match crate::storage::query::planner::stats_catalog::analyze_collection(
            store.as_ref(),
            table,
        ) {
            Ok(Some(stats)) => crate::storage::query::planner::stats_catalog::persist_table_stats(
                store.as_ref(),
                &stats,
            ),
            Ok(None) => crate::storage::query::planner::stats_catalog::clear_table_stats(
                store.as_ref(),
                table,
            ),
            Err(error) => tracing::warn!(%error, table, "table statistics are not refreshed"),
        }
        self.invalidate_plan_cache();
    }
    pub(crate) fn note_table_write(&self, table: &str) {
        self.note_table_write_with_ranges(table, false);
    }
    pub(super) fn note_table_write_with_ranges(&self, table: &str, native_row_update: bool) {
        super::row_reservation::statement_has_changed();
        let already_dirty = self.inner.planner_dirty_tables.read().contains(table);
        if !already_dirty {
            self.inner
                .planner_dirty_tables
                .write()
                .insert(table.to_string());
        }
        self.invalidate_result_cache_after_table_write(table, native_row_update);
    }
}
