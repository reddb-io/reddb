//! Tenant-table registry and rehydration.
//!
//! Extracted verbatim from `impl_core.rs` (impl_core slice 9/10, issue #1630).
//! Houses tenant-table rehydration (`rehydrate_tenant_tables`,
//! `rehydrate_materialized_view_descriptors`, `rehydrate_declared_column_schemas`),
//! registration (`register_tenant_table`, `ensure_tenant_index`, `drop_tenant_index`,
//! `tenant_column`, `unregister_tenant_table`), and planner-stat maintenance
//! (`refresh_table_planner_stats`, `note_table_write`).
use super::*;

impl RedDBRuntime {
    pub(super) fn forget_dropped_table_rls(&self, table: &str) -> RedDBResult<()> {
        let store = self.inner.db.snapshot().store();
        super::drop_column::forget_dropped_columns(&store, table)?;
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
                .store(tables.len(), std::sync::atomic::Ordering::Release);
        }
        Ok(())
    }

    // Keep the independent gate even after the last policy is revoked.
    pub(super) fn require_application_rls_policy(&self, table: &str) -> RedDBResult<()> {
        self.db().store().try_set_config_tree(
            &format!("rls.required.{table}"),
            &crate::serde_json::Value::Bool(true),
        )?;
        self.inner.rls_requires_policy.write().insert(table.into());
        Ok(())
    }

    /// Restore access boundaries before serving requests, including cold config rows.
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
                            .store(tables.len(), std::sync::atomic::Ordering::Release);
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
            return Err(RedDBError::Internal(format!(
                "invalid row security marker: {key}"
            )));
        }
        let tables = self.inner.rls_requires_policy.read().clone();
        for table in tables {
            self.restore_rls_definitions(&table)?;
        }
        Ok(())
    }

    /// Replay every persisted `MaterializedViewDescriptor` from the
    /// `red.materialized_view.definitions` system collection (issue #593
    /// slice 9a). For each descriptor, re-parse the original SQL,
    /// extract the `QueryExpr::CreateView` it produced, and populate
    /// the in-memory registries (`inner.views` and
    /// `inner.materialized_views`) directly — no write paths run, so
    /// rehydrate does not re-persist what it just read.
    ///
    /// The regular views come after them, from their own place.
    ///
    /// Malformed rows (missing `name`/`source_sql`, parse errors) are
    /// skipped with a `SchemaCorruption` operator event so a single
    /// bad entry does not block startup.
    pub(crate) fn rehydrate_materialized_view_descriptors(&self) -> RedDBResult<()> {
        let store = self.inner.db.snapshot().store();
        let descriptors = crate::runtime::continuous_materialized_view::load_all(store.as_ref())?;
        for descriptor in descriptors {
            match self.load_materialized_view(&descriptor) {
                Err(RedDBError::Query(detail)) => {
                    crate::telemetry::operator_event::OperatorEvent::SchemaCorruption {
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
        // A rehydrated view shape may differ from any plans the cache
        // bootstrapped before this method ran — flush to be safe.
        self.invalidate_plan_cache();
        Ok(())
    }

    /// Put a stored view definition in the in-memory registries. One that
    /// cannot be used is a `Query` error.
    pub(super) fn load_materialized_view(
        &self,
        descriptor: &crate::runtime::continuous_materialized_view::MaterializedViewDescriptor,
    ) -> RedDBResult<()> {
        // One with an unknown function from an earlier version still loads.
        let (parsed, _) =
            reddb_rql::parser::parse_stored(&descriptor.source_sql).map_err(|err| {
                RedDBError::Query(format!(
                    "failed to re-parse materialized-view source for {}: {err}",
                    descriptor.name
                ))
            })?;
        let reddb_rql::ast::QueryExpr::CreateView(create) = parsed.query else {
            return Err(RedDBError::Query(format!(
                "materialized-view source for {} did not re-parse as CREATE VIEW",
                descriptor.name
            )));
        };
        // Populate in-memory view registry.
        let view_name = create.name.clone();
        self.inner
            .views
            .write()
            .insert(view_name.clone(), Arc::new(create));
        // Materialized cache slot (data empty until next REFRESH).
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
        self.inner.materialized_views.write().register(def);
        self.note_altered_view(&view_name);
        self.ensure_materialized_view_backing(&view_name)
            .map_err(|err| {
                RedDBError::Query(format!(
                    "failed to rehydrate backing collection for materialized view {view_name}: {err}"
                ))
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
                // Printed: this runs before the server has set up its log.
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

    /// Register a table as tenant-scoped (Phase 2.5.4). Installs the
    /// in-memory column mapping, the implicit RLS policy, and enables
    /// row-level security on the table. Idempotent — re-registering
    /// the same `(table, column)` replaces the prior auto-policy.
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

        // Build the policy: col = CURRENT_TENANT()
        // Uses CompareExpr so the comparison happens at runtime against
        // the thread-local tenant value read by the CURRENT_TENANT
        // scalar. Spans are synthetic — there's no source location for
        // an auto-generated policy.
        let lhs = Expr::Column {
            field: FieldRef::TableColumn {
                table: table.to_string(),
                column,
            },
            span: Span::synthetic(),
        };
        let rhs = Expr::FunctionCall {
            name: "CURRENT_TENANT".to_string(),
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
            name: "__tenant_iso".to_string(),
            table: table.to_string(),
            action: None, // None = ALL actions (SELECT/INSERT/UPDATE/DELETE)
            role: None,   // None = every role
            using: Box::new(policy_filter),
            // Auto-tenancy defaults to Table targets. Collections of
            // other kinds (graph / vector / queue / timeseries) that
            // opt in via `ALTER ... ENABLE TENANCY` should use the
            // matching kind — but for now we keep the auto-policy
            // kind-agnostic so the evaluator can apply it to any
            // entity living in the collection.
            target_kind: reddb_rql::ast::PolicyTargetKind::Table,
        };

        // Replace any prior auto-policy for this table (column rename).
        self.inner.rls_policies.write().insert(
            (table.to_string(), "__tenant_iso".to_string()),
            Arc::new(policy),
        );
        {
            let mut tables = self.inner.rls_enabled_tables.write();
            tables.insert(table.to_string());
            self.inner
                .rls_enabled_count
                .store(tables.len(), std::sync::atomic::Ordering::Release);
        }
    }

    /// Auto-create the hash index that backs the tenant-iso RLS predicate.
    /// Skipped when:
    ///   * the column is dotted (nested path — flat secondary indices
    ///     don't cover those today; RLS still works via the policy)
    ///   * `__tenant_idx_{table}` already exists (idempotent on rehydrate)
    ///   * the user already registered an index whose first column matches
    ///     (avoids redundant duplicates of a user-defined composite)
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
        if registry
            .iter()
            .any(|idx| idx.columns.first() == Some(column) && idx.name != index_name)
        {
            return;
        }

        let store = self.inner.db.snapshot().store();
        let Some(manager) = store.get_collection(table) else {
            return;
        };
        let entities = manager.query_all(|_| true);
        let entity_fields: Vec<(
            crate::storage::unified::EntityId,
            Vec<(String, reddb_types::Value)>,
        )> = entities
            .iter()
            .map(|e| {
                let fields = match &e.data {
                    crate::storage::EntityData::Row(row) => {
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
                    crate::storage::EntityData::Node(node) => node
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
            });
        self.invalidate_plan_cache();
    }

    /// Auto-create a unique hash index backing a table's declared `PRIMARY KEY`.
    /// Skipped when:
    ///   * `pk_columns` is empty or contains dotted nested paths
    ///   * `__pk_idx_{table}` already exists (idempotent on rehydrate)
    ///   * an existing hash/btree index already covers the exact same column set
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
            matches!(
                idx.method,
                super::index_store::IndexMethodKind::Hash
                    | super::index_store::IndexMethodKind::BTree
            ) && idx.columns.len() == pk_columns.len()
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
        let entity_fields: Vec<(
            crate::storage::unified::EntityId,
            Vec<(String, reddb_types::Value)>,
        )> = entities
            .iter()
            .map(|e| {
                let fields = match &e.data {
                    crate::storage::EntityData::Row(row) => row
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
                // HASH postings retain superseded committed MVCC versions;
                // snapshot-aware runtime admission enforces logical UNIQUE.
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

    /// Rehydrate auto-generated primary-key unique indexes for declared tables
    /// on runtime open.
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

    /// Drop the auto-generated tenant index, if one exists. Called from
    /// `unregister_tenant_table` so DISABLE TENANCY / DROP TABLE clean up.
    pub(super) fn drop_tenant_index(&self, table: &str) {
        let topology_lock = self.inner.index_store.collection_topology_lock(table);
        let _topology_guard = topology_lock.write();
        let index_name = format!("__tenant_idx_{table}");
        self.inner.index_store.drop_index(&index_name, table);
    }

    /// Retrieve the tenant column for a table, if any (Phase 2.5.4).
    /// Used by the INSERT auto-fill path to know which column to
    /// populate with `current_tenant()` when the user didn't name it.
    pub fn tenant_column(&self, table: &str) -> Option<String> {
        self.inner.tenant_tables.read().get(table).cloned()
    }

    /// Remove a table's tenant registration (Phase 2.5.4). Called by
    /// DROP TABLE / ALTER TABLE DISABLE TENANCY. Removes the auto-policy
    /// but leaves any user-installed explicit policies intact.
    pub fn unregister_tenant_table(&self, table: &str) {
        self.inner.tenant_tables.write().remove(table);
        self.inner
            .rls_policies
            .write()
            .remove(&(table.to_string(), "__tenant_iso".to_string()));
        self.drop_tenant_index(table);
        // Only clear RLS enablement if no other policies remain.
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
                .store(tables.len(), std::sync::atomic::Ordering::Release);
        }
    }

    pub(crate) fn refresh_table_planner_stats(&self, table: &str) {
        // Never analyze `red.query.stats_catalog` or `red.cache.blob_l2`:
        // `stats_catalog` writes advance the result-cache epoch marker inside
        // `red.cache.blob_l2`, so analyzing either internal table creates an
        // infinite self-referential stats <-> epoch loop on every VACUUM FULL.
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
            // The older statistics are better than those of a part of the rows.
            Err(error) => tracing::warn!(%error, table, "table statistics are not refreshed"),
        }
        self.invalidate_plan_cache();
    }

    pub(crate) fn note_table_write(&self, table: &str) {
        self.note_table_write_with_ranges(table, false);
    }

    pub(super) fn note_table_write_with_ranges(&self, table: &str, native_row_update: bool) {
        super::row_reservation::statement_has_changed();
        // Skip the write lock when the table is already marked
        // dirty. With single-row UPDATEs in a loop this used to
        // grab the planner_dirty_tables write lock N times even
        // though the first call already flipped the flag.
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
