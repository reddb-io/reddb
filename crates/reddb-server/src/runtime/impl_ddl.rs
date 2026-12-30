//! DDL execution: CREATE TABLE, DROP TABLE, ALTER TABLE via SQL AST
//!
//! Translates DDL statements into collection-level operations on the
//! underlying `UnifiedStore`.  RedDB uses a flexible schema-on-read
//! model, so column definitions are advisory metadata rather than
//! rigid constraints.

use super::*;
use crate::catalog::CollectionModel;
use crate::replication::cdc::ChangeOperation;
use crate::runtime::audit_log::{AuditAuthSource, AuditEvent, AuditFieldEscaper, Outcome};
use crate::runtime::ddl::polymorphic_resolver;
use reddb_engine::catalog::ddl::declared_column_contract_from_ddl;
use reddb_rql::analyzer::analyze_create_table;
use reddb_rql::ast::CreateColumnDef;
use reddb_rql::ast::{
    CreateVcsRefQuery, DropForkQuery, DropVcsRefQuery, ForkStoreQuery, VcsRefKind,
};
use reddb_types::encoding::hex;
use std::collections::{BTreeSet, HashMap, HashSet};

fn vault_master_key_ref(collection: &str) -> String {
    format!("red.vault.{collection}.master_key")
}

/// Largest declared vector dimension.
const MAX_VECTOR_DIMENSION: usize = 65_536;
/// Maximum partition columns accepted on a `CREATE VECTOR ... PARTITION BY (...)` collection.
const MAX_VECTOR_PARTITION_COLUMNS: usize = 32;

fn validate_vector_partition_by(columns: &[String]) -> RedDBResult<()> {
    if columns.len() > MAX_VECTOR_PARTITION_COLUMNS {
        return Err(RedDBError::Query(format!(
            "VECTOR PARTITION BY supports at most {MAX_VECTOR_PARTITION_COLUMNS} columns, got {}",
            columns.len()
        )));
    }
    let mut seen: Vec<&str> = Vec::with_capacity(columns.len());
    for col in columns {
        if col.trim().is_empty() {
            return Err(RedDBError::Query(
                "VECTOR PARTITION BY column name must not be empty".to_string(),
            ));
        }
        if seen
            .iter()
            .any(|existing| existing.eq_ignore_ascii_case(col))
        {
            return Err(RedDBError::Query(format!(
                "duplicate column '{col}' in VECTOR PARTITION BY"
            )));
        }
        seen.push(col.as_str());
    }
    Ok(())
}

impl RedDBRuntime {
    fn validate_create_table_prechecks(&self, query: &CreateTableQuery) -> RedDBResult<()> {
        self.check_write(crate::runtime::write_gate::WriteKind::Ddl)?;
        if is_system_schema_name(&query.name) {
            return Err(RedDBError::Query("system schema is read-only".to_string()));
        }
        analyze_create_table(query).map_err(|err| RedDBError::Query(err.to_string()))?;
        // Reject an AI policy that wires a provider/model to a modality it
        // cannot serve — fail at DDL time, before the collection exists,
        // using the capability matrix from #1269.
        if let Some(policy) = &query.ai_policy {
            validate_ai_policy_modalities(policy)?;
        }
        crate::reserved_fields::ensure_no_reserved_public_item_fields(
            query
                .columns
                .iter()
                .map(|column| column.name.as_str())
                .filter(|name| !crate::reserved_fields::is_sql_timestamp_column(name)),
            &format!("table '{}'", query.name),
        )?;
        Ok(())
    }

    fn validate_create_keyed_collection_prechecks(
        &self,
        query: &CreateTableQuery,
    ) -> RedDBResult<()> {
        if query.columns.iter().any(|column| {
            column.generated.is_some() || column.check.is_some() || column.identity.is_some()
        }) {
            return Err(RedDBError::Query(
                "schema expressions currently require TABLE collections".to_string(),
            ));
        }
        if !query.foreign_keys.is_empty() {
            return Err(RedDBError::Query(
                "foreign keys require a declared SQL table".into(),
            ));
        }
        self.check_write(crate::runtime::write_gate::WriteKind::Ddl)?;
        if is_system_schema_name(&query.name) {
            return Err(RedDBError::Query("system schema is read-only".to_string()));
        }
        Ok(())
    }

    /// Short-circuit `CREATE TABLE IF NOT EXISTS` (and keyed collection forms)
    /// when the collection already exists, avoiding exclusive DDL / publication
    /// locks on busy tables.
    ///
    /// Callers must hold at least `Resource::Catalog (IntentShared)` so a
    /// concurrent mutating DDL cannot expose a half-created collection.
    pub(super) fn try_noop_create_table_if_not_exists(
        &self,
        raw_query: &str,
        query: &CreateTableQuery,
    ) -> RedDBResult<Option<RuntimeQueryResult>> {
        if query.temporary || !query.if_not_exists {
            return Ok(None);
        }
        if query.collection_model != CollectionModel::TABLE {
            self.validate_create_keyed_collection_prechecks(query)?;
            let store = self.inner.db.snapshot().store();
            if store.get_collection(&query.name).is_some() {
                let label = polymorphic_resolver::model_name(query.collection_model);
                return Ok(Some(RuntimeQueryResult::ok_message(
                    raw_query.to_string(),
                    &format!("{label} '{}' already exists", query.name),
                    "create",
                )));
            }
            return Ok(None);
        }
        self.validate_create_table_prechecks(query)?;
        let store = self.inner.db.snapshot().store();
        if store.get_collection(&query.name).is_some() {
            return Ok(Some(RuntimeQueryResult::ok_message(
                raw_query.to_string(),
                &format!("table '{}' already exists", query.name),
                "create",
            )));
        }
        Ok(None)
    }

    /// Short-circuit `CREATE [UNIQUE] INDEX [CONCURRENTLY] IF NOT EXISTS` when
    /// both the target table and the named index already exist, avoiding
    /// exclusive DDL / topology locks on busy tables.
    ///
    /// Callers must hold at least `Resource::Catalog (IntentShared)` so a
    /// concurrent `CREATE INDEX` / `DROP INDEX` / `DROP TABLE` cannot race.
    pub(super) fn try_noop_create_index_if_not_exists(
        &self,
        raw_query: &str,
        query: &CreateIndexQuery,
    ) -> RedDBResult<Option<RuntimeQueryResult>> {
        if !query.if_not_exists {
            return Ok(None);
        }
        self.check_write(crate::runtime::write_gate::WriteKind::Ddl)?;
        self.check_legacy_uuid_writable(&query.table)?;
        if query.concurrently
            && self.connection_in_transaction(crate::runtime::mvcc::current_connection_id())
        {
            return Err(RedDBError::Query(
                "CREATE INDEX CONCURRENTLY cannot run inside a transaction block".into(),
            ));
        }
        if self.current_xid().is_some() {
            return Err(RedDBError::InvalidOperation(
                "CREATE INDEX is not supported inside an explicit transaction".to_string(),
            ));
        }
        let store = self.inner.db.snapshot().store();
        if store.get_collection(&query.table).is_none() {
            return Ok(None);
        }
        let exists = self
            .inner
            .index_store
            .list_indices(&query.table)
            .iter()
            .any(|index| index.name == query.name);
        if !exists {
            return Ok(None);
        }
        let msg = if query.concurrently {
            format!("index '{}' already exists; skipped", query.name)
        } else {
            format!(
                "index '{}' already exists on '{}'; skipped",
                query.name, query.table
            )
        };
        Ok(Some(RuntimeQueryResult::ok_message(
            raw_query.to_string(),
            &msg,
            "create",
        )))
    }

    /// Execute CREATE TABLE
    ///
    /// Creates a new collection in the store.  Column definitions are
    /// recorded for introspection but do not enforce rigid schema
    /// constraints.
    pub fn execute_create_table(
        &self,
        raw_query: &str,
        query: &CreateTableQuery,
    ) -> RedDBResult<RuntimeQueryResult> {
        if query.temporary {
            return Err(RedDBError::Query(
                "temporary tables require a PostgreSQL session".to_string(),
            ));
        }
        let mut renamed = std::borrow::Cow::Borrowed(query);
        if let Some(column) = &query.tenant_by {
            let declared = query.columns.iter().map(|column| column.name.as_str());
            let name = super::keyword_columns::declared_tenant_column(declared, column);
            if name != *column {
                renamed.to_mut().tenant_by = Some(name);
            }
        }
        let query = &*renamed;
        if query.collection_model.is_ledger() && query.default_ttl_ms.is_some() {
            return Err(RedDBError::InvalidOperation(format!(
                "ledger collection '{}' does not allow TTL because deleting a block breaks the hash chain",
                query.name
            )));
        }
        if !query.collection_model.is_table() {
            self.validate_create_keyed_collection_prechecks(query)?;
            return self.execute_create_keyed_collection(raw_query, query);
        }
        let parsed_durability = match query.durability.as_deref() {
            Some(spec) => {
                let (mode, window_ms) =
                    crate::api::DurabilityMode::parse_spec(spec).ok_or_else(|| {
                        RedDBError::Query(format!(
                            "invalid durability policy '{spec}': expected strict, sync, async, everysec, or async_window(<ms>)"
                        ))
                    })?;
                Some((spec.to_string(), mode, window_ms))
            }
            None => None,
        };
        self.validate_create_table_prechecks(query)?;
        let store = self.inner.db.snapshot().store();
        // Check if the collection already exists.
        let publication = store.vault_publication_lock.lock();
        let exists = store.get_collection(&query.name).is_some();
        if exists {
            if query.if_not_exists {
                return Ok(RuntimeQueryResult::ok_message(
                    raw_query.to_string(),
                    &format!("table '{}' already exists", query.name),
                    "create",
                ));
            }
            return Err(RedDBError::Query(format!(
                "table '{}' already exists",
                query.name
            )));
        }
        self.refuse_name_of_a_view(&query.name)?;

        // Build and validate the contract before mutating storage so invalid
        // SQL types / duplicate columns do not leave partial side effects.
        let mut contract = collection_contract_from_create_table(query)?;
        if let Some(table) = &mut contract.table_def {
            for column in &mut table.columns {
                if column.metadata.contains_key("identity_generation") {
                    column.metadata.insert(
                        "identity_sequence".into(),
                        crate::crypto::uuid::Uuid::new_v4().to_string(),
                    );
                }
            }
        }
        self.validate_foreign_key_definition(&contract, query.tenant_by.as_deref())?;
        crate::application::collection_contract_enforcer::validate_contract_expressions(&contract)?;
        validate_event_subscriptions(self, &query.name, &contract.subscriptions)?;
        if !query.foreign_keys.is_empty() {
            self.db()
                .fence_contract_capabilities(reddb_file::file_format::FILE_CAPABILITY_FOREIGN_KEYS)
                .map_err(|error| RedDBError::Internal(error.to_string()))?;
        }
        let replicate_table_ddl = self.primary_replication().is_some();
        let replicated_tenant_column = query.tenant_by.as_ref().filter(|_| replicate_table_ddl);
        let partition = query.partition_by.as_ref().map(|spec| {
            let kind = match spec.kind {
                reddb_rql::ast::PartitionKind::Range => "range",
                reddb_rql::ast::PartitionKind::List => "list",
                reddb_rql::ast::PartitionKind::Hash => "hash",
            };
            (kind, &spec.column)
        });
        if !replicate_table_ddl {
            // Make tenancy durable and visible before publishing the collection.
            if let Some(column) = &query.tenant_by {
                store.try_set_config_tree(
                    &format!("tenant_tables.{}.column", query.name),
                    &crate::serde_json::Value::String(column.clone()),
                )?;
                self.install_tenant_policy(&query.name, column);
            }
            store
                .create_collection(&query.name)
                .map_err(|err| RedDBError::Internal(err.to_string()))?;
        }
        for subscription in &contract.subscriptions {
            ensure_event_target(self, subscription)?;
        }
        let pk_columns = contract
            .table_def
            .as_ref()
            .map(|table| table.primary_key.clone())
            .unwrap_or_default();
        let owner = crate::runtime::tenant_of_new_collection(&query.name);
        if let Some(column) = replicated_tenant_column {
            self.create_replicated_tenant_table(
                contract,
                crate::replication::logical::CatalogCreateOptions {
                    owner,
                    tenant_column: Some(column.clone()),
                    partition: partition.map(|(kind, column)| (kind.into(), column.clone())),
                    default_ttl_ms: query.default_ttl_ms,
                },
            )?;
        } else if replicate_table_ddl {
            self.create_replicated_table(
                contract,
                crate::replication::logical::CatalogCreateOptions {
                    owner,
                    tenant_column: None,
                    partition: partition.map(|(kind, column)| (kind.into(), column.clone())),
                    default_ttl_ms: query.default_ttl_ms,
                },
            )?;
        } else {
            if let Some(default_ttl_ms) = query.default_ttl_ms {
                self.inner
                    .db
                    .snapshot()
                    .set_collection_default_ttl_ms(&query.name, default_ttl_ms);
            }
            self.inner
                .db
                .snapshot()
                .save_collection_contract(contract)
                .map_err(|err| RedDBError::Internal(err.to_string()))?;
            self.inner
                .db
                .snapshot()
                .persist_metadata()
                .map_err(|err| RedDBError::Internal(err.to_string()))?;
        }
        if let Some(saved_contract) = self.inner.db.snapshot().collection_contract(&query.name) {
            self.sync_table_masking_from_contract(&saved_contract);
        }
        if let Some((spec, mode, window_ms)) = parsed_durability {
            if matches!(mode, crate::api::DurabilityMode::Async) {
                let effective_ms = window_ms.unwrap_or(1_000);
                store.try_set_config_tree(
                    &format!("durability.collection.{}", query.name),
                    &crate::serde_json::Value::String(spec),
                )?;
                store.set_collection_async_window_ms(&query.name, Some(effective_ms));
                self.definition_changed(&query.name);
            }
        }
        drop(publication);
        self.refresh_table_planner_stats(&query.name);
        self.invalidate_result_cache();
        // Issue #120 — feed the create into the schema-vocabulary
        // reverse index so AskPipeline (#121) sees this collection.
        let columns: Vec<String> = query.columns.iter().map(|col| col.name.clone()).collect();
        self.schema_vocabulary_apply(
            crate::runtime::schema_vocabulary::DdlEvent::CreateCollection {
                collection: query.name.clone(),
                columns,
                type_tags: Vec::new(),
                description: query.description.clone(),
            },
        );
        self.schema_vocabulary_sync_descriptions(&query.name);
        // Partition metadata (Phase 2.2 PG parity).
        //
        // When the CREATE TABLE carries a `PARTITION BY RANGE|LIST|HASH (col)`
        // clause, stamp the partition config into `red.config` under
        // `partition.{table}.{by,column}`. Children are registered separately
        // via `ALTER TABLE parent ATTACH PARTITION child ...`.
        if let Some((kind, column)) = partition.filter(|_| !replicate_table_ddl) {
            store.set_config_tree(
                &format!("partition.{}.by", query.name),
                &crate::serde_json::Value::String(kind.to_string()),
            );
            store.set_config_tree(
                &format!("partition.{}.column", query.name),
                &crate::serde_json::Value::String(column.clone()),
            );
        }

        if !pk_columns.is_empty() {
            self.ensure_primary_key_index(&query.name, &pk_columns);
        }

        if let Some(column) = &query.tenant_by {
            self.ensure_tenant_index(&query.name, column);
        }

        let ttl_suffix = query
            .default_ttl_ms
            .map(|ttl_ms| format!(" with default TTL {}ms", ttl_ms))
            .unwrap_or_default();

        let tenant_suffix = query
            .tenant_by
            .as_ref()
            .map(|col| format!(" (tenant-scoped by {col})"))
            .unwrap_or_default();

        Ok(RuntimeQueryResult::ok_message(
            raw_query.to_string(),
            &format!(
                "table '{}' created{}{}",
                query.name, ttl_suffix, tenant_suffix
            ),
            "create",
        ))
    }

    fn execute_create_keyed_collection(
        &self,
        raw_query: &str,
        query: &CreateTableQuery,
    ) -> RedDBResult<RuntimeQueryResult> {
        self.check_write(crate::runtime::write_gate::WriteKind::Ddl)?;
        if is_system_schema_name(&query.name) {
            return Err(RedDBError::Query("system schema is read-only".to_string()));
        }
        let store = self.inner.db.snapshot().store();
        let replicate_kv =
            query.collection_model == CollectionModel::KV && self.primary_replication().is_some();
        let metrics = query.collection_model == CollectionModel::METRICS;
        let _publication = (replicate_kv || metrics).then(|| store.vault_publication_lock.lock());
        let label = polymorphic_resolver::model_name(query.collection_model);
        if store.get_collection(&query.name).is_some() {
            if query.if_not_exists {
                return Ok(RuntimeQueryResult::ok_message(
                    raw_query.to_string(),
                    &format!("{label} '{}' already exists", query.name),
                    "create",
                ));
            }
            return Err(RedDBError::Query(format!(
                "{label} '{}' already exists",
                query.name
            )));
        }
        self.refuse_name_of_a_view(&query.name)?;

        let metrics_contract = if metrics {
            let contract = metrics_collection_contract(query);
            let next = metrics_sums::next_generation(&store, &contract, true)?;
            store.try_set_storage_metadata_value(
                &metrics_sums::generation_key(&query.name),
                Value::UnsignedInteger(next),
            )?;
            Some(contract)
        } else {
            None
        };
        if query.collection_model == CollectionModel::VAULT {
            self.reject_vault_transaction()?;
            self.provision_vault_key_material(&query.name, query.vault_own_master_key)?;
        }
        if !replicate_kv {
            store
                .create_collection(&query.name)
                .map_err(|err| RedDBError::Internal(err.to_string()))?;
        }
        if query.collection_model == CollectionModel::VAULT {
            let key_scope = if query.vault_own_master_key {
                "own"
            } else {
                "cluster"
            };
            store.set_config_tree(
                &format!("vault.{}.key_scope", query.name),
                &crate::serde_json::Value::String(key_scope.to_string()),
            );
            store.set_config_tree(
                &format!("vault.{}.status", query.name),
                &crate::serde_json::Value::String("sealed".to_string()),
            );
        }
        if query.collection_model == CollectionModel::METRICS {
            if let Some(raw_retention_ms) = query.default_ttl_ms {
                self.inner
                    .db
                    .snapshot()
                    .set_collection_default_ttl_ms(&query.name, raw_retention_ms);
                store.set_config_tree(
                    &format!("metrics.{}.raw_retention_ms", query.name),
                    &crate::serde_json::Value::Number(raw_retention_ms as f64),
                );
            }
            let tenant_identity = query
                .tenant_by
                .clone()
                .unwrap_or_else(|| "current_tenant".to_string());
            store.set_config_tree(
                &format!("metrics.{}.tenant_identity", query.name),
                &crate::serde_json::Value::String(tenant_identity),
            );
            store.set_config_tree(
                &format!("metrics.{}.namespace", query.name),
                &crate::serde_json::Value::String("default".to_string()),
            );
            if !query.metrics_rollup_policies.is_empty() {
                store.set_config_tree(
                    &format!("metrics.{}.rollup_policies", query.name),
                    &crate::serde_json::Value::Array(
                        query
                            .metrics_rollup_policies
                            .iter()
                            .cloned()
                            .map(crate::serde_json::Value::String)
                            .collect(),
                    ),
                );
            }
        }
        let mut contract = if let Some(contract) = metrics_contract {
            contract
        } else {
            keyed_collection_contract(
                &query.name,
                query.collection_model,
                query.analytics_config.clone(),
            )
        };
        contract.description = query.description.clone();
        if replicate_kv {
            let owner = crate::runtime::tenant_of_new_collection(&query.name);
            self.create_replicated_kv(contract, owner)?;
        } else {
            self.inner
                .db
                .snapshot()
                .save_collection_contract(contract)
                .map_err(|err| RedDBError::Internal(err.to_string()))?;
            self.inner
                .db
                .snapshot()
                .persist_metadata()
                .map_err(|err| RedDBError::Internal(err.to_string()))?;
        }
        if let Some(saved_contract) = self.inner.db.snapshot().collection_contract(&query.name) {
            self.sync_table_masking_from_contract(&saved_contract);
        }
        drop(_publication);
        self.invalidate_result_cache();
        self.schema_vocabulary_apply(
            crate::runtime::schema_vocabulary::DdlEvent::CreateCollection {
                collection: query.name.clone(),
                columns: Vec::new(),
                type_tags: Vec::new(),
                description: query.description.clone(),
            },
        );
        self.schema_vocabulary_sync_descriptions(&query.name);

        Ok(RuntimeQueryResult::ok_message(
            raw_query.to_string(),
            &format!("{label} '{}' created", query.name),
            "create",
        ))
    }

    /// Bootstrap an internal graph collection declared `WITH ANALYTICS`
    /// (issue #803). The SQL DDL path refuses `red.*` names via
    /// [`is_system_schema_name`], so built-ins like `red.topology.cluster`
    /// cannot be created through `CREATE GRAPH`; this method drives the same
    /// contract-build / save / persist path directly, bypassing only that
    /// guard. Idempotent: a no-op when the collection already exists (its
    /// analytics contract is recovered from the WAL on restart), so it is safe
    /// to call unconditionally on every boot.
    pub fn ensure_system_graph_with_analytics(
        &self,
        name: &str,
        outputs: &[crate::catalog::AnalyticsOutput],
    ) -> RedDBResult<()> {
        let store = self.inner.db.snapshot().store();
        if store.get_collection(name).is_some() {
            return Ok(());
        }
        let analytics_config = outputs
            .iter()
            .map(|output| crate::catalog::AnalyticsViewDescriptor {
                output: *output,
                algorithm: None,
                resolution: None,
                max_iterations: None,
                tolerance: None,
            })
            .collect();
        store
            .create_collection(name)
            .map_err(|err| RedDBError::Internal(err.to_string()))?;
        let contract = keyed_collection_contract(
            name,
            crate::catalog::CollectionModel::GRAPH,
            analytics_config,
        );
        self.inner
            .db
            .snapshot()
            .save_collection_contract(contract)
            .map_err(|err| RedDBError::Internal(err.to_string()))?;
        if !self
            .inner
            .db
            .snapshot()
            .contract_save_publishes_immediately()
        {
            self.inner
                .db
                .snapshot()
                .persist_metadata()
                .map_err(|err| RedDBError::Internal(err.to_string()))?;
        }
        self.invalidate_result_cache_process_only();
        Ok(())
    }

    pub fn execute_create_collection(
        &self,
        raw_query: &str,
        query: &CreateCollectionQuery,
    ) -> RedDBResult<RuntimeQueryResult> {
        let model = match query.kind.as_str() {
            "graph" => CollectionModel::GRAPH,
            "document" => CollectionModel::Document,
            "metrics" => CollectionModel::METRICS,
            "stream" => CollectionModel::Stream,
            "vector.turbo" => {
                let dimension = query.vector_dimension.ok_or_else(|| {
                    RedDBError::Query(
                        "CREATE COLLECTION KIND vector.turbo requires DIM".to_string(),
                    )
                })?;
                let create = CreateVectorQuery {
                    name: query.name.clone(),
                    dimension,
                    metric: query
                        .vector_metric
                        .unwrap_or(crate::storage::engine::distance::DistanceMetric::Cosine),
                    if_not_exists: query.if_not_exists,
                    partition_by: Vec::new(),
                };
                let result = self.execute_create_vector(raw_query, &create)?;
                if let Some(mut contract) =
                    self.inner.db.snapshot().collection_contract(&query.name)
                {
                    let mut changed = false;
                    if contract.vector_index_strategy != crate::catalog::VectorIndexStrategy::Turbo
                    {
                        contract.vector_index_strategy = crate::catalog::VectorIndexStrategy::Turbo;
                        changed = true;
                    }
                    if let Some(description) = &query.description {
                        contract.description = Some(description.clone());
                        changed = true;
                    }
                    if changed {
                        self.inner
                            .db
                            .snapshot()
                            .save_collection_contract(contract)
                            .map_err(|err| RedDBError::Internal(err.to_string()))?;
                        self.schema_vocabulary_sync_descriptions(&query.name);
                    }
                }
                self.inner
                    .db
                    .snapshot()
                    .persist_metadata()
                    .map_err(|err| RedDBError::Internal(err.to_string()))?;
                let _ = self.inner.db.snapshot().turbo_state(&query.name);
                return Ok(result);
            }
            // KIND blockchain / ledger — ADR 0087: stored on top of a
            // Table-shaped collection with `TableProfile::Ledger` persisted
            // directly on `CollectionContract` (retiring hidden `red.config`
            // kind markers).
            "blockchain" | "ledger" => CollectionModel::TABLE,
            other => {
                return Err(RedDBError::Query(format!(
                    "NOT_YET_SUPPORTED: CREATE COLLECTION KIND {other} is not implemented"
                )));
            }
        };
        let is_ledger = matches!(query.kind.as_str(), "blockchain" | "ledger");
        let create = CreateTableQuery {
            temporary: false,
            as_select: None,
            collection_model: model,
            name: query.name.clone(),
            description: query.description.clone(),
            columns: Vec::new(),
            unique_constraints: Vec::new(),
            foreign_keys: Vec::new(),
            if_not_exists: query.if_not_exists,
            default_ttl_ms: None,
            metrics_rollup_policies: Vec::new(),
            context_index_fields: Vec::new(),
            context_index_enabled: false,
            timestamps: model == CollectionModel::Stream,
            partition_by: None,
            tenant_by: None,
            append_only: is_ledger || model == CollectionModel::Stream,
            subscriptions: Vec::new(),
            analytics_config: Vec::new(),
            vault_own_master_key: false,
            ai_policy: None,
            durability: None,
            schema_mode: None,
        };
        let result = self.execute_create_table(raw_query, &create)?;
        if is_ledger {
            if let Some(mut contract) = self.inner.db.snapshot().collection_contract(&query.name) {
                contract.declared_model = crate::catalog::CollectionModel::LEDGER;
                contract.append_only = true;
                // A replica that gets the CREATE again after a restart must see
                // that it already has a later definition.
                contract.version = contract.version.saturating_add(1);
                self.inner
                    .db
                    .snapshot()
                    .save_collection_contract(contract)
                    .map_err(|err| RedDBError::Internal(err.to_string()))?;
                self.inner
                    .db
                    .snapshot()
                    .persist_metadata()
                    .map_err(|err| RedDBError::Internal(err.to_string()))?;
            }
            self.install_blockchain_kind(&query.name)?;
        }
        // Issue #522 — wire `SIGNED_BY (...)` into the runtime. The parser
        // already produces a validated 32-byte pubkey list; installing
        // the registry stamps the per-collection signer set into
        // `red.config` so the INSERT path can load it cheaply.
        if !query.allowed_signers.is_empty() {
            let actor = crate::runtime::impl_core::current_user_projected()
                .unwrap_or_else(|| "@system/create-collection".to_string());
            crate::runtime::signed_writes_kind::try_install(
                &self.inner.db.snapshot().store(),
                &query.name,
                &query.allowed_signers,
                &actor,
            )?;
            self.definition_changed(&query.name);
        }
        Ok(result)
    }

    /// Stamp `collection.{name}.kind = "chain"` and append the genesis
    /// row. Idempotent against `IF NOT EXISTS`: if the collection already
    /// has a row at height 0 we leave it.
    fn install_blockchain_kind(&self, name: &str) -> RedDBResult<()> {
        use crate::runtime::blockchain_kind;
        use crate::storage::unified::{EntityData, EntityId, EntityKind, RowData, UnifiedEntity};
        use std::sync::Arc;

        let store = self.inner.db.snapshot().store();
        let existing_tip = blockchain_kind::try_chain_tip(&store, name)?;
        if existing_tip.height.is_some() {
            return Ok(());
        }

        let fields = blockchain_kind::genesis_fields(blockchain_kind::now_ms());
        let named: std::collections::HashMap<String, reddb_types::Value> =
            fields.into_iter().collect();
        let entity = UnifiedEntity::new(
            EntityId::new(0),
            EntityKind::TableRow {
                table: Arc::from(name),
                row_id: 0,
            },
            EntityData::Row(RowData {
                columns: Vec::new(),
                named: Some(Box::new(named)),
                schema: None,
            }),
        );
        let genesis = store
            .insert_auto(name, entity)
            .map_err(|err| RedDBError::Internal(err.to_string()))?;
        self.publish_rows(ChangeOperation::Insert, name, &[genesis])?;
        // #524: prime the in-memory tip cache so the chain-tip endpoint and
        // subsequent INSERTs don't have to scan the collection to find genesis.
        if let Some(tip) = blockchain_kind::try_chain_tip_full(&store, name)? {
            self.inner
                .chain_tip_cache
                .lock()
                .insert(name.to_string(), tip);
        }
        Ok(())
    }

    pub fn execute_create_vector(
        &self,
        raw_query: &str,
        query: &CreateVectorQuery,
    ) -> RedDBResult<RuntimeQueryResult> {
        self.check_write(crate::runtime::write_gate::WriteKind::Ddl)?;
        if is_system_schema_name(&query.name) {
            return Err(RedDBError::Query("system schema is read-only".to_string()));
        }
        // The index reserves memory per dimension, and the size comes from the
        // statement, so bound it before creating or persisting anything.
        if query.dimension > MAX_VECTOR_DIMENSION {
            return Err(RedDBError::Query(format!(
                "VECTOR DIM must not exceed {MAX_VECTOR_DIMENSION}, got {}",
                query.dimension
            )));
        }
        validate_vector_partition_by(&query.partition_by)?;
        let store = self.inner.db.snapshot().store();
        if store.get_collection(&query.name).is_some() {
            if query.if_not_exists {
                return Ok(RuntimeQueryResult::ok_message(
                    raw_query.to_string(),
                    &format!("vector '{}' already exists", query.name),
                    "create",
                ));
            }
            return Err(RedDBError::Query(format!(
                "vector '{}' already exists",
                query.name
            )));
        }
        self.refuse_name_of_a_view(&query.name)?;

        store
            .create_collection(&query.name)
            .map_err(|err| RedDBError::Internal(err.to_string()))?;
        let contract = vector_collection_contract(query);
        self.inner
            .db
            .snapshot()
            .save_collection_contract(contract)
            .map_err(|err| RedDBError::Internal(err.to_string()))?;
        if !query.partition_by.is_empty() {
            store.try_set_config_tree(
                &format!("partition.{}.by", query.name),
                &crate::serde_json::Value::String("vector_columns".to_string()),
            )?;
            store.try_set_config_tree(
                &format!("partition.{}.columns", query.name),
                &crate::serde_json::Value::Array(
                    query
                        .partition_by
                        .iter()
                        .cloned()
                        .map(crate::serde_json::Value::String)
                        .collect(),
                ),
            )?;
        }
        // ADR 0087 — `vector_collection_contract` sets
        // `VectorIndexStrategy::Turbo` directly on `CollectionContract`
        // (no hidden `red.config` kind marker). Pre-existing vector
        // collections without the contract strategy or legacy marker stay on
        // the brute-force fallback path.
        self.inner
            .db
            .snapshot()
            .persist_metadata()
            .map_err(|err| RedDBError::Internal(err.to_string()))?;
        // Eagerly materialise the per-collection turbo state, so the first
        // INSERT finds an index that is ready. Failures are swallowed
        // — the lazy path in `turbo_state` retries on next access.
        let _ = self.inner.db.snapshot().turbo_state(&query.name);
        self.invalidate_result_cache();
        self.schema_vocabulary_apply(
            crate::runtime::schema_vocabulary::DdlEvent::CreateCollection {
                collection: query.name.clone(),
                columns: Vec::new(),
                type_tags: Vec::new(),
                description: None,
            },
        );

        Ok(RuntimeQueryResult::ok_message(
            raw_query.to_string(),
            &format!("vector '{}' created", query.name),
            "create",
        ))
    }

    /// Return the persisted `PARTITION BY (...)` columns for a vector collection,
    /// or an empty list when created without a `PARTITION BY` clause.
    pub fn vector_partition_by(&self, collection: &str) -> RedDBResult<Vec<String>> {
        let store = self.inner.db.snapshot().store();
        let Some(value) = store.try_get_config(&format!("partition.{collection}.columns"))? else {
            return Ok(Vec::new());
        };
        match value {
            Value::Null => Ok(Vec::new()),
            Value::Text(raw) => {
                let parsed = crate::serde_json::from_str::<crate::serde_json::Value>(&raw)
                    .map_err(|err| {
                        RedDBError::Internal(format!(
                            "corrupt partition.{collection}.columns metadata: {err}"
                        ))
                    })?;
                let crate::serde_json::Value::Array(items) = parsed else {
                    return Err(RedDBError::Internal(format!(
                        "corrupt partition.{collection}.columns metadata: expected JSON array"
                    )));
                };
                let mut columns = Vec::with_capacity(items.len());
                for item in items {
                    let crate::serde_json::Value::String(col) = item else {
                        return Err(RedDBError::Internal(format!(
                            "corrupt partition.{collection}.columns metadata: expected string"
                        )));
                    };
                    columns.push(col);
                }
                Ok(columns)
            }
            other => Err(RedDBError::Internal(format!(
                "corrupt partition.{collection}.columns metadata: unexpected value {other:?}"
            ))),
        }
    }

    fn provision_vault_key_material(
        &self,
        collection: &str,
        own_master_key: bool,
    ) -> RedDBResult<()> {
        let auth_store = self.inner.auth_store.read().clone().ok_or_else(|| {
            RedDBError::Query("CREATE VAULT requires an enabled, unsealed vault".to_string())
        })?;
        if !auth_store.is_vault_backed() {
            return Err(RedDBError::Query(
                "CREATE VAULT requires an enabled, unsealed vault".to_string(),
            ));
        }

        auth_store
            .ensure_vault_secret_key_result()
            .map_err(|err| RedDBError::Query(err.to_string()))?;

        if own_master_key
            && auth_store
                .vault_kv_get(&vault_master_key_ref(collection))
                .is_none()
        {
            let key = crate::auth::store::random_bytes(32);
            auth_store
                .vault_kv_try_set(vault_master_key_ref(collection), hex::encode(key))
                .map_err(|err| RedDBError::Query(err.to_string()))?;
        }

        Ok(())
    }

    /// Execute DROP TABLE
    ///
    /// Drops the collection and all its data from the store.
    pub fn execute_drop_table(
        &self,
        raw_query: &str,
        query: &DropTableQuery,
    ) -> RedDBResult<RuntimeQueryResult> {
        self.check_write(crate::runtime::write_gate::WriteKind::Drop)?;
        self.check_legacy_uuid_writable(&query.name)?;
        if is_system_schema_name(&query.name) {
            return Err(RedDBError::Query("system schema is read-only".to_string()));
        }
        self.check_masked_source_stays(&query.name)?;
        let locks = self.locks_to_change(&query.name);
        let _held = locks.lock();
        let store = self.inner.db.snapshot().store();
        self.vcs_reject_destructive_ddl(&query.name)?;
        self.refuse_referenced_table_ddl(&query.name)?;

        let exists = store.get_collection(&query.name).is_some();
        if !exists {
            if let Some(kind) = self.sketch_kind_for(&query.name) {
                return Err(RedDBError::InvalidOperation(format!(
                    "'{}' is a '{}' sketch in red.sketches; use DROP {} {}",
                    query.name,
                    kind,
                    kind.to_ascii_uppercase(),
                    query.name
                )));
            }
            if query.if_exists {
                return Ok(RuntimeQueryResult::ok_message(
                    raw_query.to_string(),
                    &format!("table '{}' does not exist", query.name),
                    "drop",
                ));
            }
            return Err(RedDBError::NotFound(format!(
                "table '{}' not found",
                query.name
            )));
        }
        let actual = polymorphic_resolver::resolve(&query.name, &self.inner.db.snapshot())?;
        polymorphic_resolver::ensure_model_match(CollectionModel::TABLE, actual)?;

        // Emit 1 collection_dropped event before storage is wiped.
        // Queue is preserved; subscription is removed with the contract below.
        let final_count = store
            .get_collection(&query.name)
            .map(|manager| count_rows(&manager))
            .unwrap_or(0);
        crate::runtime::mutation::emit_collection_dropped_event_for_collection(
            self,
            &query.name,
            final_count,
        )?;
        self.publish_collection_drop(&query.name)?;
        // A hypertable is a table too. Without this, the next table with its
        // name would be a hypertable again.
        self.clear_sealed_timeseries(&query.name)?;
        let was_hypertable = self
            .inner
            .db
            .snapshot()
            .hypertables()
            .unregister(&query.name)
            .is_some();

        let orphaned_indices: Vec<String> = self
            .inner
            .index_store
            .list_indices(&query.name)
            .into_iter()
            .map(|index| index.name)
            .collect();
        for name in &orphaned_indices {
            self.inner.index_store.drop_index(name, &query.name);
        }

        self.clear_dropped_rls_definitions(&query.name)?;
        self.remove_table_masking(&query.name);
        if store.collection_async_window_ms(&query.name).is_some() {
            store.set_collection_async_window_ms(&query.name, None);
            let _ = store.try_set_config_tree(
                &format!("durability.collection.{}", query.name),
                &crate::serde_json::Value::Null,
            );
        }
        if store
            .get_collection(&query.name)
            .is_some_and(|m| m.has_observed_extra_row_fields() || m.has_backing())
        {
            let _ = store.try_set_storage_metadata_value(
                &format!("table_custom_fields.{}", query.name),
                reddb_types::Value::Null,
            );
        }
        store
            .drop_collection(&query.name)
            .map_err(|err| RedDBError::Internal(err.to_string()))?;
        self.forget_dropped_table_rls(&query.name)?;
        self.inner
            .db
            .snapshot()
            .invalidate_vector_index(&query.name);
        self.inner
            .db
            .snapshot()
            .clear_collection_default_ttl_ms(&query.name);
        self.inner
            .db
            .snapshot()
            .remove_collection_contract(&query.name)
            .map_err(|err| RedDBError::Internal(err.to_string()))?;
        if was_hypertable {
            self.inner
                .db
                .snapshot()
                .persist_metadata()
                .map_err(|err| RedDBError::Internal(err.to_string()))?;
        }
        self.clear_table_planner_stats(&query.name);
        self.invalidate_result_cache();
        // Issue #119: a dropped collection vanishes from every
        // (tenant, role)'s visible-collections set. Auth is optional in
        // embedded mode so guard the call.
        if let Some(store) = self.inner.auth_store.read().clone() {
            store.invalidate_visible_collections_cache();
        }
        // The native registry and targeted contract metadata publication above
        // are the DROP commit boundary; do not turn this into a full database
        // fingerprint/checkpoint.
        // Issue #120 — drop both the collection entries *and* every
        // index entry that was scoped to this collection.  Dropping the
        // collection wipes columns + collection-name + type-tags +
        // index hits in one pass via `purge_collection_entries`, so
        // the explicit `DropIndex` calls would be redundant.
        self.schema_vocabulary_apply(
            crate::runtime::schema_vocabulary::DdlEvent::DropCollection {
                collection: query.name.clone(),
            },
        );

        Ok(RuntimeQueryResult::ok_message(
            raw_query.to_string(),
            &format!("table '{}' dropped", query.name),
            "drop",
        ))
    }

    pub fn execute_drop_graph(
        &self,
        raw_query: &str,
        query: &DropGraphQuery,
    ) -> RedDBResult<RuntimeQueryResult> {
        self.execute_drop_typed_collection(
            raw_query,
            &query.name,
            query.if_exists,
            CollectionModel::GRAPH,
            "graph",
        )
    }

    pub fn execute_drop_vector(
        &self,
        raw_query: &str,
        query: &DropVectorQuery,
    ) -> RedDBResult<RuntimeQueryResult> {
        let result = self.execute_drop_typed_collection(
            raw_query,
            &query.name,
            query.if_exists,
            CollectionModel::Vector,
            "vector",
        )?;
        let store = self.inner.db.snapshot().store();
        let by_key = format!("partition.{}.by", query.name);
        if store
            .try_get_config(&by_key)?
            .as_ref()
            .and_then(Value::as_text)
            == Some("vector_columns")
        {
            let cols_key = format!("partition.{}.columns", query.name);
            store.try_set_config_tree(&by_key, &crate::serde_json::Value::Null)?;
            store.try_set_config_tree(&cols_key, &crate::serde_json::Value::Null)?;
        }
        Ok(result)
    }

    pub fn execute_drop_document(
        &self,
        raw_query: &str,
        query: &DropDocumentQuery,
    ) -> RedDBResult<RuntimeQueryResult> {
        self.execute_drop_typed_collection(
            raw_query,
            &query.name,
            query.if_exists,
            CollectionModel::Document,
            "document",
        )
    }

    pub fn execute_drop_kv(
        &self,
        raw_query: &str,
        query: &DropKvQuery,
    ) -> RedDBResult<RuntimeQueryResult> {
        let label = polymorphic_resolver::model_name(query.model);
        self.execute_drop_typed_collection(
            raw_query,
            &query.name,
            query.if_exists,
            query.model,
            label,
        )
    }

    pub fn execute_drop_collection(
        &self,
        raw_query: &str,
        query: &DropCollectionQuery,
    ) -> RedDBResult<RuntimeQueryResult> {
        self.check_write(crate::runtime::write_gate::WriteKind::Drop)?;
        self.check_legacy_uuid_writable(&query.name)?;
        if is_system_schema_name(&query.name) {
            return Err(RedDBError::Query("system schema is read-only".to_string()));
        }
        self.check_masked_source_stays(&query.name)?;
        if query.model.is_none() {
            if let Some(kind) = self.sketch_kind_for(&query.name) {
                let cmd = match kind {
                    "hll" => ProbabilisticCommand::DropHll {
                        name: query.name.clone(),
                        if_exists: query.if_exists,
                    },
                    "sketch" => ProbabilisticCommand::DropSketch {
                        name: query.name.clone(),
                        if_exists: query.if_exists,
                    },
                    _ => ProbabilisticCommand::DropFilter {
                        name: query.name.clone(),
                        if_exists: query.if_exists,
                    },
                };
                return self.execute_probabilistic_command(raw_query, &cmd);
            }
        }
        let locks = self.locks_to_change(&query.name);
        let _held = locks.lock();
        let store = self.inner.db.snapshot().store();
        self.vcs_reject_destructive_ddl(&query.name)?;
        self.refuse_referenced_table_ddl(&query.name)?;
        if store.get_collection(&query.name).is_none() {
            if query.if_exists {
                return Ok(RuntimeQueryResult::ok_message(
                    raw_query.to_string(),
                    &format!("collection '{}' does not exist", query.name),
                    "drop",
                ));
            }
            return Err(RedDBError::NotFound(format!(
                "collection '{}' not found",
                query.name
            )));
        }

        let actual = polymorphic_resolver::resolve(&query.name, &self.inner.db.snapshot())?;
        if let Some(expected) = query.model {
            polymorphic_resolver::ensure_model_match(expected, actual)?;
        }

        match actual {
            CollectionModel::Table(_) => self.execute_drop_table(
                raw_query,
                &DropTableQuery {
                    name: query.name.clone(),
                    if_exists: query.if_exists,
                },
            ),
            CollectionModel::TIME_SERIES => self.execute_drop_timeseries(
                raw_query,
                &DropTimeSeriesQuery {
                    name: query.name.clone(),
                    if_exists: query.if_exists,
                },
            ),
            CollectionModel::Queue => self.execute_drop_queue(
                raw_query,
                &DropQueueQuery {
                    name: query.name.clone(),
                    if_exists: query.if_exists,
                },
            ),
            CollectionModel::Graph(_) => self.execute_drop_graph(
                raw_query,
                &DropGraphQuery {
                    name: query.name.clone(),
                    if_exists: query.if_exists,
                },
            ),
            CollectionModel::Vector => self.execute_drop_vector(
                raw_query,
                &DropVectorQuery {
                    name: query.name.clone(),
                    if_exists: query.if_exists,
                },
            ),
            CollectionModel::Document => self.execute_drop_document(
                raw_query,
                &DropDocumentQuery {
                    name: query.name.clone(),
                    if_exists: query.if_exists,
                },
            ),
            CollectionModel::KV => self.execute_drop_kv(
                raw_query,
                &DropKvQuery {
                    name: query.name.clone(),
                    if_exists: query.if_exists,
                    model: CollectionModel::KV,
                },
            ),
            CollectionModel::CONFIG => self.execute_drop_kv(
                raw_query,
                &DropKvQuery {
                    name: query.name.clone(),
                    if_exists: query.if_exists,
                    model: CollectionModel::CONFIG,
                },
            ),
            CollectionModel::VAULT => self.execute_drop_kv(
                raw_query,
                &DropKvQuery {
                    name: query.name.clone(),
                    if_exists: query.if_exists,
                    model: CollectionModel::VAULT,
                },
            ),
            CollectionModel::METRICS => self.execute_drop_typed_collection(
                raw_query,
                &query.name,
                query.if_exists,
                CollectionModel::METRICS,
                "metrics",
            ),
            CollectionModel::Stream => {
                let res = self.execute_drop_typed_collection(
                    raw_query,
                    &query.name,
                    query.if_exists,
                    CollectionModel::Stream,
                    "stream",
                )?;
                self.cleanup_dropped_stream_state(&query.name);
                Ok(res)
            }
        }
    }

    /// Issue #801 — guard `ALTER GRAPH ... ADD|DROP ANALYTICS` so analytics
    /// lifecycle mutations only land on a collection declared as a graph. The
    /// `<graph>.<output>` resolver only consults `analytics_config` on
    /// graph-model contracts, so allowing the op on any other model would write
    /// dead config the reader can never surface.
    fn require_graph_for_analytics(&self, name: &str) -> RedDBResult<()> {
        let is_graph = self
            .inner
            .db
            .snapshot()
            .collection_contract(name)
            .map(|c| c.declared_model == crate::catalog::CollectionModel::GRAPH)
            .unwrap_or(false);
        if !is_graph {
            return Err(RedDBError::Query(format!(
                "ALTER GRAPH ... ANALYTICS: '{name}' is not a graph collection"
            )));
        }
        Ok(())
    }

    /// Execute ALTER TABLE
    ///
    /// ADD COLUMN with a default backfills the new field. ALTER operations
    /// without a backfill update the table's metadata.
    pub fn execute_alter_table(
        &self,
        raw_query: &str,
        query: &AlterTableQuery,
    ) -> RedDBResult<RuntimeQueryResult> {
        self.check_write(crate::runtime::write_gate::WriteKind::Ddl)?;
        self.check_legacy_uuid_writable(&query.name)?;
        self.check_masked_column_stays(query)?;
        let locks = self.locks_to_change(&query.name);
        let _held = locks.lock();
        let ddl_store = self.db().store();
        let altered = self.alter_table_locked(raw_query, query);
        // Also after an error: an earlier operation may have changed a rule.
        let published = if ddl_store.get_collection(&query.name).is_some() {
            self.publish_definition(&query.name)
        } else {
            Ok(())
        };
        altered.and_then(|result| published.map(|()| result))
    }

    fn alter_table_locked(
        &self,
        raw_query: &str,
        query: &AlterTableQuery,
    ) -> RedDBResult<RuntimeQueryResult> {
        if self.participates_in_foreign_key(&query.name) {
            for op in &query.operations {
                match op {
                    AlterOperation::DropColumn(col)
                    | AlterOperation::RenameColumn { from: col, .. }
                        if self.column_in_foreign_key(&query.name, col) =>
                    {
                        return Err(RedDBError::Query(format!(
                            "column '{col}' is used by a foreign key"
                        )))
                    }
                    AlterOperation::SetRetention { .. } => {
                        self.refuse_referenced_table_ddl(&query.name)?;
                    }
                    AlterOperation::EnableTenancy { column } => {
                        let column = self.tenant_column_name(&query.name, column);
                        self.check_foreign_key_tenancy(&query.name, Some(&column))?;
                    }
                    AlterOperation::DisableTenancy => {
                        self.check_foreign_key_tenancy(&query.name, None)?;
                    }
                    AlterOperation::SetVersioned(true) => {
                        return Err(RedDBError::Query(
                            "versioned branches cannot enforce a cross-table foreign key".into(),
                        ))
                    }
                    _ => {}
                }
            }
        }
        let expression_contract =
            self.db()
                .collection_contract(&query.name)
                .is_some_and(|contract| {
                    crate::application::collection_contract_enforcer::has_contract_expressions(
                        &contract,
                    )
                });
        if query.operations.iter().any(|operation| match operation {
            AlterOperation::AddColumn(column) => {
                // Adding a zero-storage VIRTUAL generated column (without a new
                // CHECK constraint) requires no physical row backfill and is
                // allowed as an instant O(1) metadata-only schema evolution.
                let instant_virtual = column
                    .generated
                    .as_ref()
                    .is_some_and(|expr| expr.is_virtual())
                    && column.check.is_none();
                !instant_virtual
                    && (expression_contract || column.generated.is_some() || column.check.is_some())
            }
            AlterOperation::DropColumn(_) | AlterOperation::RenameColumn { .. } => {
                expression_contract
            }
            _ => false,
        }) {
            return Err(RedDBError::Query("ALTER of expression schemas requires validated backfill; create a new collection and import explicitly".to_string()));
        }
        if query.operations.iter().any(|operation| {
            matches!(operation, AlterOperation::AddColumn(column) if column.identity.is_some())
        }) {
            return Err(RedDBError::Query(
                "adding an identity column to an existing table is unsupported".into(),
            ));
        }

        let store = self.inner.db.snapshot().store();

        // Verify the table exists.
        let manager = store
            .get_collection(&query.name)
            .ok_or_else(|| RedDBError::NotFound(format!("table '{}' not found", query.name)))?;
        // This ALTER path changes only metadata. Existing rows keep their field
        // layout, so adding a shadowing column would expose envelope values and
        // dropping one would continue exposing the old application values.
        if manager.count() != 0
            && query.operations.iter().any(|operation| {
                use crate::reserved_fields::is_sql_timestamp_column;
                match operation {
                    AlterOperation::AddColumn(column) => is_sql_timestamp_column(&column.name),
                    AlterOperation::DropColumn(name) => is_sql_timestamp_column(name),
                    AlterOperation::RenameColumn { from, to } => {
                        is_sql_timestamp_column(from) || is_sql_timestamp_column(to)
                    }
                    _ => false,
                }
            })
        {
            return Err(RedDBError::Query(
                "changing declared timestamp columns on populated tables requires a row migration"
                    .into(),
            ));
        }

        let mut messages = Vec::new();
        let existing_contract = self.inner.db.snapshot().collection_contract(&query.name);
        let mut proposed_contract = existing_contract
            .clone()
            .unwrap_or_else(|| default_collection_contract_for_existing_table(&query.name));
        apply_alter_operations_to_contract(&mut proposed_contract, &query.operations);
        reddb_engine::catalog::schema::validate_contract_expressions(&proposed_contract)
            .map_err(|err| RedDBError::Query(err.message))?;
        self.check_rows_have_values(
            &query.name,
            &query.operations,
            existing_contract.as_ref(),
            &proposed_contract,
            &manager,
        )?;
        let added_defaults = query
            .operations
            .iter()
            .filter_map(|operation| match operation {
                AlterOperation::AddColumn(column)
                    if column.default.is_some()
                        && !existing_contract.as_ref().is_some_and(|contract| {
                            contract
                                .declared_columns
                                .iter()
                                .any(|old| old.name == column.name)
                        }) =>
                {
                    Some(column.name.as_str())
                }
                _ => None,
            })
            .collect::<Vec<_>>();
        let row_backfill = if !added_defaults.is_empty() && manager.count() != 0 {
            if query.operations.iter().any(|operation| {
                !matches!(operation, AlterOperation::AddColumn(column) if !column.unique && !column.primary_key)
            })
                || proposed_contract.declared_model != CollectionModel::TABLE
                || proposed_contract.append_only
                || proposed_contract.context_index_enabled
                || self.vcs_is_versioned(&query.name)?
                || self.inner.db.snapshot().hypertables().get(&query.name).is_some()
            {
                return Err(RedDBError::Query(
                    "backfilling column defaults requires an ordinary table and ADD COLUMN operations without new unique keys".into(),
                ));
            }
            if !self.config_bool("concurrency.locking.enabled", true) {
                return Err(RedDBError::Query(
                    "backfilling column defaults requires collection locking".into(),
                ));
            }
            let defaults = reddb_engine::catalog::enforcement::sql_added_column_defaults(
                &proposed_contract,
                &added_defaults,
                super::sql_transaction_timestamp_ms(),
            )?;
            Some(self.sql_added_column_backfill(&query.name, &manager, &defaults)?)
        } else {
            None
        };
        if let Some(column) = proposed_contract.retention_column.as_ref() {
            if proposed_contract.declared_model != crate::catalog::CollectionModel::TABLE
                || self
                    .inner
                    .db
                    .snapshot()
                    .hypertables()
                    .get(&query.name)
                    .is_some()
            {
                return Err(RedDBError::Query(
                    "SET RETENTION ... ON applies to tables with declared temporal columns"
                        .to_string(),
                ));
            }
            let valid = proposed_contract.declared_columns.iter().any(|declared| {
                declared.name == *column
                    && declared.not_null
                    && matches!(
                        reddb_types::DataType::from_sql_name(&declared.data_type),
                        Some(
                            reddb_types::DataType::Timestamp
                                | reddb_types::DataType::TimestampMs
                                | reddb_types::DataType::Date
                        )
                    )
            });
            if !valid {
                return Err(RedDBError::Query(format!(
                    "retention column '{column}' in '{}' must be a declared temporal NOT NULL column",
                    query.name
                )));
            }
            if query.operations.iter().any(|operation| match operation {
                AlterOperation::DropColumn(name) => name == column,
                AlterOperation::RenameColumn { from, to } => from == column || to == column,
                _ => false,
            }) {
                return Err(RedDBError::Query(format!(
                    "unset retention before dropping or renaming its column '{column}'"
                )));
            }
        }
        for operation in &query.operations {
            let checked_column = match operation {
                AlterOperation::SetDescription {
                    column: Some(name), ..
                }
                | AlterOperation::SetColumnNotNull { column: name, .. }
                | AlterOperation::SetColumnDefault { column: name, .. }
                | AlterOperation::DropColumnDefault { column: name }
                | AlterOperation::SetColumnMasking { column: name, .. }
                | AlterOperation::DropColumnMasking { column: name } => Some(name.as_str()),
                _ => None,
            };
            if let Some(name) = checked_column {
                if !existing_contract.as_ref().is_some_and(|contract| {
                    contract
                        .declared_columns
                        .iter()
                        .any(|declared| declared.name == name)
                }) {
                    return Err(RedDBError::NotFound(format!(
                        "column '{}' not found in collection '{}'",
                        name, query.name
                    )));
                }
            }
        }

        // Collect column-level changes upfront for schema-change event emission below.
        let fields_added: Vec<String> = query
            .operations
            .iter()
            .filter_map(|op| {
                if let AlterOperation::AddColumn(col) = op {
                    Some(col.name.clone())
                } else {
                    None
                }
            })
            .collect();
        let fields_removed: Vec<String> = query
            .operations
            .iter()
            .filter_map(|op| {
                if let AlterOperation::DropColumn(name) = op {
                    Some(name.clone())
                } else {
                    None
                }
            })
            .collect();

        for op in &query.operations {
            match op {
                AlterOperation::AddColumn(col) => {
                    // Schema-on-read: column will be available on next insert.
                    messages.push(format!("column '{}' added", col.name));
                }
                AlterOperation::DropColumn(name) => {
                    messages.push(format!("column '{}' dropped", name));
                }
                AlterOperation::RenameColumn { from, to } => {
                    messages.push(format!("column '{}' renamed to '{}'", from, to));
                }
                AlterOperation::SetDescription { column, .. } => {
                    messages.push(match column {
                        Some(name) => format!("column '{}' description set", name),
                        None => "collection description set".to_string(),
                    });
                }
                AlterOperation::SetColumnNotNull { column, not_null } => {
                    messages.push(if *not_null {
                        format!("column '{}' set NOT NULL", column)
                    } else {
                        format!("column '{}' dropped NOT NULL", column)
                    });
                }
                AlterOperation::SetColumnDefault { column, .. } => {
                    messages.push(format!("column '{}' default set", column));
                }
                AlterOperation::DropColumnDefault { column } => {
                    messages.push(format!("column '{}' default dropped", column));
                }
                AlterOperation::SetColumnMasking { column, masking } => {
                    messages.push(format!(
                        "column '{}' masking set to {}",
                        column,
                        masking.to_spec()
                    ));
                }
                AlterOperation::DropColumnMasking { column } => {
                    messages.push(format!("column '{}' masking dropped", column));
                }
                AlterOperation::AttachPartition { child, bound } => {
                    // Persist child → parent binding in red.config so the
                    // future planner-side pruner can enumerate children and
                    // evaluate their bounds.
                    store.set_config_tree(
                        &format!("partition.{}.children.{}", query.name, child),
                        &crate::serde_json::Value::String(bound.clone()),
                    );
                    messages.push(format!(
                        "partition '{child}' attached to '{}' ({bound})",
                        query.name
                    ));
                }
                AlterOperation::DetachPartition { child } => {
                    store.set_config_tree(
                        &format!("partition.{}.children.{}", query.name, child),
                        &crate::serde_json::Value::Null,
                    );
                    messages.push(format!(
                        "partition '{child}' detached from '{}'",
                        query.name
                    ));
                }
                AlterOperation::EnableRowLevelSecurity => {
                    self.require_application_rls_policy(&query.name)?;
                    store.try_set_config_tree(
                        &format!("rls.enabled.{}", query.name),
                        &crate::serde_json::Value::Bool(true),
                    )?;
                    {
                        let mut tables = self.inner.rls_enabled_tables.write();
                        tables.insert(query.name.clone());
                        self.inner
                            .rls_enabled_count
                            .store(tables.len(), std::sync::atomic::Ordering::Release);
                    }
                    self.invalidate_plan_cache();
                    messages.push(format!("row level security enabled on '{}'", query.name));
                    self.invalidate_result_cache();
                }
                AlterOperation::DisableRowLevelSecurity => {
                    if self.tenant_column(&query.name).is_some() {
                        return Err(RedDBError::Query(
                            "disable tenancy before disabling row level security".into(),
                        ));
                    }
                    store.try_set_config_tree(
                        &format!("rls.enabled.{}", query.name),
                        &crate::serde_json::Value::Null,
                    )?;
                    {
                        let mut tables = self.inner.rls_enabled_tables.write();
                        tables.remove(&query.name);
                        self.inner
                            .rls_enabled_count
                            .store(tables.len(), std::sync::atomic::Ordering::Release);
                    }
                    self.invalidate_plan_cache();
                    messages.push(format!("row level security disabled on '{}'", query.name));
                    self.invalidate_result_cache();
                }
                // Phase 2.5.4: retrofit tenancy onto an existing table.
                AlterOperation::EnableTenancy { column } => {
                    let column = &self.tenant_column_name(&query.name, column);
                    store.try_set_config_tree(
                        &format!("tenant_tables.{}.column", query.name),
                        &crate::serde_json::Value::String(column.clone()),
                    )?;
                    self.register_tenant_table(&query.name, column);
                    self.invalidate_plan_cache();
                    self.invalidate_result_cache();
                    messages.push(format!(
                        "tenancy enabled on '{}' by column '{column}'",
                        query.name
                    ));
                }
                AlterOperation::DisableTenancy => {
                    if self.is_rls_enabled(&query.name)
                        && self.inner.rls_requires_policy.read().contains(&query.name)
                    {
                        // Removing the tenant marker must not remove the application's
                        // independent RLS gate on the next open.
                        store.try_set_config_tree(
                            &format!("rls.enabled.{}", query.name),
                            &crate::serde_json::Value::Bool(true),
                        )?;
                    }
                    store.try_set_config_tree(
                        &format!("tenant_tables.{}.column", query.name),
                        &crate::serde_json::Value::Null,
                    )?;
                    self.unregister_tenant_table(&query.name);
                    self.invalidate_plan_cache();
                    self.invalidate_result_cache();
                    messages.push(format!("tenancy disabled on '{}'", query.name));
                }
                AlterOperation::SetAppendOnly(on) => {
                    if !*on
                        && self
                            .db()
                            .collection_contract_arc(&query.name)
                            .is_some_and(|c| c.declared_model == CollectionModel::Stream)
                    {
                        return Err(RedDBError::InvalidOperation(format!(
                            "stream collection '{}' is unconditionally append-only and cannot disable append_only",
                            query.name
                        )));
                    }
                    // Contract is the single source of truth for the
                    // UPDATE/DELETE parse-time guard. The flag lands
                    // below via `apply_alter_operations_to_contract`;
                    // here we only publish the human-readable message.
                    messages.push(format!(
                        "append_only {} on '{}'",
                        if *on { "enabled" } else { "disabled" },
                        query.name
                    ));
                }
                AlterOperation::SetSchemaMode(mode) => {
                    // Contract carries the authoritative `SchemaMode`.
                    // Invalidate cached query/DML fast plans so subsequent
                    // statements immediately observe the updated enforcement.
                    self.invalidate_plan_cache();
                    self.invalidate_result_cache();
                    messages.push(format!(
                        "schema_mode set to '{}' on '{}'",
                        mode.as_str(),
                        query.name
                    ));
                }
                AlterOperation::SetVersioned(on) => {
                    // Opt the collection into (or out of) Git-for-Data.
                    // Persists a row in red.vcs.settings; next AS OF /
                    // merge / diff against this table honours the
                    // flag. Retroactive: existing row versions whose
                    // xmins are still pinned by commits become
                    // reachable via AS OF COMMIT immediately.
                    self.vcs_set_versioned(&query.name, *on)?;
                    messages.push(format!(
                        "versioned {} on '{}'",
                        if *on { "enabled" } else { "disabled" },
                        query.name
                    ));
                }
                AlterOperation::EnableEvents(subscription) => {
                    let mut subscription = subscription.clone();
                    subscription.source = query.name.clone();
                    validate_event_subscriptions(
                        self,
                        &query.name,
                        std::slice::from_ref(&subscription),
                    )?;
                    ensure_event_target(self, &subscription)?;
                    messages.push(format!(
                        "events enabled on '{}' to '{}'",
                        query.name, subscription.target_queue
                    ));
                }
                AlterOperation::DisableEvents => {
                    messages.push(format!("events disabled on '{}'", query.name));
                }
                AlterOperation::AddSubscription { name, descriptor } => {
                    let mut sub = descriptor.clone();
                    sub.name = name.clone();
                    sub.source = query.name.clone();
                    validate_event_subscriptions(self, &query.name, std::slice::from_ref(&sub))?;
                    ensure_event_target(self, &sub)?;
                    messages.push(format!(
                        "subscription '{}' added on '{}' to '{}'",
                        name, query.name, sub.target_queue
                    ));
                }
                AlterOperation::DropSubscription { name } => {
                    messages.push(format!(
                        "subscription '{}' dropped on '{}'",
                        name, query.name
                    ));
                }
                AlterOperation::AddSigner { pubkey } => {
                    // Issue #522 — admin-gated registry mutation. The
                    // standard DDL `check_write` above gates by role; we
                    // additionally verify the collection actually has a
                    // signed-writes registry installed so this isn't a
                    // covert way to retrofit one (use `CREATE COLLECTION
                    // ... SIGNED_BY (...)` for that).
                    if !crate::runtime::signed_writes_kind::try_is_signed(&store, &query.name)? {
                        return Err(RedDBError::Query(format!(
                            "ALTER COLLECTION ADD SIGNER: '{}' has no signer registry; \
                             recreate it with CREATE COLLECTION ... SIGNED_BY (...)",
                            query.name
                        )));
                    }
                    let actor = crate::runtime::impl_core::current_user_projected()
                        .unwrap_or_else(|| "@system/alter".to_string());
                    let changed = crate::runtime::signed_writes_kind::try_add_signer(
                        &store,
                        &query.name,
                        *pubkey,
                        &actor,
                    )?;
                    messages.push(format!(
                        "signer {} on '{}'",
                        if changed { "added" } else { "already present" },
                        query.name
                    ));
                }
                AlterOperation::RevokeSigner { pubkey } => {
                    if !crate::runtime::signed_writes_kind::try_is_signed(&store, &query.name)? {
                        return Err(RedDBError::Query(format!(
                            "ALTER COLLECTION REVOKE SIGNER: '{}' has no signer registry",
                            query.name
                        )));
                    }
                    let actor = crate::runtime::impl_core::current_user_projected()
                        .unwrap_or_else(|| "@system/alter".to_string());
                    let changed = crate::runtime::signed_writes_kind::try_revoke_signer(
                        &store,
                        &query.name,
                        pubkey,
                        &actor,
                    )?;
                    messages.push(format!(
                        "signer {} on '{}'",
                        if changed {
                            "revoked"
                        } else {
                            "already revoked"
                        },
                        query.name
                    ));
                }
                AlterOperation::SetRetention {
                    duration_ms,
                    column,
                } => {
                    let existing = self.inner.db.snapshot().collection_contract(&query.name);
                    if existing.as_ref().is_some_and(|c| c.is_ledger()) {
                        return Err(RedDBError::InvalidOperation(format!(
                            "ledger collection '{}' does not allow retention policies because deleting a block breaks the hash chain",
                            query.name
                        )));
                    }
                    // Issue #580 — validate that the collection has a
                    // timestamp column the lazy-on-scan filter can key
                    // off. Without one there is no anchor for "older
                    // than now - duration"; reject at ALTER time so the
                    // policy can never silently hide all rows.
                    let has_ts_column = existing
                        .as_ref()
                        .map(retention_timestamp_column_exists)
                        .unwrap_or(false);
                    if column.is_none()
                        && proposed_contract.retention_column.is_none()
                        && !has_ts_column
                    {
                        return Err(RedDBError::Query(format!(
                            "ALTER COLLECTION SET RETENTION: '{}' has no timestamp \
                             column — declare a TIMESTAMP/TIMESTAMPMS/DATETIME column \
                             or enable WITH timestamps = true before setting a \
                             retention policy",
                            query.name
                        )));
                    }
                    let anchor = column
                        .as_ref()
                        .map_or_else(String::new, |name| format!(" using '{name}'"));
                    messages.push(format!(
                        "retention set to {duration_ms} ms on '{}'{anchor}",
                        query.name
                    ));
                }
                AlterOperation::UnsetRetention => {
                    messages.push(format!("retention cleared on '{}'", query.name));
                }
                AlterOperation::AddAnalytics(views) => {
                    // Issue #801 — analytics lifecycle is graph-only. Reject the
                    // op on a non-graph collection so a misrouted ALTER fails
                    // loudly instead of silently writing analytics_config onto a
                    // model whose reader never resolves `<name>.<output>`.
                    self.require_graph_for_analytics(&query.name)?;
                    let existing = self.inner.db.snapshot().collection_contract(&query.name);
                    let enabled: std::collections::BTreeSet<crate::catalog::AnalyticsOutput> =
                        existing
                            .as_ref()
                            .map(|c| c.analytics_config.iter().map(|v| v.output).collect())
                            .unwrap_or_default();
                    for view in views {
                        if enabled.contains(&view.output) {
                            // Idempotent: adding an already-enabled output is a
                            // no-op — no error, no duplicate state.
                            messages.push(format!(
                                "analytics '{}' already enabled on '{}'",
                                view.output.as_str(),
                                query.name
                            ));
                        } else {
                            messages.push(format!(
                                "analytics '{}' enabled on '{}'",
                                view.output.as_str(),
                                query.name
                            ));
                        }
                    }
                }
                AlterOperation::DropAnalytics(output) => {
                    self.require_graph_for_analytics(&query.name)?;
                    let enabled = self
                        .inner
                        .db
                        .snapshot()
                        .collection_contract(&query.name)
                        .map(|c| c.analytics_config.iter().any(|v| v.output == *output))
                        .unwrap_or(false);
                    if !enabled {
                        // Dropping an output that was never enabled is a clean,
                        // explicit error (AC4) rather than a silent no-op.
                        return Err(RedDBError::Query(format!(
                            "ALTER GRAPH DROP ANALYTICS: analytics output '{}' is not enabled on graph '{}'",
                            output.as_str(),
                            query.name
                        )));
                    }
                    messages.push(format!(
                        "analytics '{}' disabled on '{}'",
                        output.as_str(),
                        query.name
                    ));
                }
            }
        }

        let of_a_view = self.has_contract_of_a_view(&query.name)?;
        let mut contract = self
            .inner
            .db
            .snapshot()
            .collection_contract(&query.name)
            .unwrap_or_else(|| default_collection_contract_for_existing_table(&query.name));
        apply_alter_operations_to_contract(&mut contract, &query.operations);
        if of_a_view {
            // With a table definition it would count as a table, and a refresh
            // never replaces the rows of a table.
            contract.table_def = None;
        }
        contract.version = contract.version.saturating_add(1);
        contract.updated_at_unix_ms = current_unix_ms();
        if let Some(rows) = row_backfill.filter(|rows| !rows.replacements.is_empty()) {
            let changed: Vec<_> = rows.replacements.iter().map(|(_, row, _)| row.id).collect();
            self.inner
                .db
                .snapshot()
                .save_sql_alter_with_row_backfill(contract, rows)
                .map_err(|err| RedDBError::Internal(err.to_string()))?;
            self.publish_rows(ChangeOperation::Update, &query.name, &changed)?;
        } else {
            self.inner
                .db
                .snapshot()
                .save_collection_contract(contract)
                .map_err(|err| RedDBError::Internal(err.to_string()))?;
        }
        if let Some(saved_contract) = self.inner.db.snapshot().collection_contract(&query.name) {
            self.sync_table_masking_from_contract(&saved_contract);
        }
        self.invalidate_plan_cache();
        // Issue #301 — emit OperatorEvent when column schema changes on a
        // collection that has active event subscriptions, so operators know
        // downstream consumers may see a different payload shape.
        if !fields_added.is_empty() || !fields_removed.is_empty() {
            let sub_names: Vec<String> = self
                .inner
                .db
                .snapshot()
                .collection_contract(&query.name)
                .map(|c| {
                    c.subscriptions
                        .iter()
                        .filter(|s| s.enabled)
                        .map(|s| s.name.clone())
                        .collect()
                })
                .unwrap_or_default();
            if !sub_names.is_empty() {
                crate::telemetry::operator_event::OperatorEvent::SubscriptionSchemaChange {
                    collection: query.name.clone(),
                    subscription_names: sub_names.join(", "),
                    fields_added: fields_added.join(", "),
                    fields_removed: fields_removed.join(", "),
                    lsn: self.cdc_current_lsn(),
                }
                .emit_global();
            }
        }

        self.clear_table_planner_stats(&query.name);
        self.invalidate_result_cache();
        // Issue #120 — refresh the schema-vocabulary entries from the
        // post-ALTER contract. Drop+recreate inside the index keeps
        // the invalidation guarantee complete (no stale columns from
        // before an ALTER ... DROP COLUMN).
        let post_alter_columns: Vec<String> = self
            .inner
            .db
            .snapshot()
            .collection_contract(&query.name)
            .map(|contract| {
                contract
                    .declared_columns
                    .iter()
                    .map(|col| col.name.clone())
                    .collect()
            })
            .unwrap_or_default();
        self.schema_vocabulary_apply(
            crate::runtime::schema_vocabulary::DdlEvent::AlterCollection {
                collection: query.name.clone(),
                columns: post_alter_columns,
                type_tags: Vec::new(),
                description: self
                    .inner
                    .db
                    .snapshot()
                    .collection_contract(&query.name)
                    .and_then(|contract| contract.description),
            },
        );
        self.schema_vocabulary_sync_descriptions(&query.name);

        let message = if messages.is_empty() {
            format!("table '{}' altered (no operations)", query.name)
        } else {
            format!("table '{}' altered: {}", query.name, messages.join(", "))
        };

        Ok(RuntimeQueryResult::ok_message(
            raw_query.to_string(),
            &message,
            "alter",
        ))
    }

    fn sql_added_column_backfill(
        &self,
        table: &str,
        manager: &crate::storage::unified::SegmentManager,
        defaults: &[(String, Value)],
    ) -> RedDBResult<crate::storage::unified::store::RowPublication> {
        use crate::storage::unified::store::RowPublication;
        use crate::storage::unified::EntityData;

        if UnifiedStore::deferred_store_wal_capture_active() {
            return Err(RedDBError::InvalidOperation(
                "cannot backfill a SQL column inside an active store publication".into(),
            ));
        }
        let snapshots = self.snapshot_manager();
        let max_rows = materialization_limit::max_materialized_rows(&self.inner.db.snapshot())?;
        let mut entities = Vec::new();
        let mut failure = None;
        manager.try_for_each_entity(usize::MAX, |entity| {
            if snapshots.is_aborted(entity.xmin) {
                return true;
            }
            if snapshots.is_active(entity.xmin) || snapshots.is_active(entity.xmax) {
                failure = Some(RedDBError::Query(format!(
                    "serialization conflict: table '{table}' has uncommitted rows; retry the schema change"
                )));
                return false;
            }
            if let Err(error) = materialization_limit::check(
                "ALTER TABLE column default backfill",
                entities.len().saturating_add(1),
                max_rows,
            ) {
                failure = Some(error);
                return false;
            }
            entities.push(entity.clone());
            true
        })?;
        if let Some(error) = failure {
            return Err(error);
        }
        manager.restore_owned_row_schemas(entities.iter_mut());

        let store = self.db().store();
        let mut rows = RowPublication::default();
        for mut entity in entities {
            let EntityData::Row(row) = &mut entity.data else {
                return Err(RedDBError::Query(format!(
                    "'{table}' contains non-table rows"
                )));
            };
            let mut fields: HashMap<String, Value> = row
                .iter_fields()
                .map(|(name, value)| (name.to_owned(), value.clone()))
                .collect();
            for (name, value) in defaults {
                fields.entry(name.clone()).or_insert_with(|| value.clone());
            }
            row.columns.clear();
            row.schema = None;
            row.named = Some(Box::new(fields));
            entity.field_bloom =
                reddb_engine::storage::entity::compute_entity_field_bloom(&entity.data);
            let metadata = store.try_get_metadata(table, entity.id, usize::MAX)?;
            rows.replacements.push((table.to_owned(), entity, metadata));
        }
        Ok(rows)
    }

    pub fn execute_create_vcs_ref(
        &self,
        raw_query: &str,
        query: &CreateVcsRefQuery,
    ) -> RedDBResult<RuntimeQueryResult> {
        self.check_write(crate::runtime::write_gate::WriteKind::Ddl)?;
        let connection_id = crate::runtime::request_connection::lasting_connection_id();
        match query.kind {
            VcsRefKind::Branch => {
                self.vcs_branch_create(crate::application::vcs::CreateBranchInput {
                    name: query.name.clone(),
                    from: query.target.clone(),
                    connection_id,
                })?;
            }
            VcsRefKind::Tag => {
                let target = match &query.target {
                    Some(target) => target.clone(),
                    None => self
                        .vcs_status(crate::application::vcs::StatusInput { connection_id })?
                        .head_commit
                        .filter(|head| !head.is_empty())
                        .ok_or_else(|| {
                            RedDBError::InvalidConfig(
                                "cannot create tag: HEAD has no commits".to_string(),
                            )
                        })?,
                };
                self.vcs_tag_create(crate::application::vcs::CreateTagInput {
                    name: query.name.clone(),
                    target,
                    annotation: None,
                })?;
            }
        }
        let kind = match query.kind {
            VcsRefKind::Branch => "branch",
            VcsRefKind::Tag => "tag",
        };
        Ok(RuntimeQueryResult::ok_message(
            raw_query.to_string(),
            &format!("{kind} '{}' created", query.name),
            "create",
        ))
    }

    pub fn execute_drop_vcs_ref(
        &self,
        raw_query: &str,
        query: &DropVcsRefQuery,
    ) -> RedDBResult<RuntimeQueryResult> {
        self.check_write(crate::runtime::write_gate::WriteKind::Drop)?;
        match query.kind {
            VcsRefKind::Branch => self.vcs_branch_delete(&query.name)?,
            VcsRefKind::Tag => self.vcs_tag_delete(&query.name)?,
        }
        let kind = match query.kind {
            VcsRefKind::Branch => "branch",
            VcsRefKind::Tag => "tag",
        };
        Ok(RuntimeQueryResult::ok_message(
            raw_query.to_string(),
            &format!("{kind} '{}' dropped", query.name),
            "drop",
        ))
    }

    pub fn execute_fork_store(
        &self,
        raw_query: &str,
        query: &ForkStoreQuery,
    ) -> RedDBResult<RuntimeQueryResult> {
        self.check_write(crate::runtime::write_gate::WriteKind::Ddl)?;
        let fork = self.fork_store_at_lsn(&query.name, query.at_lsn)?;
        let path = self
            .fork_store_path(&query.name)?
            .ok_or_else(|| RedDBError::Internal("created fork path is missing".into()))?;
        Ok(RuntimeQueryResult::ok_message(
            raw_query.to_string(),
            &format!(
                "store fork '{}' created at LSN {}; database {}",
                fork.name,
                fork.fork_lsn,
                path.display()
            ),
            "fork_store",
        ))
    }

    pub fn execute_drop_fork(
        &self,
        raw_query: &str,
        query: &DropForkQuery,
    ) -> RedDBResult<RuntimeQueryResult> {
        self.check_write(crate::runtime::write_gate::WriteKind::Drop)?;
        if !self.drop_fork_store(&query.name)? && !query.if_exists {
            return Err(RedDBError::NotFound(format!("store fork '{}'", query.name)));
        }
        Ok(RuntimeQueryResult::ok_message(
            raw_query.to_string(),
            &format!("store fork '{}' dropped", query.name),
            "drop_fork",
        ))
    }

    pub fn execute_promote_fork(
        &self,
        raw_query: &str,
        query: &PromoteForkQuery,
    ) -> RedDBResult<RuntimeQueryResult> {
        self.check_write(crate::runtime::write_gate::WriteKind::Ddl)?;
        let path = self.promote_fork_store(&query.name)?;
        Ok(RuntimeQueryResult::ok_message(raw_query.to_string(),
            &format!("store fork '{}' promoted; reopen the server with database {}; the previous database is preserved", query.name, path.display()), "promote_fork"))
    }

    /// Execute EXPLAIN ALTER FOR CREATE TABLE
    ///
    /// Pure read: computes the schema diff between the target table's
    /// current `CollectionContract` and the embedded `CREATE TABLE` body,
    /// and returns it as SQL `ALTER TABLE` text (default) or structured
    /// JSON. Never mutates storage.
    pub fn execute_explain_alter(
        &self,
        raw_query: &str,
        query: &ExplainAlterQuery,
    ) -> RedDBResult<RuntimeQueryResult> {
        // Validate the target CREATE TABLE body so syntactically valid
        // but semantically broken targets (bad SQL types, duplicate
        // columns) are caught here rather than inside the diff engine.
        let analyzed = analyze_create_table(&query.target)
            .map_err(|err| RedDBError::Query(err.to_string()))?;

        let current_contract = self
            .inner
            .db
            .snapshot()
            .collection_contract(&query.target.name);

        // The column-diff planner cannot emit ADD/DROP CONSTRAINT. Do not
        // silently report a complete migration when table-level UNIQUE changes.
        let current_keys: Vec<_> = current_contract
            .iter()
            .flat_map(|c| &c.table_def)
            .flat_map(|t| &t.constraints)
            .filter(|c| c.constraint_type.is_foreign_key())
            .collect();
        if !current_keys
            .into_iter()
            .eq(query.target.foreign_keys.iter())
        {
            return Err(RedDBError::Query(
                "EXPLAIN ALTER cannot plan changes to foreign keys".into(),
            ));
        }
        let current_unique = current_contract
            .as_ref()
            .map(|contract| {
                contract
                    .table_def
                    .iter()
                    .flat_map(|table| &table.constraints)
                    .filter(|constraint| {
                        constraint.constraint_type == reddb_types::ConstraintType::Unique
                            && !contract.declared_columns.iter().any(|column| {
                                column.unique
                                    && constraint.columns == [column.name.clone()]
                                    && constraint.name == format!("uniq_{}", column.name)
                            })
                    })
                    .map(|constraint| (constraint.name.clone(), constraint.columns.clone()))
                    .collect::<BTreeSet<_>>()
            })
            .unwrap_or_default();
        let target_unique = analyzed
            .unique_constraints
            .into_iter()
            .map(|constraint| (constraint.name, constraint.columns))
            .collect::<BTreeSet<_>>();
        if current_unique != target_unique {
            return Err(RedDBError::Query("NOT_YET_SUPPORTED: EXPLAIN ALTER cannot plan changes to table-level UNIQUE constraints".to_string()));
        }

        let current_columns: Vec<crate::physical::DeclaredColumnContract> = current_contract
            .as_ref()
            .map(|c| c.declared_columns.clone())
            .unwrap_or_default();

        let diff = super::schema_diff::compute_column_diff(
            &query.target.name,
            &current_columns,
            &query.target.columns,
        );

        let rendered = match query.format {
            ExplainFormat::Sql => super::schema_diff::format_as_sql(&diff),
            ExplainFormat::Json => super::schema_diff::format_as_json(&diff),
        };

        let format_label = match query.format {
            ExplainFormat::Sql => "sql",
            ExplainFormat::Json => "json",
        };

        let columns = vec![
            "table".to_string(),
            "format".to_string(),
            "diff".to_string(),
        ];
        let row = vec![
            ("table".to_string(), Value::text(query.target.name.clone())),
            ("format".to_string(), Value::text(format_label.to_string())),
            ("diff".to_string(), Value::text(rendered)),
        ];

        Ok(RuntimeQueryResult::ok_records(
            raw_query.to_string(),
            columns,
            vec![row],
            "explain",
        ))
    }

    /// Execute CREATE INDEX
    ///
    /// Registers a new index on a collection, builds it from existing data,
    /// and makes it available to the query executor for O(1) lookups.
    pub fn execute_create_index(
        &self,
        raw_query: &str,
        query: &CreateIndexQuery,
    ) -> RedDBResult<RuntimeQueryResult> {
        self.create_index(raw_query, query, false)
    }

    /// With `replaces`, an index of the same name gets the new definition.
    pub(super) fn create_index(
        &self,
        raw_query: &str,
        query: &CreateIndexQuery,
        replaces: bool,
    ) -> RedDBResult<RuntimeQueryResult> {
        self.check_write(crate::runtime::write_gate::WriteKind::Ddl)?;
        self.check_legacy_uuid_writable(&query.table)?;
        let named = self.name_index_columns(query)?;
        let query = named.as_ref();
        self.check_index_rights(query)?;
        if query.concurrently {
            return self.create_concurrent_btree(raw_query, query);
        }
        if self.current_xid().is_some() {
            return Err(RedDBError::InvalidOperation(
                "CREATE INDEX is not supported inside an explicit transaction".to_string(),
            ));
        }
        let topology_lock = self
            .inner
            .index_store
            .collection_topology_lock(&query.table);
        let _topology_guard = topology_lock.write();
        let store = self.inner.db.snapshot().store();

        // Verify the table exists
        let manager = store
            .get_collection(&query.table)
            .ok_or_else(|| RedDBError::NotFound(format!("table '{}' not found", query.table)))?;
        if let Some(contract) = self
            .inner
            .db
            .snapshot()
            .collection_contract_arc(&query.table)
        {
            let strict_table = contract.declared_model.is_table()
                && contract.schema_mode == crate::catalog::SchemaMode::Strict
                && !contract.declared_columns.is_empty();
            for col in &query.columns {
                if contract.declared_columns.iter().any(|declared| {
                    declared.name.eq_ignore_ascii_case(col)
                        && declared
                            .generated
                            .as_ref()
                            .is_some_and(|expr| expr.is_virtual())
                }) {
                    return Err(RedDBError::Query(format!(
                        "virtual generated column '{col}' cannot be indexed directly; use STORED instead"
                    )));
                }
                if strict_table {
                    let root_col = col.split('.').next().unwrap_or(col);
                    if !contract
                        .declared_columns
                        .iter()
                        .any(|declared| declared.name.eq_ignore_ascii_case(root_col))
                    {
                        return Err(RedDBError::Query(format!(
                            "collection '{}' is strict and cannot index undeclared column '{col}'",
                            query.table
                        )));
                    }
                }
            }
        }

        let existing = self
            .inner
            .index_store
            .list_indices(&query.table)
            .into_iter()
            .find(|index| index.name == query.name);
        if let Some(existing) = existing.filter(|_| !replaces) {
            if query.if_not_exists {
                return Ok(RuntimeQueryResult::ok_message(
                    raw_query.to_string(),
                    &format!(
                        "index '{}' already exists on '{}'; skipped",
                        query.name, query.table
                    ),
                    "create",
                ));
            }
            // The server makes `idx_id` by itself when it stores the first row
            // with an `id`. The owner of the table doesn't know about it.
            let automatic = existing.name == "idx_id" && !existing.unique;
            if !(automatic && existing.columns == ["id"] && query.columns == existing.columns) {
                return Err(RedDBError::Query(format!(
                    "index '{}' already exists on '{}'",
                    query.name, query.table
                )));
            }
        }

        self.snapshot_manager().index_built(&query.table);
        let method_kind = match query.method {
            IndexMethod::Cron => {
                let count = self.build_cron_index(query, &manager)?;
                return self.finish_create_index(
                    raw_query,
                    query,
                    super::index_store::IndexMethodKind::Cron,
                    count,
                    count,
                );
            }
            IndexMethod::Hash => super::index_store::IndexMethodKind::Hash,
            IndexMethod::BTree => super::index_store::IndexMethodKind::BTree,
            IndexMethod::Bitmap => super::index_store::IndexMethodKind::Bitmap,
            // Generic spatial request → engine default spatial backend
            // (disk-resident H3 as of PRD #1574 slice 4, #1578).
            IndexMethod::Spatial => super::index_store::IndexMethodKind::default_spatial(),
            IndexMethod::H3 { resolution } => {
                super::index_store::IndexMethodKind::H3 { resolution }
            }
        };

        // Extract fields from existing entities for indexing. Row
        // entities may arrive in either the "named" HashMap layout
        // (gRPC `BulkInsertBinary` path) OR the columnar layout
        // (HTTP `POST /collections/X/bulk/rows` fast path, which uses
        // `schema: Some(Arc<Vec<String>>)` + `columns: Vec<Value>` and
        // leaves `named == None`). Prior to this commit the columnar
        // branch returned an empty field list, so `CREATE INDEX` built
        // a zero-entity index over HTTP-inserted data even though the
        // data was queryable via `SELECT`.
        // Project only the columns referenced by the index while streaming
        // through the segment arena — avoids cloning all full `UnifiedEntity`
        // rows and all non-indexed columns (including full document `body`
        // blobs) into transient peak allocations. Resolve through
        // `index_field_value_from` so single-source Document fields inside
        // `body` (both bare like `score` and dotted like `body.score` /
        // `service.tier`) and nested JSON columns are projected faithfully.
        let uuid_columns = super::index_store::declared_uuid_columns(&self.db(), &query.table);
        let is_document = self
            .db()
            .collection_contract(&query.table)
            .is_some_and(|c| c.declared_model == crate::catalog::CollectionModel::Document);
        self.inner
            .index_store
            .bind_uuid_columns(&query.table, &self.db());
        let project_index_fields = |e: &crate::storage::UnifiedEntity| -> Vec<(String, Value)> {
            let mut out = Vec::with_capacity(query.columns.len());
            let mut push_field = |name: &str, value: &Value| {
                let mut value = value.clone();
                if let Some(uuid) =
                    super::index_store::legacy_index_uuid(&uuid_columns, name, &value)
                {
                    value = uuid;
                }
                out.push((name.to_string(), value));
            };
            match &e.data {
                crate::storage::EntityData::Row(row) => {
                    for col in &query.columns {
                        if let Some(value) = super::index_store::index_field_value_from_entity(
                            col,
                            is_document,
                            e.logical_id(),
                            |name| row.get_field(name),
                        ) {
                            push_field(col, value.as_ref());
                        }
                    }
                }
                crate::storage::EntityData::Node(node) => {
                    for col in &query.columns {
                        if let Some(value) =
                            super::index_store::index_field_value_from(col, |name| {
                                node.properties.get(name)
                            })
                        {
                            push_field(col, value.as_ref());
                        }
                    }
                }
                crate::storage::EntityData::TimeSeries(ts) => {
                    for col in &query.columns {
                        if let Some(value) = super::index_store::index_field_value_of_point(ts, col)
                        {
                            push_field(col, value.as_ref());
                        }
                    }
                }
                _ => {}
            }
            out
        };

        let filter_unique_live = query.unique
            && matches!(
                method_kind,
                super::index_store::IndexMethodKind::Hash
                    | super::index_store::IndexMethodKind::BTree
            );
        // Paged secondary providers (`Hash` / `BTree` when `resident_memory_bytes_max`
        // is set) are installed by `persist_runtime_index_descriptor` and read
        // cold rows on demand without hydrating postings into RAM. They get no
        // keys in memory here: a reader could use those before the provider
        // takes over, and they would lack every cold row. Every other
        // index kind (`Bitmap`, `H3`, and resident `Hash`/`BTree` on unbounded
        // paged stores) stays strictly in-memory, so post-checkpoint `CREATE INDEX`
        // must walk both paged-disk base rows and the resident overlay.
        let uses_paged_provider = store.config().resident_memory_bytes_max.is_some()
            && (matches!(method_kind, super::index_store::IndexMethodKind::Hash)
                || (matches!(method_kind, super::index_store::IndexMethodKind::BTree)
                    && !query.columns.is_empty()));
        let backfill_from_backing = manager.has_backing() && !uses_paged_provider;
        let can_stream = !query.unique
            && !backfill_from_backing
            && !query.columns.is_empty()
            && query.columns.len() <= 2
            && query.columns.iter().all(|c| !c.contains('.'))
            && ((method_kind == super::index_store::IndexMethodKind::BTree)
                || (method_kind == super::index_store::IndexMethodKind::Hash
                    && query.columns.len() == 1));

        if can_stream {
            fn resolve_entity_col<'a>(
                e: &'a crate::storage::UnifiedEntity,
                col: &str,
                uuid_columns: &[String],
                is_document: bool,
            ) -> Option<std::borrow::Cow<'a, Value>> {
                let raw = match &e.data {
                    crate::storage::EntityData::Row(row) => {
                        super::index_store::index_field_value_from_entity(
                            col,
                            is_document,
                            e.logical_id(),
                            |name| row.get_field(name),
                        )
                    }
                    crate::storage::EntityData::Node(node) => {
                        super::index_store::index_field_value_from(col, |name| {
                            node.properties.get(name)
                        })
                    }
                    crate::storage::EntityData::TimeSeries(ts) => {
                        super::index_store::index_field_value_of_point(ts, col)
                    }
                    _ => None,
                }?;
                if let Some(uuid) =
                    super::index_store::legacy_index_uuid(uuid_columns, col, raw.as_ref())
                {
                    Some(std::borrow::Cow::Owned(uuid))
                } else {
                    Some(raw)
                }
            }
            let col0 = query.columns[0].as_str();
            let col1 = query.columns.get(1).map(String::as_str);
            let mut total_count = 0usize;
            let mut keyed_count = 0usize;
            let mut growth_bytes = 0u64;
            manager.for_each_entity(|e| {
                total_count += 1;
                let v0 = resolve_entity_col(e, col0, &uuid_columns, is_document);
                let v1 = col1.and_then(|c| resolve_entity_col(e, c, &uuid_columns, is_document));
                let vals = [v0.as_deref(), v1.as_deref()];
                if vals.into_iter().flatten().count() == query.columns.len() {
                    keyed_count += 1;
                }
                growth_bytes = growth_bytes.saturating_add(
                    crate::runtime::memory_admission::estimate_index_entry_growth_values(
                        vals.into_iter().flatten(),
                    ),
                );
                true
            });
            self.check_memory_line(&query.table, growth_bytes)?;
            let _reservation = self.admit_non_evictable_growth(
                crate::storage::memory_pools::MemoryPool::IndexMemory,
                &format!("create index {}", query.name),
                growth_bytes,
            )?;
            self.drop_replaced_index(query, method_kind)?;
            let indexed_count = if uses_paged_provider {
                keyed_count
            } else {
                self.inner
                    .index_store
                    .create_index_streaming(
                        &query.name,
                        &query.table,
                        &query.columns,
                        method_kind,
                        total_count,
                        |visit| {
                            manager.for_each_entity(|e| {
                                let v0 = resolve_entity_col(e, col0, &uuid_columns, is_document);
                                let v1 = col1.and_then(|c| {
                                    resolve_entity_col(e, c, &uuid_columns, is_document)
                                });
                                visit(e.id, v0.as_deref(), v1.as_deref());
                                true
                            });
                        },
                    )
                    .map_err(RedDBError::Internal)?
            };
            if let Ok(Some(analyzed)) =
                crate::storage::query::planner::stats_catalog::analyze_collection(
                    &store,
                    &query.table,
                )
            {
                crate::storage::query::planner::stats_catalog::persist_table_stats(
                    &store, &analyzed,
                );
            }
            return self.finish_create_index(
                raw_query,
                query,
                method_kind,
                indexed_count,
                total_count,
            );
        }

        let snapshots = self.snapshot_manager();
        let own_xids = self.own_transaction_xids();
        let mut entity_fields: Vec<(crate::storage::unified::EntityId, Vec<(String, Value)>)> =
            Vec::new();
        if backfill_from_backing {
            manager
                .try_for_each_entity(usize::MAX, |e| {
                    if filter_unique_live
                        && !snapshots.row_reserves_unique_key(e.xmin, e.xmax, &own_xids)
                    {
                        return true;
                    }
                    entity_fields.push((e.id, project_index_fields(e)));
                    true
                })
                .map_err(|error| RedDBError::Internal(error.to_string()))?;
        } else {
            manager.for_each_entity(|e| {
                if filter_unique_live
                    && !snapshots.row_reserves_unique_key(e.xmin, e.xmax, &own_xids)
                {
                    return true;
                }
                entity_fields.push((e.id, project_index_fields(e)));
                true
            });
        }

        if filter_unique_live {
            // Only live rows reserve a key: the dead versions of an updated or
            // deleted row share its key but are not duplicates. This is DDL
            // only — reopening must still rebuild an index over data that an
            // older release let duplicate.
            let duplicate = if manager.has_backing() {
                // `entity_fields` holds the rows in memory; a row that was
                // checkpointed is on disk. A table whose duplicates had been
                // checkpointed got its unique index, over the duplicates.
                // One digest a row stays in memory for the scan.
                let mut seen = std::collections::HashMap::new();
                let mut duplicate = None;
                manager
                    .try_scan_for_each(None, usize::MAX, |entity| {
                        if !snapshots.row_reserves_unique_key(entity.xmin, entity.xmax, &own_xids) {
                            return true;
                        }
                        let Some(key) = super::index_store::unique_index_key(
                            &query.columns,
                            &project_index_fields(entity),
                        ) else {
                            return true;
                        };
                        match seen.insert(*blake3::hash(&key).as_bytes(), entity.id) {
                            Some(earlier) => {
                                duplicate = Some((earlier, entity.id));
                                false
                            }
                            None => true,
                        }
                    })
                    .map_err(|error| RedDBError::Internal(error.to_string()))?;
                duplicate
            } else {
                super::index_store::first_duplicate_unique_key(&query.columns, &entity_fields)
            };
            if let Some((earlier, later)) = duplicate {
                let rows = if self.index_covers_hidden_data(query) {
                    "rows".to_string()
                } else {
                    format!("rows {} and {}", earlier.raw(), later.raw())
                };
                return Err(RedDBError::Query(format!(
                    "cannot create unique index '{}' on '{}': {rows} share the same ({}) key",
                    query.name,
                    query.table,
                    query.columns.join(", ")
                )));
            }
        }

        let growth_bytes = crate::runtime::memory_admission::estimate_index_growth_for_entities(
            &entity_fields,
            &query.columns,
        );
        self.check_memory_line(&query.table, growth_bytes)?;
        let _reservation = self.admit_non_evictable_growth(
            crate::storage::memory_pools::MemoryPool::IndexMemory,
            &format!("create index {}", query.name),
            growth_bytes,
        )?;

        super::index_store::check_path_columns(&query.columns).map_err(RedDBError::Internal)?;
        self.drop_replaced_index(query, method_kind)?;
        // Build the index
        let indexed_count = if uses_paged_provider {
            entity_fields
                .iter()
                .filter(|(_, fields)| fields.len() == query.columns.len())
                .count()
        } else {
            self.inner
                .index_store
                .create_index(
                    &query.name,
                    &query.table,
                    &query.columns,
                    method_kind,
                    query.unique,
                    &entity_fields,
                )
                .map_err(RedDBError::Internal)?
        };
        let total_count = entity_fields.len();
        drop(entity_fields);

        if let Ok(Some(analyzed)) =
            crate::storage::query::planner::stats_catalog::analyze_collection(&store, &query.table)
        {
            crate::storage::query::planner::stats_catalog::persist_table_stats(&store, &analyzed);
        }
        self.finish_create_index(raw_query, query, method_kind, indexed_count, total_count)
    }

    /// Remove an index of the same name with another definition. The keys that
    /// it leaves in memory would no longer be updated.
    fn drop_replaced_index(
        &self,
        query: &CreateIndexQuery,
        method: super::index_store::IndexMethodKind,
    ) -> RedDBResult<()> {
        let indexes = self.inner.index_store.list_indices(&query.table);
        if indexes.iter().any(|index| {
            index.name == query.name
                && (index.columns != query.columns
                    || index.method != method
                    || index.unique != query.unique)
        }) {
            self.inner.index_store.drop_index(&query.name, &query.table);
            // The old definition stays until the new one takes its place, so
            // that a kill in between loses no index: the next start builds it.
            self.unregister_index_storage(&query.table, &query.name);
        }
        Ok(())
    }

    /// Publish an index only when every row can be found through it.
    fn persist_and_register_index(
        &self,
        index: super::index_store::RegisteredIndex,
    ) -> RedDBResult<()> {
        let persisted = self.persist_runtime_index_descriptor(index.clone());
        self.inner.index_store.register(index.clone());
        if persisted.is_err() {
            self.inner
                .index_store
                .drop_index(&index.name, &index.collection);
            // Its description may be on disk already, and a restart would build it.
            if let Err(error) = self.persist_runtime_index_drop(&index.collection, &index.name) {
                tracing::warn!(index = %index.name, %error, "a failed index may return after a restart");
            }
        }
        persisted
    }

    fn finish_create_index(
        &self,
        raw_query: &str,
        query: &CreateIndexQuery,
        method_kind: super::index_store::IndexMethodKind,
        indexed_count: usize,
        total_count: usize,
    ) -> RedDBResult<RuntimeQueryResult> {
        self.invalidate_plan_cache();

        let descriptor = super::index_store::RegisteredIndex {
            name: query.name.clone(),
            collection: query.table.clone(),
            columns: query.columns.clone(),
            method: method_kind,
            unique: query.unique,
        };
        self.inner
            .index_store
            .bind_uuid_columns(&query.table, &self.db());
        self.persist_and_register_index(descriptor)?;
        // Issue #120 — surface the index name + indexed columns in
        // the schema-vocabulary so AskPipeline (#121) can resolve
        // "the email index" back to its collection.
        self.schema_vocabulary_apply(crate::runtime::schema_vocabulary::DdlEvent::CreateIndex {
            collection: query.table.clone(),
            index: query.name.clone(),
            columns: query.columns.clone(),
        });
        if self.primary_replication().is_some()
            && matches!(
                method_kind,
                super::index_store::IndexMethodKind::Hash
                    | super::index_store::IndexMethodKind::BTree
                    | super::index_store::IndexMethodKind::Bitmap
            )
        {
            let method_str = match method_kind {
                super::index_store::IndexMethodKind::Hash => "hash",
                super::index_store::IndexMethodKind::BTree => "btree",
                super::index_store::IndexMethodKind::Bitmap => "bitmap",
                _ => unreachable!(),
            };
            self.replicate_create_index(crate::replication::logical::ReplicatedIndexSpec {
                name: query.name.clone(),
                table: query.table.clone(),
                columns: query.columns.clone(),
                method: method_str.to_string(),
                unique: query.unique,
                drop: false,
            })?;
        }

        let method_str = format!("{}", query.method);
        let unique_str = if query.unique { "unique " } else { "" };
        let cols = query.columns.join(", ");
        let coverage_detail = if self.index_covers_hidden_data(query) {
            String::new()
        } else if matches!(method_kind, super::index_store::IndexMethodKind::H3 { .. })
            && total_count > 0
            && indexed_count == 0
        {
            format!(
                " ({} of {} entities indexed — no indexable geo value in '{}'; expected {})",
                indexed_count,
                total_count,
                cols,
                crate::geo::RECOGNIZED_GEO_SHAPES
            )
        } else if matches!(method_kind, super::index_store::IndexMethodKind::H3 { .. }) {
            format!(" ({} of {} entities indexed)", indexed_count, total_count)
        } else {
            format!(" ({} entities indexed)", indexed_count)
        };

        Ok(RuntimeQueryResult::ok_message(
            raw_query.to_string(),
            &format!(
                "{}index '{}' created on '{}' ({}) using {}{}",
                unique_str, query.name, query.table, cols, method_str, coverage_detail
            ),
            "create",
        ))
    }

    pub(crate) fn apply_replicated_create_index(
        &self,
        spec: &crate::replication::logical::ReplicatedIndexSpec,
    ) -> RedDBResult<()> {
        let method_kind = match spec.method.to_ascii_lowercase().as_str() {
            "hash" => super::index_store::IndexMethodKind::Hash,
            "btree" => super::index_store::IndexMethodKind::BTree,
            "bitmap" => super::index_store::IndexMethodKind::Bitmap,
            _ => return Ok(()),
        };
        let topology_lock = self.inner.index_store.collection_topology_lock(&spec.table);
        let _topology_guard = topology_lock.write();
        if let Some(existing) = self
            .inner
            .index_store
            .list_indices(&spec.table)
            .into_iter()
            .find(|idx| idx.name == spec.name)
        {
            if existing.columns == spec.columns
                && existing.method == method_kind
                && existing.unique == spec.unique
            {
                return Ok(());
            }
            // Same index name with a new definition (B-93): drop the stale
            // index and persist its tombstone before installing the replacement
            // so followers never retain a stale definition live or after reopen.
            self.inner.index_store.drop_index(&spec.name, &spec.table);
            self.persist_runtime_index_drop(&spec.table, &spec.name)?;
        }
        let store = self.inner.db.snapshot().store();
        let Some(manager) = store.get_collection(&spec.table) else {
            return Ok(());
        };
        let uses_paged_provider = store.config().resident_memory_bytes_max.is_some()
            && (matches!(method_kind, super::index_store::IndexMethodKind::Hash)
                || (matches!(method_kind, super::index_store::IndexMethodKind::BTree)
                    && !spec.columns.is_empty()));
        let backfill_from_backing = manager.has_backing() && !uses_paged_provider;
        let project_replicated_fields =
            |e: &crate::storage::UnifiedEntity| -> Vec<(String, reddb_types::Value)> {
                match &e.data {
                    crate::storage::EntityData::Row(row) => row
                        .iter_fields()
                        .map(|(k, v)| (k.to_string(), v.clone()))
                        .collect(),
                    _ => Vec::new(),
                }
            };
        let mut entity_fields: Vec<(
            crate::storage::unified::EntityId,
            Vec<(String, reddb_types::Value)>,
        )> = Vec::new();
        if backfill_from_backing {
            manager
                .try_for_each_entity(usize::MAX, |e| {
                    entity_fields.push((e.id, project_replicated_fields(e)));
                    true
                })
                .map_err(|error| RedDBError::Internal(error.to_string()))?;
        } else if !uses_paged_provider {
            manager.for_each_entity(|e| {
                entity_fields.push((e.id, project_replicated_fields(e)));
                true
            });
        }
        self.inner
            .index_store
            .bind_uuid_columns(&spec.table, &self.db());
        self.snapshot_manager().index_built(&spec.table);
        if !uses_paged_provider {
            self.inner
                .index_store
                .create_index(
                    &spec.name,
                    &spec.table,
                    &spec.columns,
                    method_kind,
                    spec.unique,
                    &entity_fields,
                )
                .map_err(RedDBError::Query)?;
        }
        let descriptor = super::index_store::RegisteredIndex {
            name: spec.name.clone(),
            collection: spec.table.clone(),
            columns: spec.columns.clone(),
            method: method_kind,
            unique: spec.unique,
        };
        self.persist_and_register_index(descriptor)?;
        self.invalidate_plan_cache();
        self.invalidate_result_cache_process_only();
        Ok(())
    }

    pub(crate) fn apply_replicated_drop_index(
        &self,
        spec: &crate::replication::logical::ReplicatedIndexSpec,
    ) -> RedDBResult<()> {
        let topology_lock = self.inner.index_store.collection_topology_lock(&spec.table);
        let _topology_guard = topology_lock.write();
        self.inner.index_store.drop_index(&spec.name, &spec.table);
        self.persist_runtime_index_drop(&spec.table, &spec.name)?;
        self.invalidate_plan_cache();
        self.invalidate_result_cache_process_only();
        self.schema_vocabulary_apply(crate::runtime::schema_vocabulary::DdlEvent::DropIndex {
            collection: spec.table.clone(),
            index: spec.name.clone(),
        });
        Ok(())
    }

    /// Execute DROP INDEX
    ///
    /// Removes an index from a collection.
    pub fn execute_drop_index(
        &self,
        raw_query: &str,
        query: &DropIndexQuery,
    ) -> RedDBResult<RuntimeQueryResult> {
        self.check_write(crate::runtime::write_gate::WriteKind::Drop)?;
        if self.current_xid().is_some() {
            return Err(RedDBError::InvalidOperation(
                "DROP INDEX is not supported inside an explicit transaction".to_string(),
            ));
        }
        self.check_legacy_uuid_writable(&query.table)?;
        let topology_lock = self
            .inner
            .index_store
            .collection_topology_lock(&query.table);
        let _topology_guard = topology_lock.write();
        let store = self.inner.db.snapshot().store();

        // Verify the table exists
        if store.get_collection(&query.table).is_none() {
            if query.if_exists {
                return Ok(RuntimeQueryResult::ok_message(
                    raw_query.to_string(),
                    &format!("table '{}' does not exist", query.table),
                    "drop",
                ));
            }
            return Err(RedDBError::NotFound(format!(
                "table '{}' not found",
                query.table
            )));
        }

        // Remove from IndexStore
        self.inner.index_store.drop_index(&query.name, &query.table);
        self.persist_runtime_index_drop(&query.table, &query.name)?;
        self.invalidate_plan_cache();
        self.invalidate_result_cache_process_only();
        // Issue #120 — keep the schema-vocabulary index entry in sync.
        self.schema_vocabulary_apply(crate::runtime::schema_vocabulary::DdlEvent::DropIndex {
            collection: query.table.clone(),
            index: query.name.clone(),
        });
        if self.primary_replication().is_some() {
            self.replicate_create_index(crate::replication::logical::ReplicatedIndexSpec {
                name: query.name.clone(),
                table: query.table.clone(),
                columns: Vec::new(),
                method: "drop".to_string(),
                unique: false,
                drop: true,
            })?;
        }

        Ok(RuntimeQueryResult::ok_message(
            raw_query.to_string(),
            &format!("index '{}' dropped from '{}'", query.name, query.table),
            "drop",
        ))
    }

    pub(super) fn execute_drop_typed_collection(
        &self,
        raw_query: &str,
        name: &str,
        if_exists: bool,
        expected_model: CollectionModel,
        label: &str,
    ) -> RedDBResult<RuntimeQueryResult> {
        self.check_write(crate::runtime::write_gate::WriteKind::Drop)?;
        if is_system_schema_name(name) {
            return Err(RedDBError::Query("system schema is read-only".to_string()));
        }
        self.check_masked_source_stays(name)?;
        let locks = self.locks_to_change(name);
        let _held = locks.lock();
        let store = self.inner.db.snapshot().store();
        self.vcs_reject_destructive_ddl(name)?;
        self.refuse_referenced_table_ddl(name)?;
        if store.get_collection(name).is_none() {
            if if_exists {
                return Ok(RuntimeQueryResult::ok_message(
                    raw_query.to_string(),
                    &format!("{label} '{name}' does not exist"),
                    "drop",
                ));
            }
            return Err(RedDBError::NotFound(format!("{label} '{name}' not found")));
        }

        let actual = self
            .inner
            .db
            .snapshot()
            .collection_contract(name)
            .map(|contract| contract.declared_model)
            .map(Ok)
            .unwrap_or_else(|| polymorphic_resolver::resolve(name, &self.inner.db.snapshot()))?;
        polymorphic_resolver::ensure_model_match(expected_model, actual)?;
        if expected_model == CollectionModel::METRICS {
            self.clear_sealed_timeseries(name)?;
        }
        self.drop_collection_storage(raw_query, name, label)
    }

    /// The refusal of a statement that removes stored values at once, inside a
    /// transaction. No `ROLLBACK` could bring them back. `DROP TREE` is none:
    /// it deletes the nodes like other rows.
    pub(super) fn removal_in_transaction(&self, expr: &QueryExpr) -> Option<RedDBError> {
        self.current_xid()?;
        let model = polymorphic_resolver::model_name;
        let refusal = |what: &str| {
            let statement = format!("DROP {}", what.to_uppercase());
            Some(RedDBError::InvalidOperation(no_rollback(&statement)))
        };
        let (what, collection) = match expr {
            QueryExpr::DropVcsRef(drop) => {
                return refusal(match drop.kind {
                    VcsRefKind::Branch => "branch",
                    VcsRefKind::Tag => "tag",
                })
            }
            QueryExpr::DropTable(drop) => ("table", &drop.name),
            QueryExpr::DropGraph(drop) => ("graph", &drop.name),
            QueryExpr::DropVector(drop) => ("vector", &drop.name),
            QueryExpr::DropDocument(drop) => ("document", &drop.name),
            QueryExpr::DropTimeSeries(drop) => ("timeseries", &drop.name),
            QueryExpr::DropQueue(drop) => ("queue", &drop.name),
            QueryExpr::DropKv(drop) => (model(drop.model), &drop.name),
            QueryExpr::DropCollection(drop) => (drop.model.map_or("collection", model), &drop.name),
            QueryExpr::AlterTable(alter)
                if alter
                    .operations
                    .iter()
                    .any(|operation| matches!(operation, AlterOperation::DropColumn(_))) =>
            {
                ("column", &alter.name)
            }
            _ => return None,
        };
        // Without the collection there is nothing to lose. `DROP TABLE IF
        // EXISTS` starts many a migration of an empty database.
        self.db().store().get_collection(collection)?;
        refusal(what)
    }

    pub fn execute_truncate(
        &self,
        raw_query: &str,
        query: &TruncateQuery,
    ) -> RedDBResult<RuntimeQueryResult> {
        self.check_write(crate::runtime::write_gate::WriteKind::Drop)?;
        self.check_legacy_uuid_writable(&query.name)?;
        if is_system_schema_name(&query.name) {
            return Err(RedDBError::Query("system schema is read-only".to_string()));
        }

        let label = query
            .model
            .map(polymorphic_resolver::model_name)
            .unwrap_or("collection");
        if let Some(kind) = self.sketch_kind_for(&query.name) {
            return Err(RedDBError::InvalidOperation(format!(
                "'{}' is a '{}' sketch in red.sketches and does not support TRUNCATE",
                query.name, kind
            )));
        }
        let store = self.inner.db.snapshot().store();
        if store.get_collection(&query.name).is_none() {
            if query.if_exists {
                return Ok(RuntimeQueryResult::ok_message(
                    raw_query.to_string(),
                    &format!("{label} '{}' does not exist", query.name),
                    "truncate",
                ));
            }
            return Err(RedDBError::NotFound(format!(
                "{label} '{}' not found",
                query.name
            )));
        }

        let actual = polymorphic_resolver::resolve(&query.name, &self.inner.db.snapshot())?;
        if let Some(expected) = query.model {
            polymorphic_resolver::ensure_model_match(expected, actual)?;
        }

        if actual == CollectionModel::Queue {
            let purge = QueueCommand::Purge {
                queue: query.name.clone(),
            };
            // As for a table, TRUNCATE has a permission of its own and removes
            // every message, whatever the row policies say.
            return super::queue_policies::as_server(|| {
                self.with_deferred_store_wal_if_transaction(|| {
                    self.execute_queue_command(raw_query, &purge)
                })
            });
        }

        // It removes the stored rows themselves, and no ROLLBACK could bring
        // them back.
        if self.current_xid().is_some() {
            return Err(RedDBError::InvalidOperation(format!(
                "{}, or use DELETE FROM {}",
                no_rollback("TRUNCATE"),
                query.name
            )));
        }

        // Count before wiping so we can emit the aggregated truncate event.
        let affected = if actual == CollectionModel::METRICS {
            self.with_locks_of(&query.name, || {
                self.vcs_reject_destructive_ddl(&query.name)?;
                self.refuse_referenced_table_ddl(&query.name)?;
                super::metrics_reset::truncate(&self.db(), Some(self), &query.name, None)
            })?
        } else {
            self.truncate_collection_entities(&query.name)?
        };
        if actual == CollectionModel::Stream {
            self.inner.stream_coordinator.drop_stream(&query.name);
        }
        // Emit 1 truncate event (not N delete events) for event-enabled collections.
        crate::runtime::mutation::emit_truncate_event_for_collection(self, &query.name, affected)?;
        self.inner
            .db
            .snapshot()
            .invalidate_vector_index(&query.name);
        self.clear_table_planner_stats(&query.name);
        self.invalidate_result_cache();

        Ok(RuntimeQueryResult::ok_message(
            raw_query.to_string(),
            &format!(
                "{affected} entities truncated from {label} '{}'",
                query.name
            ),
            "truncate",
        ))
    }

    pub(super) fn truncate_collection_entities(&self, name: &str) -> RedDBResult<u64> {
        let locks = self.locks_to_change(name);
        let _held = locks.lock();
        self.vcs_reject_destructive_ddl(name)?;
        self.refuse_referenced_table_ddl(name)?;
        let _indexed_mutation = self.index_store_ref().begin_indexed_mutation(name);
        let store = self.inner.db.snapshot().store();
        let Some(manager) = store.get_collection(name) else {
            return Ok(0);
        };
        manager.note_truncation();
        let mut ids = Vec::new();
        let remove_from_indexes = |id, fields: Vec<(String, Value)>| {
            self.inner
                .index_store
                .index_entity_delete(name, id, &fields)
                .map_err(RedDBError::Internal)
        };
        // A checkpoint moves rows to disk, where `query_all` doesn't look.
        // Read those one at a time: the collection may not fit in memory.
        if let Some(rows) = manager.try_paged_physical_cursor()? {
            for row in rows {
                let entity = row?.0;
                remove_from_indexes(entity.id, entity_index_fields(&entity.data))?;
                ids.push(entity.id);
            }
        } else {
            // One row at a time: a copy of all of them may not fit in memory
            // either, and TRUNCATE is what helps a server at its limit.
            manager.for_each_entity(|entity| {
                ids.push(entity.id);
                true
            });
            for &id in &ids {
                if let Some(fields) = manager.get_with(id, |row| entity_index_fields(&row.data)) {
                    remove_from_indexes(id, fields)?;
                }
            }
        }
        let mut affected = 0;
        if !ids.is_empty() {
            let deleted_ids = self.delete_all_rows(name, &ids)?;
            self.snapshot_manager().forget_closed(name);
            for id in &deleted_ids {
                store.context_index().remove_entity(*id);
            }
            affected = deleted_ids.len() as u64;
        }
        Ok(affected)
    }

    fn drop_collection_storage(
        &self,
        raw_query: &str,
        name: &str,
        label: &str,
    ) -> RedDBResult<RuntimeQueryResult> {
        let locks = self.locks_to_change(name);
        let _held = locks.lock();
        let store = self.inner.db.snapshot().store();
        self.vcs_reject_destructive_ddl(name)?;
        self.refuse_referenced_table_ddl(name)?;

        // Emit 1 collection_dropped event before storage is wiped.
        // Queue is preserved; subscription is removed with the contract below.
        let final_count = store
            .get_collection(name)
            .map(|manager| count_rows(&manager))
            .unwrap_or(0);
        crate::runtime::mutation::emit_collection_dropped_event_for_collection(
            self,
            name,
            final_count,
        )?;
        self.publish_collection_drop(name)?;

        let orphaned_indices: Vec<String> = self
            .inner
            .index_store
            .list_indices(name)
            .into_iter()
            .map(|index| index.name)
            .collect();
        for index_name in &orphaned_indices {
            self.inner.index_store.drop_index(index_name, name);
        }
        self.inner.index_store.forget_incomplete_collection(name);
        self.snapshot_manager().forget_closed(name);

        self.clear_dropped_rls_definitions(name)?;
        if store
            .get_collection(name)
            .is_some_and(|m| m.has_observed_extra_row_fields() || m.has_backing())
        {
            let _ = store.try_set_storage_metadata_value(
                &format!("table_custom_fields.{name}"),
                reddb_types::Value::Null,
            );
        }
        store
            .drop_collection(name)
            .map_err(|err| RedDBError::Internal(err.to_string()))?;
        self.inner.reconciled_rollups.lock().remove(name);
        self.forget_dropped_table_rls(name)?;
        self.inner.db.snapshot().invalidate_vector_index(name);
        self.inner
            .db
            .snapshot()
            .clear_collection_default_ttl_ms(name);
        self.inner
            .db
            .snapshot()
            .remove_collection_contract(name)
            .map_err(|err| RedDBError::Internal(err.to_string()))?;
        self.clear_table_planner_stats(name);
        self.invalidate_result_cache();
        if let Some(store) = self.inner.auth_store.read().clone() {
            store.invalidate_visible_collections_cache();
        }
        // The native registry and targeted contract metadata publication above
        // are the DROP commit boundary; do not turn this into a full database
        // fingerprint/checkpoint.
        self.schema_vocabulary_apply(
            crate::runtime::schema_vocabulary::DdlEvent::DropCollection {
                collection: name.to_string(),
            },
        );

        Ok(RuntimeQueryResult::ok_message(
            raw_query.to_string(),
            &format!("{label} '{name}' dropped"),
            "drop",
        ))
    }
}

pub(crate) fn is_system_schema_name(name: &str) -> bool {
    let lower = name.trim().to_ascii_lowercase();
    let name = reddb_engine::storage::system_collection_names::canonical_or_self(&lower);
    name == "red"
        || name.starts_with("red.")
        || name.starts_with("__red_schema_")
        // Retired spelling of `red.config`: every API refuses it, so a user
        // collection with this name would be unreachable and would trip the
        // retired-collection alarm.
        || crate::runtime::impl_kv::is_retired_config_alias(name)
}

/// The rows in memory, without a copy: DROP helps a server at its limit.
fn count_rows(manager: &crate::storage::SegmentManager) -> u64 {
    let mut rows = 0;
    manager.for_each_entity(|_| {
        rows += 1;
        true
    });
    rows
}

fn entity_index_fields(data: &EntityData) -> Vec<(String, Value)> {
    match data {
        EntityData::Row(row) => {
            if let Some(ref named) = row.named {
                named
                    .iter()
                    .map(|(key, value)| (key.clone(), value.clone()))
                    .collect()
            } else if let Some(ref schema) = row.schema {
                schema
                    .iter()
                    .zip(row.columns.iter())
                    .map(|(key, value)| (key.clone(), value.clone()))
                    .collect()
            } else {
                Vec::new()
            }
        }
        EntityData::Node(node) => node
            .properties
            .iter()
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect(),
        _ => Vec::new(),
    }
}

/// DDL-time gate for a declared AI policy (issue #1271). Each declared
/// modality block is checked against the provider capability matrix
/// (#1269): a provider/model that cannot serve the requested modality is
/// rejected before the collection is created. Uses the built-in registry
/// (no per-deployment overrides at DDL time).
fn validate_ai_policy_modalities(policy: &crate::catalog::AiPolicy) -> RedDBResult<()> {
    use crate::runtime::ai::provider_capabilities::{Modality, Registry};
    let registry = Registry::new();
    let check = |provider: &str, model: &str, modality: Modality| -> RedDBResult<()> {
        registry
            .validate_policy_modality(provider, model, modality)
            .map_err(|err| RedDBError::Query(err.to_string()))
    };
    if let Some(embed) = &policy.embed {
        check(&embed.provider, &embed.model, Modality::Embed)?;
    }
    if let Some(moderate) = &policy.moderate {
        check(&moderate.provider, &moderate.model, Modality::Moderate)?;
    }
    if let Some(vision) = &policy.vision {
        check(&vision.provider, &vision.model, Modality::Vision)?;
    }
    Ok(())
}

fn collection_contract_from_create_table(
    query: &CreateTableQuery,
) -> RedDBResult<crate::physical::CollectionContract> {
    reddb_engine::catalog::ddl::collection_contract_from_create_table(query, current_unix_ms())
        .map_err(RedDBError::Query)
}

fn default_collection_contract_for_existing_table(
    name: &str,
) -> crate::physical::CollectionContract {
    let now = current_unix_ms();
    crate::physical::CollectionContract {
        graph_contract: None,
        name: name.to_string(),
        description: None,
        description_generated: false,
        declared_model: crate::catalog::CollectionModel::TABLE,
        schema_mode: crate::catalog::SchemaMode::SemiStructured,
        origin: crate::physical::ContractOrigin::Explicit,
        version: 0,
        created_at_unix_ms: now,
        updated_at_unix_ms: now,
        default_ttl_ms: None,
        vector_dimension: None,
        vector_metric: None,
        vector_index_strategy: crate::catalog::VectorIndexStrategy::Standard,
        context_index_fields: Vec::new(),
        declared_columns: Vec::new(),
        table_def: Some(reddb_types::TableDef::new(name.to_string())),
        timestamps_enabled: false,
        context_index_enabled: false,
        metrics_raw_retention_ms: None,
        pg_publications: Vec::new(),
        metrics_rollup_policies: Vec::new(),
        metrics_tenant_identity: None,
        metrics_namespace: None,
        append_only: false,
        subscriptions: Vec::new(),
        analytics_config: Vec::new(),
        session_key: None,
        session_gap_ms: None,
        retention_duration_ms: None,
        retention_column: None,
        analytical_storage: None,

        ai_policy: None,
        stream_config: None,
    }
}

fn keyed_collection_contract(
    name: &str,
    model: crate::catalog::CollectionModel,
    analytics_config: Vec<crate::catalog::AnalyticsViewDescriptor>,
) -> crate::physical::CollectionContract {
    let now = current_unix_ms();
    crate::physical::CollectionContract {
        graph_contract: None,
        name: name.to_string(),
        description: None,
        description_generated: false,
        declared_model: model,
        schema_mode: crate::catalog::SchemaMode::Dynamic,
        origin: crate::physical::ContractOrigin::Explicit,
        version: 1,
        created_at_unix_ms: now,
        updated_at_unix_ms: now,
        default_ttl_ms: None,
        vector_dimension: None,
        vector_metric: None,
        vector_index_strategy: crate::catalog::VectorIndexStrategy::Standard,
        context_index_fields: Vec::new(),
        declared_columns: Vec::new(),
        table_def: None,
        timestamps_enabled: model == crate::catalog::CollectionModel::Stream,
        context_index_enabled: false,
        metrics_raw_retention_ms: None,
        pg_publications: Vec::new(),
        metrics_rollup_policies: Vec::new(),
        metrics_tenant_identity: None,
        metrics_namespace: None,
        append_only: model == crate::catalog::CollectionModel::Stream,
        subscriptions: Vec::new(),
        analytics_config,
        session_key: None,
        session_gap_ms: None,
        retention_duration_ms: None,
        retention_column: None,
        analytical_storage: None,

        ai_policy: None,
        stream_config: (model == crate::catalog::CollectionModel::Stream)
            .then(crate::catalog::StreamConfig::default),
    }
}

fn metrics_collection_contract(query: &CreateTableQuery) -> crate::physical::CollectionContract {
    let now = current_unix_ms();
    crate::physical::CollectionContract {
        graph_contract: None,
        name: query.name.clone(),
        description: None,
        description_generated: false,
        declared_model: crate::catalog::CollectionModel::METRICS,
        schema_mode: crate::catalog::SchemaMode::SemiStructured,
        origin: crate::physical::ContractOrigin::Explicit,
        version: 1,
        created_at_unix_ms: now,
        updated_at_unix_ms: now,
        default_ttl_ms: query.default_ttl_ms,
        vector_dimension: None,
        vector_metric: None,
        vector_index_strategy: crate::catalog::VectorIndexStrategy::Standard,
        context_index_fields: Vec::new(),
        declared_columns: Vec::new(),
        table_def: None,
        timestamps_enabled: false,
        context_index_enabled: false,
        metrics_raw_retention_ms: query.default_ttl_ms,
        pg_publications: Vec::new(),
        metrics_rollup_policies: query.metrics_rollup_policies.clone(),
        metrics_tenant_identity: Some(
            query
                .tenant_by
                .clone()
                .unwrap_or_else(|| "current_tenant".to_string()),
        ),
        metrics_namespace: Some("default".to_string()),
        append_only: true,
        subscriptions: Vec::new(),
        analytics_config: Vec::new(),
        session_key: None,
        session_gap_ms: None,
        retention_duration_ms: None,
        retention_column: None,
        analytical_storage: None,

        ai_policy: None,
        stream_config: None,
    }
}

fn vector_collection_contract(query: &CreateVectorQuery) -> crate::physical::CollectionContract {
    let now = current_unix_ms();
    crate::physical::CollectionContract {
        graph_contract: None,
        name: query.name.clone(),
        description: None,
        description_generated: false,
        declared_model: crate::catalog::CollectionModel::Vector,
        schema_mode: crate::catalog::SchemaMode::Dynamic,
        origin: crate::physical::ContractOrigin::Explicit,
        version: 1,
        created_at_unix_ms: now,
        updated_at_unix_ms: now,
        default_ttl_ms: None,
        vector_dimension: Some(query.dimension),
        vector_metric: Some(query.metric),
        vector_index_strategy: crate::catalog::VectorIndexStrategy::Turbo,
        context_index_fields: Vec::new(),
        declared_columns: Vec::new(),
        table_def: None,
        timestamps_enabled: false,
        context_index_enabled: false,
        metrics_raw_retention_ms: None,
        pg_publications: Vec::new(),
        metrics_rollup_policies: Vec::new(),
        metrics_tenant_identity: None,
        metrics_namespace: None,
        append_only: false,
        subscriptions: Vec::new(),
        analytics_config: Vec::new(),
        session_key: None,
        session_gap_ms: None,
        retention_duration_ms: None,
        retention_column: None,
        analytical_storage: None,

        ai_policy: None,
        stream_config: None,
    }
}

fn no_rollback(statement: &str) -> String {
    format!(
        "{statement} is not supported inside an explicit transaction, because a ROLLBACK can't \
         undo it. Run it outside the transaction"
    )
}

fn apply_alter_operations_to_contract(
    contract: &mut crate::physical::CollectionContract,
    operations: &[AlterOperation],
) {
    if contract.table_def.is_none() {
        contract.table_def = Some(reddb_types::TableDef::new(contract.name.clone()));
    }
    for operation in operations {
        match operation {
            AlterOperation::SetDescription {
                column,
                description,
            } => {
                if let Some(name) = column {
                    if let Some(declared) = contract
                        .declared_columns
                        .iter_mut()
                        .find(|declared| declared.name == *name)
                    {
                        declared.description = Some(description.clone());
                        declared.description_generated = false;
                    }
                } else {
                    contract.description = Some(description.clone());
                    contract.description_generated = false;
                }
            }
            AlterOperation::SetColumnNotNull { column, not_null } => {
                if let Some(declared) = contract
                    .declared_columns
                    .iter_mut()
                    .find(|declared| declared.name == *column)
                {
                    declared.not_null = *not_null;
                }
                if let Some(table_def) = contract.table_def.as_mut() {
                    if let Some(col_def) = table_def
                        .columns
                        .iter_mut()
                        .find(|col_def| col_def.name == *column)
                    {
                        col_def.nullable = !*not_null;
                    }
                    if *not_null {
                        let already_present = table_def.constraints.iter().any(|c| {
                            c.constraint_type == reddb_types::ConstraintType::NotNull
                                && c.columns.len() == 1
                                && c.columns[0] == *column
                        });
                        if !already_present {
                            table_def.constraints.push(
                                reddb_types::Constraint::new(
                                    format!("not_null_{column}"),
                                    reddb_types::ConstraintType::NotNull,
                                )
                                .on_columns(vec![column.clone()]),
                            );
                        }
                    } else {
                        table_def.constraints.retain(|c| {
                            !(c.constraint_type == reddb_types::ConstraintType::NotNull
                                && c.columns.len() == 1
                                && c.columns[0] == *column)
                        });
                    }
                }
            }
            AlterOperation::SetColumnDefault {
                column,
                default,
                default_current_timestamp,
            } => {
                if let Some(declared) = contract
                    .declared_columns
                    .iter_mut()
                    .find(|declared| declared.name == *column)
                {
                    declared.default = Some(default.clone());
                }
                if let Some(table_def) = contract.table_def.as_mut() {
                    if let Some(col_def) = table_def
                        .columns
                        .iter_mut()
                        .find(|col_def| col_def.name == *column)
                    {
                        col_def.default = Some(default.as_bytes().to_vec());
                        if *default_current_timestamp {
                            col_def.metadata.insert(
                                "default_expression".to_string(),
                                "CURRENT_TIMESTAMP".to_string(),
                            );
                        } else {
                            col_def.metadata.remove("default_expression");
                        }
                    }
                }
            }
            AlterOperation::DropColumnDefault { column } => {
                if let Some(declared) = contract
                    .declared_columns
                    .iter_mut()
                    .find(|declared| declared.name == *column)
                {
                    declared.default = None;
                }
                if let Some(table_def) = contract.table_def.as_mut() {
                    if let Some(col_def) = table_def
                        .columns
                        .iter_mut()
                        .find(|col_def| col_def.name == *column)
                    {
                        col_def.default = None;
                        col_def.metadata.remove("default_expression");
                    }
                }
            }
            AlterOperation::SetColumnMasking { column, masking } => {
                if let Some(declared) = contract
                    .declared_columns
                    .iter_mut()
                    .find(|declared| declared.name == *column)
                {
                    declared.masking = Some(masking.clone());
                }
            }
            AlterOperation::DropColumnMasking { column } => {
                if let Some(declared) = contract
                    .declared_columns
                    .iter_mut()
                    .find(|declared| declared.name == *column)
                {
                    declared.masking = None;
                }
            }
            AlterOperation::AddColumn(column) => {
                if !contract
                    .declared_columns
                    .iter()
                    .any(|existing| existing.name == column.name)
                {
                    contract
                        .declared_columns
                        .push(declared_column_contract_from_ddl(column));
                }
                if let Some(table_def) = contract.table_def.as_mut() {
                    if table_def.get_column(&column.name).is_none() {
                        if let Ok(column_def) = column_def_from_ddl(column) {
                            if column.primary_key {
                                table_def.primary_key.push(column.name.clone());
                                table_def.constraints.push(
                                    reddb_types::Constraint::new(
                                        format!("pk_{}", column.name),
                                        reddb_types::ConstraintType::PrimaryKey,
                                    )
                                    .on_columns(vec![column.name.clone()]),
                                );
                            }
                            if column.unique {
                                table_def.constraints.push(
                                    reddb_types::Constraint::new(
                                        format!("uniq_{}", column.name),
                                        reddb_types::ConstraintType::Unique,
                                    )
                                    .on_columns(vec![column.name.clone()]),
                                );
                            }
                            if column.not_null {
                                table_def.constraints.push(
                                    reddb_types::Constraint::new(
                                        format!("not_null_{}", column.name),
                                        reddb_types::ConstraintType::NotNull,
                                    )
                                    .on_columns(vec![column.name.clone()]),
                                );
                            }
                            table_def.columns.push(column_def);
                        }
                    }
                }
            }
            AlterOperation::DropColumn(name) => {
                contract
                    .declared_columns
                    .retain(|column| column.name != *name);
                if let Some(table_def) = contract.table_def.as_mut() {
                    if let Some(index) = table_def.column_index(name) {
                        table_def.columns.remove(index);
                    }
                    table_def.primary_key.retain(|column| column != name);
                    table_def.constraints.retain(|constraint| {
                        !constraint.columns.iter().any(|column| column == name)
                    });
                    table_def
                        .indexes
                        .retain(|index| !index.columns.iter().any(|column| column == name));
                }
            }
            AlterOperation::RenameColumn { from, to } => {
                if contract
                    .declared_columns
                    .iter()
                    .any(|column| column.name == *to)
                {
                    continue;
                }
                if let Some(column) = contract
                    .declared_columns
                    .iter_mut()
                    .find(|column| column.name == *from)
                {
                    column.name = to.clone();
                }
                if let Some(table_def) = contract.table_def.as_mut() {
                    if let Some(column) = table_def
                        .columns
                        .iter_mut()
                        .find(|column| column.name == *from)
                    {
                        column.name = to.clone();
                    }
                    for primary_key in &mut table_def.primary_key {
                        if *primary_key == *from {
                            *primary_key = to.clone();
                        }
                    }
                    for constraint in &mut table_def.constraints {
                        for column in &mut constraint.columns {
                            if *column == *from {
                                *column = to.clone();
                            }
                        }
                        if let Some(ref_columns) = constraint.ref_columns.as_mut() {
                            for column in ref_columns {
                                if *column == *from {
                                    *column = to.clone();
                                }
                            }
                        }
                    }
                    for index in &mut table_def.indexes {
                        for column in &mut index.columns {
                            if *column == *from {
                                *column = to.clone();
                            }
                        }
                    }
                }
            }
            // Partition ops don't touch the column contract — metadata is
            // persisted separately via `partition.*` inside `red.config`.
            AlterOperation::AttachPartition { .. } | AlterOperation::DetachPartition { .. } => {}
            // RLS toggles don't touch the column contract — flag is persisted
            // separately via `rls.enabled.{table}` inside `red.config` and enforced
            // through the in-memory `rls_enabled_tables` set.
            AlterOperation::EnableRowLevelSecurity | AlterOperation::DisableRowLevelSecurity => {}
            // Phase 2.5.4: tenancy toggles persist via `tenant_tables.*` in `red.config`
            // and are enforced through `tenant_tables` + RLS auto-policy.
            AlterOperation::EnableTenancy { .. } | AlterOperation::DisableTenancy => {}
            AlterOperation::SetAppendOnly(on) => {
                if contract.declared_model != crate::catalog::CollectionModel::Stream {
                    contract.append_only = *on;
                }
            }
            AlterOperation::SetSchemaMode(mode) => {
                contract.schema_mode = *mode;
            }
            // VCS opt-in is persisted to red.vcs.settings by the
            // executor, not the contract — nothing to do here.
            AlterOperation::SetVersioned(_) => {}
            AlterOperation::EnableEvents(subscription) => {
                let mut subscription = subscription.clone();
                subscription.source = contract.name.clone();
                subscription.enabled = true;
                if let Some(existing) = contract
                    .subscriptions
                    .iter_mut()
                    .find(|existing| existing.target_queue == subscription.target_queue)
                {
                    *existing = subscription;
                } else {
                    contract.subscriptions.push(subscription);
                }
            }
            AlterOperation::DisableEvents => {
                for subscription in &mut contract.subscriptions {
                    subscription.enabled = false;
                }
            }
            AlterOperation::AddSubscription { name, descriptor } => {
                let mut sub = descriptor.clone();
                sub.name = name.clone();
                sub.source = contract.name.clone();
                sub.enabled = true;
                if let Some(existing) = contract.subscriptions.iter_mut().find(|s| s.name == *name)
                {
                    *existing = sub;
                } else {
                    contract.subscriptions.push(sub);
                }
            }
            AlterOperation::DropSubscription { name } => {
                contract.subscriptions.retain(|s| s.name != *name);
            }
            // Signer registry mutations live in `red.config` outside the
            // contract surface — the executor applied them directly via
            // `signed_writes_kind::{add,revoke}_signer`. Nothing to fold
            // into the column-shaped contract.
            AlterOperation::AddSigner { .. } | AlterOperation::RevokeSigner { .. } => {}
            AlterOperation::SetRetention {
                duration_ms,
                column,
            } => {
                contract.retention_duration_ms = Some(*duration_ms);
                if let Some(column) = column {
                    contract.retention_column = Some(column.clone());
                }
            }
            AlterOperation::UnsetRetention => {
                contract.retention_duration_ms = None;
                contract.retention_column = None;
            }
            // Issue #801 — fold analytics lifecycle into the WAL-backed
            // `analytics_config` so the change is durable and the
            // `<graph>.<output>` resolver picks it up on the next read.
            AlterOperation::AddAnalytics(views) => {
                for view in views {
                    // Idempotent: skip outputs already enabled so a repeated
                    // ADD never duplicates state. The first declaration wins —
                    // re-declaring options requires DROP then ADD.
                    if !contract
                        .analytics_config
                        .iter()
                        .any(|existing| existing.output == view.output)
                    {
                        contract.analytics_config.push(view.clone());
                    }
                }
            }
            AlterOperation::DropAnalytics(output) => {
                contract
                    .analytics_config
                    .retain(|view| view.output != *output);
            }
        }
    }
}

/// Issue #580 — returns true if the contract carries at least one
/// column the retention filter can use as a timestamp anchor:
/// either `WITH timestamps = true` (auto `created_at` / `updated_at`)
/// or a user-declared column with a temporal data_type.
pub(crate) fn retention_timestamp_column_exists(
    contract: &crate::physical::CollectionContract,
) -> bool {
    if contract.timestamps_enabled {
        return true;
    }
    if matches!(
        contract.declared_model,
        crate::catalog::CollectionModel::TIME_SERIES | crate::catalog::CollectionModel::METRICS
    ) {
        // Time-series and metrics collections carry an intrinsic
        // timestamp axis on every row even without a declared column;
        // retention has a natural anchor.
        return true;
    }
    contract
        .declared_columns
        .iter()
        .any(|column| is_temporal_data_type(&column.data_type))
}

fn is_temporal_data_type(data_type: &str) -> bool {
    let upper = data_type.to_ascii_uppercase();
    matches!(
        upper.as_str(),
        "TIMESTAMP" | "TIMESTAMPMS" | "TIMESTAMP_MS" | "DATETIME" | "DATE"
    )
}

fn validate_event_subscriptions(
    runtime: &RedDBRuntime,
    source: &str,
    subscriptions: &[crate::catalog::SubscriptionDescriptor],
) -> RedDBResult<()> {
    for subscription in subscriptions
        .iter()
        .filter(|subscription| subscription.enabled)
    {
        if subscription.all_tenants && crate::runtime::impl_core::current_tenant().is_some() {
            return Err(RedDBError::Query(
                "cross-tenant subscription requires cluster-admin capability (events:cluster_subscribe)".to_string(),
            ));
        }
        validate_subscription_auth(runtime, source, subscription)?;
        if let Some(filter) = &subscription.where_filter {
            super::event_filter::event_filter(&runtime.db(), source, filter)?;
        }
        if subscription.target_queue == source
            || subscription_would_create_cycle(
                &runtime.inner.db.snapshot(),
                source,
                &subscription.target_queue,
            )
        {
            return Err(RedDBError::Query(
                "subscription would create cycle".to_string(),
            ));
        }
        audit_subscription_redact_gap(runtime, source, subscription);
    }
    Ok(())
}

fn validate_subscription_auth(
    runtime: &RedDBRuntime,
    source: &str,
    subscription: &crate::catalog::SubscriptionDescriptor,
) -> RedDBResult<()> {
    let auth_store = match runtime.inner.auth_store.read().clone() {
        Some(store) => store,
        None => return Ok(()),
    };
    let (username, role) = match crate::runtime::impl_core::current_auth_identity() {
        Some(identity) => identity,
        None => return Ok(()),
    };
    let tenant = crate::runtime::impl_core::current_tenant();
    let principal = crate::runtime::execution_context::caller_account(&username);

    if auth_store.iam_authorization_enabled() {
        let ctx = crate::runtime::authz::policy_columns::runtime_iam_context(
            role,
            &principal,
            tenant.as_deref(),
        );
        let mut source_resource = crate::auth::policies::ResourceRef::new("table", source);
        if let Some(t) = tenant.as_deref() {
            source_resource = source_resource.with_tenant(t.to_string());
        }
        if !auth_store.check_policy_authz_with_role(
            &principal,
            "select",
            &source_resource,
            &ctx,
            role,
        ) {
            return Err(RedDBError::Query(format!(
                "permission denied: principal=`{}` action=`select` resource=`{}:{}` denied by IAM policy",
                principal, source_resource.kind, source_resource.name
            )));
        }

        let target_kind = match subscription.target_kind {
            crate::catalog::SubscriptionTargetKind::Queue => "queue",
            crate::catalog::SubscriptionTargetKind::Stream => "stream",
        };
        let mut target_resource =
            crate::auth::policies::ResourceRef::new(target_kind, subscription.target_queue.clone());
        if let Some(t) = tenant.as_deref() {
            target_resource = target_resource.with_tenant(t.to_string());
        }
        if !auth_store.check_policy_authz_with_role(
            &principal,
            "write",
            &target_resource,
            &ctx,
            role,
        ) {
            return Err(RedDBError::Query(format!(
                "permission denied: principal=`{}` action=`write` resource=`{}:{}` denied by IAM policy",
                principal, target_resource.kind, target_resource.name
            )));
        }
        return Ok(());
    }

    let ctx = crate::auth::privileges::AuthzContext::of(&principal, role);
    auth_store
        .check_grant(
            &ctx,
            crate::auth::privileges::Action::Select,
            &crate::auth::privileges::Resource::table_from_name(source),
        )
        .map_err(|err| RedDBError::Query(format!("permission denied: {err}")))?;
    auth_store
        .check_grant(
            &ctx,
            crate::auth::privileges::Action::Insert,
            &crate::auth::privileges::Resource::table_from_name(&subscription.target_queue),
        )
        .map_err(|err| RedDBError::Query(format!("permission denied: {err}")))?;
    Ok(())
}

fn audit_subscription_redact_gap(
    runtime: &RedDBRuntime,
    source: &str,
    subscription: &crate::catalog::SubscriptionDescriptor,
) {
    let auth_store = match runtime.inner.auth_store.read().clone() {
        Some(store) if store.iam_authorization_enabled() => store,
        _ => return,
    };
    let (username, role) = match crate::runtime::impl_core::current_auth_identity() {
        Some(identity) => identity,
        None => return,
    };
    let tenant = crate::runtime::impl_core::current_tenant();
    let principal = crate::runtime::execution_context::caller_account(&username);
    let missing = subscription_redact_gap_columns(&auth_store, &principal, source, subscription);
    if missing.is_empty() {
        return;
    }

    let columns = missing.into_iter().collect::<Vec<_>>().join(", ");
    tracing::warn!(
        target: "reddb::operator",
        "subscription_redact_gap: source={} target_queue={} columns=[{}]",
        source,
        subscription.target_queue,
        columns
    );
    let mut event = AuditEvent::builder("subscription_redact_gap")
        .principal(username)
        .source(AuditAuthSource::System)
        .resource(format!(
            "subscription:{}->{}",
            source, subscription.target_queue
        ))
        .outcome(Outcome::Success)
        .field(AuditFieldEscaper::field("source", source))
        .field(AuditFieldEscaper::field(
            "target_queue",
            subscription.target_queue.clone(),
        ))
        .field(AuditFieldEscaper::field(
            "subscription",
            subscription.name.clone(),
        ))
        .field(AuditFieldEscaper::field("columns", columns))
        .field(AuditFieldEscaper::field("role", role.as_str()));
    if let Some(t) = tenant {
        event = event.tenant(t);
    }
    runtime.inner.audit_log.record_event(event.build());
}

fn subscription_redact_gap_columns(
    auth_store: &crate::auth::store::AuthStore,
    principal: &crate::auth::UserId,
    source: &str,
    subscription: &crate::catalog::SubscriptionDescriptor,
) -> BTreeSet<String> {
    let redacted: HashSet<String> = subscription
        .redact_fields
        .iter()
        .map(|field| field.to_ascii_lowercase())
        .collect();
    auth_store
        .effective_policies(principal)
        .iter()
        .flat_map(|policy| policy.statements.iter())
        .filter(|statement| statement.effect == crate::auth::policies::Effect::Deny)
        .filter(|statement| statement.actions.iter().any(action_pattern_matches_select))
        .flat_map(|statement| statement.resources.iter())
        .filter_map(|resource| denied_column_for_source(resource, source))
        .filter(|column| !redact_covers_column(&redacted, source, column))
        .collect()
}

fn action_pattern_matches_select(pattern: &crate::auth::policies::ActionPattern) -> bool {
    match pattern {
        crate::auth::policies::ActionPattern::Wildcard => true,
        crate::auth::policies::ActionPattern::Exact(action) => action == "select",
        crate::auth::policies::ActionPattern::Prefix(prefix) => {
            "select".len() > prefix.len() + 1
                && "select".starts_with(prefix)
                && "select".as_bytes()[prefix.len()] == b':'
        }
    }
}

fn denied_column_for_source(
    resource: &crate::auth::policies::ResourcePattern,
    source: &str,
) -> Option<String> {
    let crate::auth::policies::ResourcePattern::Exact { kind, name } = resource else {
        return None;
    };
    if kind != "column" {
        return None;
    }
    let column = crate::auth::ColumnRef::parse_resource_name(name).ok()?;
    (column.table_resource_name() == source).then_some(column.column)
}

fn redact_covers_column(redacted: &HashSet<String>, source: &str, column: &str) -> bool {
    let column = column.to_ascii_lowercase();
    let qualified = format!("{}.{}", source.to_ascii_lowercase(), column);
    redacted.contains("*") || redacted.contains(&column) || redacted.contains(&qualified)
}

fn subscription_would_create_cycle(
    db: &crate::storage::unified::devx::RedDB,
    source: &str,
    target: &str,
) -> bool {
    let mut graph: HashMap<String, Vec<String>> = HashMap::new();
    for contract in db.collection_contracts() {
        for subscription in contract
            .subscriptions
            .into_iter()
            .filter(|subscription| subscription.enabled)
        {
            graph
                .entry(subscription.source)
                .or_default()
                .push(subscription.target_queue);
        }
    }
    graph
        .entry(source.to_string())
        .or_default()
        .push(target.to_string());

    let mut stack = vec![target.to_string()];
    let mut seen = HashSet::new();
    while let Some(node) = stack.pop() {
        if node == source {
            return true;
        }
        if !seen.insert(node.clone()) {
            continue;
        }
        if let Some(next) = graph.get(&node) {
            stack.extend(next.iter().cloned());
        }
    }
    false
}

pub(crate) fn ensure_event_target_queue_pub(
    runtime: &RedDBRuntime,
    queue: &str,
) -> RedDBResult<()> {
    ensure_event_target_queue(runtime, queue)
}

fn ensure_event_target(
    runtime: &RedDBRuntime,
    subscription: &crate::catalog::SubscriptionDescriptor,
) -> RedDBResult<()> {
    match subscription.target_kind {
        crate::catalog::SubscriptionTargetKind::Queue => {
            ensure_event_target_queue(runtime, &subscription.target_queue)
        }
        crate::catalog::SubscriptionTargetKind::Stream => {
            ensure_event_target_stream(runtime, &subscription.target_queue)
        }
    }
}

fn ensure_event_target_stream(runtime: &RedDBRuntime, stream: &str) -> RedDBResult<()> {
    let store = runtime.inner.db.snapshot().store();
    if store.get_collection(stream).is_some() {
        if let Some(contract) = runtime.inner.db.snapshot().collection_contract_arc(stream) {
            if contract.declared_model != CollectionModel::Stream {
                return Err(RedDBError::Query(format!(
                    "event subscription target '{stream}' exists with model '{}', expected 'stream'",
                    contract.declared_model.core_name()
                )));
            }
        }
        return Ok(());
    }
    let db = runtime.inner.db.snapshot();
    if !polymorphic_resolver::create_if_missing(&db, stream, CollectionModel::Stream)? {
        return Ok(());
    }
    crate::runtime::stream_storage_index::prepare_stream_store(store.as_ref(), stream)?;
    let mut contract = crate::runtime::impl_stream::stream_collection_contract(
        stream,
        None,
        None,
        crate::catalog::StreamConfig::default(),
    );
    contract.origin = crate::physical::ContractOrigin::Implicit;
    runtime
        .inner
        .db
        .snapshot()
        .save_collection_contract(contract)
        .map_err(|err| RedDBError::Internal(err.to_string()))?;
    Ok(())
}

fn ensure_event_target_queue(runtime: &RedDBRuntime, queue: &str) -> RedDBResult<()> {
    let store = runtime.inner.db.snapshot().store();
    if store.get_collection(queue).is_some() {
        return Ok(());
    }
    let db = runtime.inner.db.snapshot();
    if !polymorphic_resolver::create_if_missing(&db, queue, CollectionModel::Queue)? {
        return Ok(());
    }
    crate::runtime::queue_storage_index::prepare_queue(runtime, queue)?;
    runtime
        .inner
        .db
        .snapshot()
        .save_collection_contract(event_queue_collection_contract(queue))
        .map_err(|err| RedDBError::Internal(err.to_string()))?;
    store.set_config_tree(
        &format!("queue.{queue}.mode"),
        &crate::serde_json::Value::String("fanout".to_string()),
    );
    Ok(())
}

fn event_queue_collection_contract(queue: &str) -> crate::physical::CollectionContract {
    let now = current_unix_ms();
    crate::physical::CollectionContract {
        graph_contract: None,
        name: queue.to_string(),
        description: None,
        description_generated: false,
        declared_model: crate::catalog::CollectionModel::Queue,
        schema_mode: crate::catalog::SchemaMode::Dynamic,
        origin: crate::physical::ContractOrigin::Implicit,
        version: 1,
        created_at_unix_ms: now,
        updated_at_unix_ms: now,
        default_ttl_ms: None,
        vector_dimension: None,
        vector_metric: None,
        vector_index_strategy: crate::catalog::VectorIndexStrategy::Standard,
        context_index_fields: Vec::new(),
        declared_columns: Vec::new(),
        table_def: None,
        timestamps_enabled: false,
        context_index_enabled: false,
        metrics_raw_retention_ms: None,
        pg_publications: Vec::new(),
        metrics_rollup_policies: Vec::new(),
        metrics_tenant_identity: None,
        metrics_namespace: None,
        append_only: true,
        subscriptions: Vec::new(),
        analytics_config: Vec::new(),
        session_key: None,
        session_gap_ms: None,
        retention_duration_ms: None,
        retention_column: None,
        analytical_storage: None,

        ai_policy: None,
        stream_config: None,
    }
}

fn column_def_from_ddl(column: &CreateColumnDef) -> RedDBResult<reddb_types::ColumnDef> {
    reddb_engine::catalog::ddl::column_def_from_ddl(column).map_err(RedDBError::Query)
}

fn current_unix_ms() -> u128 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
}

#[cfg(test)]
mod tests {
    use crate::auth::policies::{ActionPattern, Effect, Policy, ResourcePattern, Statement};
    use crate::auth::store::{AuthStore, PrincipalRef};
    use crate::auth::UserId;
    use crate::auth::{AuthConfig, Role};
    use crate::runtime::impl_core::{clear_current_auth_identity, set_current_auth_identity};
    use crate::{RedDBOptions, RedDBRuntime};
    use reddb_types::Value;
    use std::sync::Arc;

    /// The duplicate check read the rows in memory. Checkpointed rows are on
    /// disk, and a table that held duplicates there got its unique index.
    #[test]
    fn a_unique_index_is_refused_over_duplicates_that_are_only_on_disk() {
        let directory = tempfile::tempdir().expect("fixture");
        let runtime = RedDBRuntime::with_options(
            RedDBOptions::persistent(directory.path().join("unique.rdb"))
                .with_memory_budget(32 * 1024 * 1024)
                .with_bounded_disk_residency(true),
        )
        .expect("runtime");
        for table in ["duplicated", "clean"] {
            runtime
                .execute_query(&format!("CREATE TABLE {table} (id TEXT, holder TEXT)"))
                .expect("table");
        }
        runtime
            .execute_query(
                "INSERT INTO duplicated (id, holder) VALUES ('a', 'one'), ('a', 'two'), ('b', 'three')",
            )
            .expect("seed duplicates");
        runtime
            .execute_query("INSERT INTO clean (id, holder) VALUES ('a', 'one'), ('b', 'two')")
            .expect("seed");
        let store = runtime.db().store();
        store.persist().expect("checkpoint");
        for table in ["duplicated", "clean"] {
            let manager = store.get_collection(table).expect("collection");
            assert!(manager.has_backing(), "{table} must be read from disk");
            assert!(
                manager.query_all(|_| true).is_empty(),
                "{table} must have no row in memory"
            );
        }

        let error = runtime
            .execute_query("CREATE UNIQUE INDEX idx_duplicated_id ON duplicated (id)")
            .expect_err("the duplicates are on disk");
        assert!(
            error.to_string().contains("share the same (id) key"),
            "{error}"
        );

        runtime
            .execute_query("CREATE UNIQUE INDEX idx_clean_id ON clean (id)")
            .expect("no duplicates");
        let error = runtime
            .execute_query("INSERT INTO clean (id, holder) VALUES ('a', 'again')")
            .expect_err("a duplicate of a row on disk");
        assert!(error.to_string().contains("idx_clean_id"), "{error}");
    }

    /// `ROLLBACK` did not bring the rows back (B-871).
    #[test]
    fn truncate_in_a_transaction_is_refused_and_keeps_the_rows() {
        use crate::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
        for (kind, fill, read) in [
            (
                "TABLE",
                &[
                    "CREATE TABLE t (id INTEGER PRIMARY KEY) WITH EVENTS TO sent",
                    "INSERT INTO t (id) VALUES (1), (2) SUPPRESS EVENTS",
                ][..],
                "SELECT * FROM t",
            ),
            (
                "DOCUMENT",
                &[
                    "CREATE DOCUMENT t",
                    r#"INSERT INTO t DOCUMENT VALUES ({"id":1}), ({"id":2})"#,
                    "ALTER TABLE t ENABLE EVENTS TO sent",
                ],
                "SELECT * FROM t",
            ),
            (
                "QUEUE",
                &[
                    "CREATE QUEUE sent",
                    "CREATE QUEUE t",
                    "QUEUE PUSH t 'a'",
                    "QUEUE PUSH t 'b'",
                ],
                "QUEUE PEEK t 10",
            ),
        ] {
            let runtime = RedDBRuntime::in_memory().expect("runtime");
            let run = |connection: u64, sql: &str| {
                set_current_connection_id(connection);
                let result = runtime.execute_query(sql);
                clear_current_connection_id();
                result
            };
            let found = |sql: &str| run(2, sql).expect(sql).result.records.len();
            for sql in fill {
                run(2, sql).expect(sql);
            }
            let truncate = format!("TRUNCATE {kind} t");
            for steps in [
                &[truncate.as_str(), "ROLLBACK"][..],
                &[
                    "SAVEPOINT s",
                    &truncate,
                    "ROLLBACK TO SAVEPOINT s",
                    "COMMIT",
                ],
            ] {
                run(1, "BEGIN").expect("begin");
                for sql in steps {
                    let result = run(1, sql);
                    if *sql == truncate && kind != "QUEUE" {
                        let error = result.expect_err(sql).to_string();
                        assert!(error.contains("inside an explicit transaction"), "{error}");
                        assert!(error.contains("DELETE FROM t"), "{error}");
                    } else {
                        result.expect(sql);
                    }
                }
                assert_eq!(found(read), 2, "{kind}: {steps:?}");
                assert_eq!(found("QUEUE PEEK sent 10"), 0, "{kind}: {steps:?}");
            }
            run(1, &truncate).expect("without a transaction");
            assert_eq!(found(read), 0, "{kind}");
        }
    }

    /// `ROLLBACK` did not bring them back (B-876).
    #[test]
    fn drop_in_a_transaction_is_refused_and_keeps_the_values() {
        use crate::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
        let runtime = RedDBRuntime::in_memory().expect("runtime");
        let run = |connection: u64, sql: &str| {
            set_current_connection_id(connection);
            let result = runtime.execute_query(sql);
            clear_current_connection_id();
            result
        };
        for (fill, read, drops) in [
            (
                &[
                    "CREATE TABLE t (id INT, n INT)",
                    "INSERT INTO t (id, n) VALUES (1, 7)",
                ][..],
                "SELECT n FROM t WHERE n = 7",
                &[
                    "ALTER TABLE t DROP COLUMN n",
                    "ALTER TABLE t ADD COLUMN m INT, DROP COLUMN n",
                    "DROP COLLECTION t",
                    "DROP TABLE IF EXISTS t",
                    "DROP TABLE t",
                ][..],
            ),
            (
                &[
                    "CREATE DOCUMENT d",
                    r#"INSERT INTO d DOCUMENT VALUES ({"id":1})"#,
                ],
                "SELECT id FROM d WHERE id = 1",
                &["DROP DOCUMENT d"],
            ),
            (
                &["CREATE QUEUE q", "QUEUE PUSH q 'a'"],
                "QUEUE PEEK q 10",
                &["DROP QUEUE q"],
            ),
            (
                &[
                    "CREATE GRAPH g",
                    "INSERT INTO g NODE (label, name) VALUES ('ana', 'Ana')",
                ],
                "SELECT * FROM g",
                &["DROP GRAPH g"],
            ),
            (
                &[
                    "CREATE VECTOR v DIM 2 METRIC cosine",
                    "INSERT INTO v VECTOR (dense, content) VALUES ([1.0, 0.0], 'a')",
                ],
                "SELECT * FROM v",
                &["DROP VECTOR v"],
            ),
        ] {
            for sql in fill {
                run(2, sql).expect(sql);
            }
            let found = || run(2, read).expect(read).result.records.len();
            for &drop in drops {
                for steps in [
                    &["BEGIN", drop, "ROLLBACK"][..],
                    &[
                        "BEGIN",
                        "SAVEPOINT s",
                        drop,
                        "ROLLBACK TO SAVEPOINT s",
                        "COMMIT",
                    ],
                ] {
                    for sql in steps {
                        let result = run(1, sql);
                        if *sql == drop {
                            let error = result.expect_err(sql).to_string();
                            assert!(error.contains("outside the transaction"), "{error}");
                            // As the drivers' prepared statements run it.
                            let parsed = reddb_rql::parser::parse(sql).expect(sql).query;
                            set_current_connection_id(1);
                            let prepared = runtime.execute_prepared_query(sql, parsed);
                            clear_current_connection_id();
                            let prepared = prepared.expect_err(sql).to_string();
                            // Some definitions can't be prepared at all.
                            assert!(
                                prepared == error
                                    || prepared.contains("execution does not support"),
                                "{prepared}"
                            );
                        } else {
                            result.expect(sql);
                        }
                    }
                    assert_eq!(found(), 1, "{steps:?}");
                }
            }
            let drop = drops.last().expect("statement");
            run(1, drop).expect(drop);
            assert!(run(2, read).is_err(), "{drop}");
        }
        for sql in [
            "CREATE TABLE kept (id INT)",
            "ALTER TABLE kept SET VERSIONED = true",
            "INSERT INTO kept (id) VALUES (1)",
            "CHECKPOINT 'start'",
            "CREATE BRANCH 'side'",
            "CREATE TAG 'first'",
            "BEGIN",
        ] {
            run(1, sql).expect(sql);
        }
        for sql in ["DROP BRANCH 'side'", "DROP TAG 'first'"] {
            let error = run(1, sql).expect_err(sql).to_string();
            assert!(error.contains("outside the transaction"), "{error}");
        }
        for sql in ["ROLLBACK", "DROP BRANCH 'side'", "DROP TAG 'first'"] {
            run(1, sql).expect(sql);
        }
        for sql in [
            "BEGIN",
            "DROP TABLE IF EXISTS missing",
            "CREATE TABLE missing (id INT)",
            "INSERT INTO missing (id) VALUES (1)",
            "ALTER TABLE missing ADD COLUMN n INT",
            "COMMIT",
        ] {
            run(1, sql).expect(sql);
        }
    }

    struct TruncateCase {
        name: &'static str,
        fill: &'static [&'static str],
        /// Inserted after the checkpoint, so it is the only row in memory.
        in_memory: &'static str,
        truncate: &'static str,
        /// Inserted after `TRUNCATE`, with a key that was used before.
        again: &'static str,
        /// Each finds at least one row before `TRUNCATE`, none after it and
        /// one after `again`.
        reads: &'static [(&'static str, &'static str)],
    }

    const TRUNCATE_CASES: &[TruncateCase] = &[
        TruncateCase {
            name: "notes",
            fill: &[
                "CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT, score INTEGER)",
                "CREATE INDEX notes_body ON notes (body) USING HASH",
                "CREATE INDEX notes_score ON notes (score) USING BTREE",
                "INSERT INTO notes (id, body, score) VALUES (1, 'alpha', 10), (2, 'beta', 20)",
                "UPDATE notes SET score = 25 WHERE id = 2",
            ],
            in_memory: "INSERT INTO notes (id, body, score) VALUES (3, 'gamma', 30)",
            truncate: "TRUNCATE TABLE notes",
            again: "INSERT INTO notes (id, body, score) VALUES (1, 'alpha', 11)",
            reads: &[
                ("SELECT COUNT(*) AS total FROM notes", "total"),
                ("SELECT id FROM notes WHERE id = 1", "id"),
                ("SELECT id FROM notes WHERE body = 'alpha'", "id"),
                ("SELECT id FROM notes WHERE score > 5", "id"),
            ],
        },
        TruncateCase {
            name: "logs",
            fill: &[
                "CREATE DOCUMENT logs",
                "CREATE INDEX logs_level ON logs (level) USING HASH",
                r#"INSERT INTO logs DOCUMENT VALUES ({"level":"info","n":1})"#,
                r#"INSERT INTO logs DOCUMENT VALUES ({"level":"warn","n":2})"#,
            ],
            in_memory: r#"INSERT INTO logs DOCUMENT VALUES ({"level":"info","n":3})"#,
            truncate: "TRUNCATE DOCUMENT logs",
            again: r#"INSERT INTO logs DOCUMENT VALUES ({"level":"info","n":4})"#,
            reads: &[
                ("SELECT COUNT(*) AS total FROM logs", "total"),
                ("SELECT n FROM logs WHERE level = 'info'", "n"),
            ],
        },
        TruncateCase {
            name: "settings",
            fill: &[
                "CREATE KV settings",
                "KV PUT settings.color = 'red'",
                "KV PUT settings.size = 'big'",
            ],
            in_memory: "KV PUT settings.shape = 'round'",
            truncate: "TRUNCATE KV settings",
            again: "KV PUT settings.color = 'blue'",
            reads: &[
                ("SELECT COUNT(*) AS total FROM settings", "total"),
                ("KV GET settings.color", "value"),
            ],
        },
        TruncateCase {
            name: "people",
            fill: &[
                "CREATE GRAPH people",
                "INSERT INTO people NODE (label, name) VALUES ('person', 'ana')",
                "INSERT INTO people NODE (label, name) VALUES ('person', 'bia')",
            ],
            in_memory: "INSERT INTO people NODE (label, name) VALUES ('person', 'caio')",
            truncate: "TRUNCATE GRAPH people",
            again: "INSERT INTO people NODE (label, name) VALUES ('person', 'ana')",
            reads: &[
                ("SELECT COUNT(*) AS total FROM people", "total"),
                ("SELECT name FROM people WHERE name = 'ana'", "name"),
            ],
        },
        TruncateCase {
            name: "faces",
            fill: &[
                "CREATE VECTOR faces DIM 3 METRIC cosine",
                "INSERT INTO faces VECTOR (embedding, content) VALUES ([1.0, 0.0, 0.0], 'one')",
                "INSERT INTO faces VECTOR (embedding, content) VALUES ([0.0, 1.0, 0.0], 'two')",
            ],
            in_memory:
                "INSERT INTO faces VECTOR (embedding, content) VALUES ([0.0, 0.0, 1.0], 'three')",
            truncate: "TRUNCATE VECTOR faces",
            again: "INSERT INTO faces VECTOR (embedding, content) VALUES ([1.0, 0.0, 0.0], 'four')",
            reads: &[
                ("SELECT COUNT(*) AS total FROM faces", "total"),
                (
                    "VECTOR SEARCH faces SIMILAR TO [1.0, 0.0, 0.0] LIMIT 5",
                    "content",
                ),
                (
                    "VECTOR SEARCH faces SIMILAR TO [1.0, 0.0, 0.0] MODE EXACT LIMIT 5",
                    "content",
                ),
            ],
        },
        TruncateCase {
            name: "cpu",
            fill: &[
                "CREATE TIMESERIES cpu RETENTION 9000 d",
                "INSERT INTO cpu (timestamp, metric, value) \
                 VALUES (1790000000000000000, 'load', 1), (1790000001000000000, 'load', 2)",
            ],
            in_memory: "INSERT INTO cpu (timestamp, metric, value) \
                        VALUES (1790000002000000000, 'load', 3)",
            truncate: "TRUNCATE TIMESERIES cpu",
            again: "INSERT INTO cpu (timestamp, metric, value) \
                    VALUES (1790000000000000000, 'load', 4)",
            reads: &[
                ("SELECT COUNT(*) AS total FROM cpu", "total"),
                ("SELECT value FROM cpu WHERE metric = 'load'", "value"),
            ],
        },
    ];

    /// Rows with a value in `column`, or the number that a `COUNT` gave.
    fn rows_found(runtime: &RedDBRuntime, sql: &str, column: &str) -> i64 {
        let found = runtime
            .execute_query(sql)
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
        let mut values = found
            .result
            .records
            .iter()
            .filter_map(|record| record.get(column))
            .filter(|value| !matches!(value, Value::Null));
        if column == "total" {
            return values.next().and_then(Value::as_integer).expect("a count");
        }
        i64::try_from(values.count()).expect("few rows")
    }

    /// `TRUNCATE` looked for rows in memory only. It kept the ones that a
    /// checkpoint had moved to disk and still reported success.
    #[test]
    fn b320_truncate_removes_rows_on_disk_and_in_memory() {
        for case in TRUNCATE_CASES {
            for restart_first in [false, true] {
                let directory = tempfile::tempdir().expect("fixture");
                let open = || {
                    RedDBRuntime::with_options(
                        RedDBOptions::persistent(directory.path().join("truncate.rdb"))
                            .with_memory_budget(64 * 1024 * 1024)
                            .with_bounded_disk_residency(true),
                    )
                    .expect("runtime")
                };
                let run = |runtime: &RedDBRuntime, sql: &str| {
                    runtime
                        .execute_query(sql)
                        .unwrap_or_else(|error| panic!("{sql}: {error}"));
                };
                let all_find = |runtime: &RedDBRuntime, expected: i64, when: &str| {
                    for (sql, column) in case.reads {
                        assert_eq!(
                            rows_found(runtime, sql, column),
                            expected,
                            "{when}, restart first: {restart_first}: {sql}"
                        );
                    }
                };

                let mut runtime = open();
                for sql in case.fill {
                    run(&runtime, sql);
                }
                runtime.checkpoint().expect("checkpoint");
                if restart_first {
                    drop(runtime);
                    runtime = open();
                }
                let rows = runtime
                    .db()
                    .store()
                    .get_collection(case.name)
                    .expect("collection");
                assert!(rows.has_backing(), "{} must be on disk", case.name);
                assert!(
                    rows.query_all(|_| true).is_empty(),
                    "{} must have no row in memory",
                    case.name
                );
                drop(rows);
                run(&runtime, case.in_memory);
                for (sql, column) in case.reads {
                    assert!(rows_found(&runtime, sql, column) > 0, "before: {sql}");
                }

                run(&runtime, case.truncate);
                all_find(&runtime, 0, "after TRUNCATE");
                drop(runtime);
                let runtime = open();
                all_find(&runtime, 0, "after TRUNCATE and a restart");

                run(&runtime, case.again);
                all_find(&runtime, 1, "after a new row");
                runtime.checkpoint().expect("checkpoint the new row");
                drop(runtime);
                all_find(&open(), 1, "after a new row, a checkpoint and a restart");
            }
        }
    }

    fn make_allow_policy(id: &str, action: &str, collection: &str) -> Policy {
        Policy {
            id: id.to_string(),
            version: 1,
            tenant: None,
            created_at: 0,
            updated_at: 0,
            statements: vec![Statement {
                sid: None,
                effect: Effect::Allow,
                actions: vec![ActionPattern::Exact(action.to_string())],
                resources: vec![ResourcePattern::Exact {
                    kind: "collection".to_string(),
                    name: collection.to_string(),
                }],
                condition: None,
            }],
        }
    }

    fn wire_auth_store(rt: &RedDBRuntime) -> Arc<AuthStore> {
        let store = Arc::new(AuthStore::new(AuthConfig::default()));
        *rt.inner.auth_store.write() = Some(store.clone());
        rt.inner
            .auth_store_present
            .store(true, std::sync::atomic::Ordering::Release);
        store
    }

    #[test]
    fn drop_denied_without_iam_policy() {
        let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
        rt.execute_query("CREATE TABLE foo (id INT)").unwrap();
        let store = wire_auth_store(&rt);
        // Put a select-only policy so IAM mode activates, but give alice no drop policy.
        let select_only = Policy {
            id: "select-only".to_string(),
            version: 1,
            tenant: None,
            created_at: 0,
            updated_at: 0,
            statements: vec![Statement {
                sid: None,
                effect: Effect::Allow,
                actions: vec![ActionPattern::Exact("select".to_string())],
                resources: vec![ResourcePattern::Wildcard],
                condition: None,
            }],
        };
        store.put_policy_internal(select_only).unwrap();
        let alice = UserId::from_parts(None, "alice");
        store
            .attach_policy(PrincipalRef::User(alice), "select-only")
            .unwrap();
        set_current_auth_identity("alice".to_string(), Role::Write);
        let err = rt.execute_query("DROP TABLE foo").unwrap_err();
        clear_current_auth_identity();
        assert!(
            format!("{err}").contains("denied by IAM policy"),
            "got: {err}"
        );
    }

    #[test]
    fn drop_allowed_with_explicit_iam_policy() {
        let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
        rt.execute_query("CREATE TABLE bar (id INT)").unwrap();
        let store = wire_auth_store(&rt);
        let policy = make_allow_policy("allow-drop-bar", "drop", "bar");
        store.put_policy_internal(policy).unwrap();
        let bob = UserId::from_parts(None, "bob");
        store
            .attach_policy(PrincipalRef::User(bob), "allow-drop-bar")
            .unwrap();
        set_current_auth_identity("bob".to_string(), Role::Write);
        rt.execute_query("DROP TABLE bar").unwrap();
        clear_current_auth_identity();
    }

    #[test]
    fn drop_allowed_with_wildcard_iam_policy() {
        let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
        rt.execute_query("CREATE TABLE baz (id INT)").unwrap();
        let store = wire_auth_store(&rt);
        let policy = Policy {
            id: "allow-drop-all".to_string(),
            version: 1,
            tenant: None,
            created_at: 0,
            updated_at: 0,
            statements: vec![Statement {
                sid: None,
                effect: Effect::Allow,
                actions: vec![ActionPattern::Exact("drop".to_string())],
                resources: vec![ResourcePattern::Wildcard],
                condition: None,
            }],
        };
        store.put_policy_internal(policy).unwrap();
        let carl = UserId::from_parts(None, "carl");
        store
            .attach_policy(PrincipalRef::User(carl), "allow-drop-all")
            .unwrap();
        set_current_auth_identity("carl".to_string(), Role::Write);
        rt.execute_query("DROP TABLE baz").unwrap();
        clear_current_auth_identity();
    }

    #[test]
    fn truncate_denied_without_iam_policy() {
        let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
        rt.execute_query("CREATE TABLE qux (id INT)").unwrap();
        let store = wire_auth_store(&rt);
        // Acceptance #2 (#712 / S5A): in `policy_only` mode a
        // principal with no matching policy is denied even if their
        // role would have permitted the action. The pre-#712 default
        // of "no policy → deny" only holds under `policy_only`, so
        // pin the mode explicitly here so the assertion holds
        // regardless of the construction-time default.
        store
            .set_enforcement_mode(crate::auth::enforcement_mode::PolicyEnforcementMode::PolicyOnly);
        // A policy exists (IAM active) but gives no truncate right.
        let select_only = Policy {
            id: "select-only-2".to_string(),
            version: 1,
            tenant: None,
            created_at: 0,
            updated_at: 0,
            statements: vec![Statement {
                sid: None,
                effect: Effect::Allow,
                actions: vec![ActionPattern::Exact("select".to_string())],
                resources: vec![ResourcePattern::Wildcard],
                condition: None,
            }],
        };
        store.put_policy_internal(select_only).unwrap();
        let dana = UserId::from_parts(None, "dana");
        store
            .attach_policy(PrincipalRef::User(dana), "select-only-2")
            .unwrap();
        set_current_auth_identity("dana".to_string(), Role::Write);
        let err = rt.execute_query("TRUNCATE TABLE qux").unwrap_err();
        clear_current_auth_identity();
        assert!(
            format!("{err}").contains("denied by IAM policy"),
            "got: {err}"
        );
    }

    #[test]
    fn truncate_table_clears_rows_and_preserves_schema_and_indexes() {
        let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
        rt.execute_query("CREATE TABLE users (id INT, name TEXT)")
            .unwrap();
        rt.execute_query("INSERT INTO users (id, name) VALUES (1, 'ana'), (2, 'bob')")
            .unwrap();
        rt.execute_query("CREATE INDEX idx_users_id ON users (id) USING HASH")
            .unwrap();

        let truncated = rt.execute_query("TRUNCATE TABLE users").unwrap();
        assert_eq!(truncated.statement_type, "truncate");
        assert_eq!(truncated.affected_rows, 0);

        let empty = rt.execute_query("SELECT id FROM users").unwrap();
        assert!(empty.result.records.is_empty());

        rt.execute_query("INSERT INTO users (id, name) VALUES (3, 'cy')")
            .unwrap();
        let selected = rt
            .execute_query("SELECT name FROM users WHERE id = 3")
            .unwrap();
        let name = selected.result.records[0].get("name").unwrap();
        assert_eq!(name, &Value::text("cy"));
        assert!(rt.db().collection_contract("users").is_some());
        assert!(rt
            .inner
            .index_store
            .list_indices("users")
            .iter()
            .any(|index| index.name == "idx_users_id"));
    }

    #[test]
    fn truncate_collection_is_polymorphic_and_typed_mismatch_fails() {
        let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
        rt.execute_query("CREATE QUEUE tasks").unwrap();
        rt.execute_query("QUEUE PUSH tasks {'job':'a'}").unwrap();

        let err = rt.execute_query("TRUNCATE TABLE tasks").unwrap_err();
        assert!(format!("{err}").contains("model mismatch: expected table, got queue"));

        rt.execute_query("TRUNCATE COLLECTION tasks").unwrap();
        let len = rt.execute_query("QUEUE LEN tasks").unwrap();
        assert_eq!(
            len.result.records[0].get("len"),
            Some(&Value::UnsignedInteger(0))
        );
    }

    #[test]
    fn truncate_system_schema_is_read_only() {
        let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
        let err = rt
            .execute_query("TRUNCATE COLLECTION red.collections")
            .unwrap_err();
        assert!(format!("{err}").contains("system schema is read-only"));
    }

    // ── #302 / #310: TRUNCATE / DROP single-event semantics ────────────────

    fn queue_payloads(rt: &RedDBRuntime, queue: &str) -> Vec<crate::json::Value> {
        let result = rt
            .execute_query(&format!("QUEUE PEEK {queue} 100"))
            .expect("peek queue");
        result
            .result
            .records
            .iter()
            .map(
                |record| match record.get("payload").expect("payload column") {
                    Value::Json(bytes) => crate::json::from_slice(bytes).expect("json payload"),
                    other => panic!("expected JSON queue payload, got {other:?}"),
                },
            )
            .collect()
    }

    /// `TRUNCATE users` on an event-enabled collection emits exactly 1
    /// `truncate` event, not one delete event per row.
    #[test]
    fn truncate_event_enabled_table_emits_single_truncate_event() {
        let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
        rt.execute_query("CREATE TABLE users (id INT, name TEXT) WITH EVENTS TO users_events")
            .unwrap();
        rt.execute_query(
            "INSERT INTO users (id, name) VALUES (1, 'alice'), (2, 'bob'), (3, 'carol')",
        )
        .unwrap();

        // Drain the 3 insert events so we start clean.
        rt.execute_query("QUEUE POP users_events COUNT 10").unwrap();

        rt.execute_query("TRUNCATE TABLE users").unwrap();

        let events = queue_payloads(&rt, "users_events");
        // Must be exactly 1 truncate event, not 3 delete events.
        assert_eq!(
            events.len(),
            1,
            "expected 1 truncate event, got {}",
            events.len()
        );
        let ev = events[0].as_object().expect("event is object");
        assert_eq!(
            ev.get("op").and_then(crate::json::Value::as_str),
            Some("truncate")
        );
        assert_eq!(
            ev.get("collection").and_then(crate::json::Value::as_str),
            Some("users")
        );
        assert_eq!(
            ev.get("entities_count")
                .and_then(crate::json::Value::as_u64),
            Some(3)
        );
        assert!(ev.get("ts").and_then(crate::json::Value::as_u64).is_some());
        assert!(ev.get("lsn").and_then(crate::json::Value::as_u64).is_some());
        assert!(ev
            .get("event_id")
            .and_then(crate::json::Value::as_str)
            .is_some_and(|s| !s.is_empty()));
    }

    /// `TRUNCATE users` on a collection without event subscription emits no events.
    #[test]
    fn truncate_no_events_collection_emits_nothing() {
        let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
        rt.execute_query("CREATE TABLE plain (id INT, val TEXT)")
            .unwrap();
        rt.execute_query("INSERT INTO plain (id, val) VALUES (1, 'a'), (2, 'b')")
            .unwrap();
        // No EVENTS subscription — truncate must work without touching any queue.
        rt.execute_query("TRUNCATE TABLE plain").unwrap();
        // No crash, no queue to check. Just verify truncation happened.
        let rows = rt.execute_query("SELECT id FROM plain").unwrap();
        assert!(rows.result.records.is_empty());
    }

    /// `DROP TABLE users` on an event-enabled collection emits exactly 1
    /// `collection_dropped` event. The subscription is removed from the
    /// source contract but the target queue is preserved for consumer drain.
    #[test]
    fn drop_event_enabled_table_emits_single_collection_dropped_event() {
        let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
        rt.execute_query("CREATE TABLE users (id INT, name TEXT) WITH EVENTS TO users_events")
            .unwrap();
        rt.execute_query("INSERT INTO users (id, name) VALUES (1, 'alice'), (2, 'bob')")
            .unwrap();

        // Drain insert events so we start clean.
        rt.execute_query("QUEUE POP users_events COUNT 10").unwrap();

        rt.execute_query("DROP TABLE users").unwrap();

        // Queue must still exist with 1 collection_dropped event.
        let events = queue_payloads(&rt, "users_events");
        assert_eq!(
            events.len(),
            1,
            "expected 1 collection_dropped event, got {}",
            events.len()
        );
        let ev = events[0].as_object().expect("event is object");
        assert_eq!(
            ev.get("op").and_then(crate::json::Value::as_str),
            Some("collection_dropped")
        );
        assert_eq!(
            ev.get("collection").and_then(crate::json::Value::as_str),
            Some("users")
        );
        assert_eq!(
            ev.get("final_entities_count")
                .and_then(crate::json::Value::as_u64),
            Some(2)
        );
        assert!(ev.get("ts").and_then(crate::json::Value::as_u64).is_some());
        assert!(ev.get("lsn").and_then(crate::json::Value::as_u64).is_some());
        assert!(ev
            .get("event_id")
            .and_then(crate::json::Value::as_str)
            .is_some_and(|s| !s.is_empty()));

        // Source collection is gone.
        let err = rt.execute_query("SELECT id FROM users").unwrap_err();
        assert!(
            format!("{err}").contains("users"),
            "expected not-found error"
        );
    }

    /// `DROP TABLE users` on a collection without event subscription works
    /// normally with no event emitted.
    #[test]
    fn drop_no_events_collection_emits_nothing() {
        let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
        rt.execute_query("CREATE TABLE plain (id INT, val TEXT)")
            .unwrap();
        rt.execute_query("INSERT INTO plain (id, val) VALUES (1, 'a')")
            .unwrap();
        rt.execute_query("DROP TABLE plain").unwrap();
        // No crash and collection is gone.
        let err = rt.execute_query("SELECT id FROM plain").unwrap_err();
        assert!(format!("{err}").contains("plain"));
    }

    // ── #297: ops_filter + WHERE filter ────────────────────────────────────

    /// `WITH EVENTS (INSERT)` — UPDATE and DELETE events must NOT be emitted.
    #[test]
    fn ops_filter_insert_only_ignores_update_and_delete() {
        let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
        rt.execute_query(
            "CREATE TABLE items (id INT, val TEXT) WITH EVENTS (INSERT) TO items_events",
        )
        .unwrap();
        rt.execute_query("INSERT INTO items (id, val) VALUES (1, 'a')")
            .unwrap();
        rt.execute_query("UPDATE items SET val = 'b' WHERE id = 1")
            .unwrap();
        rt.execute_query("DELETE FROM items WHERE id = 1").unwrap();

        let events = queue_payloads(&rt, "items_events");
        // Only the INSERT should have fired.
        assert_eq!(
            events.len(),
            1,
            "expected 1 insert event, got {}",
            events.len()
        );
        assert_eq!(
            events[0]
                .as_object()
                .unwrap()
                .get("op")
                .and_then(crate::json::Value::as_str),
            Some("insert")
        );
    }

    /// `WITH EVENTS WHERE status = 'active'` — only rows matching the predicate generate events.
    #[test]
    fn where_filter_skips_rows_that_do_not_match() {
        let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
        rt.execute_query(
            "CREATE TABLE users (id INT, status TEXT) WITH EVENTS WHERE status = 'active' TO users_events",
        )
        .unwrap();

        // This row should generate an event.
        rt.execute_query("INSERT INTO users (id, status) VALUES (1, 'active')")
            .unwrap();
        // This row should NOT generate an event.
        rt.execute_query("INSERT INTO users (id, status) VALUES (2, 'inactive')")
            .unwrap();

        let events = queue_payloads(&rt, "users_events");
        assert_eq!(
            events.len(),
            1,
            "expected 1 event (only active), got {}",
            events.len()
        );
        let ev = events[0].as_object().unwrap();
        assert_eq!(
            ev.get("op").and_then(crate::json::Value::as_str),
            Some("insert")
        );
        let after = ev.get("after").unwrap().as_object().unwrap();
        assert_eq!(
            after.get("status").and_then(crate::json::Value::as_str),
            Some("active")
        );
    }

    /// `WITH EVENTS (INSERT, UPDATE) WHERE status = 'active'` — combination functional.
    #[test]
    fn ops_filter_and_where_filter_combined() {
        let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
        rt.execute_query(
            "CREATE TABLE items (id INT, status TEXT) WITH EVENTS (INSERT, UPDATE) WHERE status = 'active' TO items_events",
        )
        .unwrap();

        // INSERT active → event
        rt.execute_query("INSERT INTO items (id, status) VALUES (1, 'active')")
            .unwrap();
        // INSERT inactive → no event
        rt.execute_query("INSERT INTO items (id, status) VALUES (2, 'inactive')")
            .unwrap();
        // UPDATE row 1 to inactive → after = inactive, no event
        rt.execute_query("UPDATE items SET status = 'inactive' WHERE id = 1")
            .unwrap();
        // DELETE → ops_filter excludes it
        rt.execute_query("DELETE FROM items WHERE id = 2").unwrap();

        let events = queue_payloads(&rt, "items_events");
        // Only the first INSERT (active) fires; UPDATE result is inactive so skipped; DELETE excluded by ops_filter.
        assert_eq!(
            events.len(),
            1,
            "expected 1 event, got {}: {events:?}",
            events.len()
        );
        assert_eq!(
            events[0]
                .as_object()
                .unwrap()
                .get("op")
                .and_then(crate::json::Value::as_str),
            Some("insert")
        );
    }

    /// WHERE filter on DELETE events — the before-state (pre-image) is evaluated.
    #[test]
    fn where_filter_on_delete_checks_before_state() {
        let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
        rt.execute_query(
            "CREATE TABLE users (id INT, status TEXT) WITH EVENTS (DELETE) WHERE status = 'active' TO users_events",
        )
        .unwrap();

        rt.execute_query("INSERT INTO users (id, status) VALUES (1, 'active'), (2, 'inactive')")
            .unwrap();

        // Delete active row → event (before-state was active)
        rt.execute_query("DELETE FROM users WHERE id = 1").unwrap();
        // Delete inactive row → no event (before-state was inactive)
        rt.execute_query("DELETE FROM users WHERE id = 2").unwrap();

        let events = queue_payloads(&rt, "users_events");
        assert_eq!(
            events.len(),
            1,
            "expected 1 delete event, got {}",
            events.len()
        );
        let ev = events[0].as_object().unwrap();
        assert_eq!(
            ev.get("op").and_then(crate::json::Value::as_str),
            Some("delete")
        );
    }

    /// A document reports the same events whether its body is kept as JSON text
    /// or in the binary form, also with a condition on one of its fields.
    #[test]
    fn b512_text_and_binary_documents_send_the_same_events() {
        for (condition, updated) in [
            ("", 3),
            ("WHERE org = 'x'", 1),
            ("WHERE org <> 'x'", 1),
            ("WHERE org IS NULL", 1),
            ("WHERE n > 6", 3),
        ] {
            let mut answers = Vec::new();
            for binary in [false, true] {
                let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
                for sql in [
                    "CREATE DOCUMENT docs".to_string(),
                    format!("SET CONFIG storage.binary_document_body = {binary}"),
                    format!("ALTER TABLE docs ENABLE EVENTS {condition} TO docs_events"),
                    r#"INSERT INTO docs DOCUMENT VALUES ({"code":1,"org":"x","n":5}), ({"code":2,"org":"y","n":7}), ({"code":3,"n":6})"#.to_string(),
                    "UPDATE docs SET n = n + 10".to_string(),
                    "DELETE FROM docs WHERE code = 1".to_string(),
                ] {
                    rt.execute_query(&sql)
                        .unwrap_or_else(|err| panic!("{sql}: {err}"));
                }
                let events: Vec<_> = queue_payloads(&rt, "docs_events")
                    .into_iter()
                    .map(|event| {
                        // The default form repeats the fields that an UPDATE
                        // changed next to the body, the text form does not.
                        let part = |name: &str| {
                            let row = event.get(name)?;
                            row.get("body").or(Some(row)).cloned()
                        };
                        (
                            part("op").and_then(|op| op.as_str().map(String::from)),
                            part("before"),
                            part("after"),
                        )
                    })
                    .collect();
                assert_eq!(
                    events
                        .iter()
                        .filter(|event| event.0.as_deref() == Some("update"))
                        .count(),
                    updated,
                    "binary {binary}, {condition:?}: {events:?}"
                );
                answers.push(events);
            }
            assert_eq!(answers[0], answers[1], "{condition:?}");
        }
    }

    // ── #301: schema evolution OperatorEvent on ALTER ───────────────────────

    /// ADD COLUMN on event-enabled table must succeed (OperatorEvent is best-effort).
    #[test]
    fn alter_add_column_on_event_enabled_table_succeeds() {
        let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
        rt.execute_query("CREATE TABLE users (id INT, name TEXT) WITH EVENTS TO users_events")
            .unwrap();
        // Must not error — OperatorEvent emission is best-effort (no global sink in tests).
        rt.execute_query("ALTER TABLE users ADD COLUMN phone TEXT")
            .unwrap();
        // The column is now in the contract.
        let contract = rt.db().collection_contract("users").unwrap();
        assert!(
            contract.declared_columns.iter().any(|c| c.name == "phone"),
            "phone column should be in contract"
        );
        // Subscription still enabled after the alter.
        assert!(
            contract.subscriptions.iter().any(|s| s.enabled),
            "subscription should remain enabled"
        );
    }

    /// Rows inserted together after ADD COLUMN keep the new column's values,
    /// in memory and after a checkpoint and a reopen; a row inserted before
    /// it reads NULL there and joins the NULL group of a GROUP BY.
    #[test]
    fn rows_inserted_together_after_add_column_keep_its_values() {
        let directory = tempfile::tempdir().expect("directory");
        let path = directory.path().join("alter.rdb");
        let values = |rt: &RedDBRuntime| {
            let result = rt
                .execute_query("SELECT id, e FROM t ORDER BY id")
                .expect("select");
            result
                .result
                .records
                .iter()
                .map(|record| {
                    let text = |name: &str| match record.get(name) {
                        Some(Value::Text(text)) => Some(text.to_string()),
                        Some(Value::Null) | None => None,
                        other => panic!("{name}: {other:?}"),
                    };
                    (text("id").expect("id"), text("e"))
                })
                .collect::<Vec<_>>()
        };
        let groups = |rt: &RedDBRuntime, sql: &str| {
            let result = rt.execute_query(sql).expect(sql);
            let mut groups = result
                .result
                .records
                .iter()
                .map(|record| {
                    let e = match record.get("e") {
                        Some(Value::Text(text)) => Some(text.to_string()),
                        Some(Value::Null) | None => None,
                        other => panic!("e: {other:?}"),
                    };
                    let n = match record.get("n").or_else(|| record.get("COUNT(*)")) {
                        Some(Value::Integer(n)) => *n as u64,
                        Some(Value::UnsignedInteger(n)) => *n,
                        Some(Value::BigInt(n)) => *n as u64,
                        other => panic!("n: {other:?}"),
                    };
                    (e, n)
                })
                .collect::<Vec<_>>();
            groups.sort();
            groups
        };
        let expected = vec![
            ("1".to_string(), None),
            ("2".to_string(), Some("v2".to_string())),
            ("3".to_string(), None),
            ("4".to_string(), Some("v4".to_string())),
        ];
        let expected_groups = vec![
            (None, 2),
            (Some("v2".to_string()), 1),
            (Some("v4".to_string()), 1),
        ];
        {
            let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).unwrap();
            for sql in [
                "CREATE TABLE t (id TEXT PRIMARY KEY, g TEXT)",
                "INSERT INTO t (id, g) VALUES ('0', 'x'), ('1', 'x')",
                "DELETE FROM t WHERE id = '0'",
                "ALTER TABLE t ADD COLUMN e TEXT",
                "INSERT INTO t (id, g, e) VALUES ('2', 'x', 'v2'), ('3', 'x', NULL), \
                 ('4', 'x', 'v4')",
            ] {
                rt.execute_query(sql).expect(sql);
            }
            assert_eq!(values(&rt), expected, "in memory");
            assert_eq!(
                groups(&rt, "SELECT e, COUNT(*) AS n FROM t GROUP BY e"),
                expected_groups
            );
            assert_eq!(
                groups(&rt, "SELECT g, e, COUNT(*) AS n FROM t GROUP BY g, e"),
                expected_groups
            );
            rt.checkpoint().expect("checkpoint");
        }
        let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).unwrap();
        assert_eq!(values(&rt), expected, "after a reopen");
        assert_eq!(
            groups(&rt, "SELECT g, e, COUNT(*) AS n FROM t GROUP BY g, e"),
            expected_groups
        );
    }

    /// DROP COLUMN on event-enabled table must succeed; non-column ALTERs
    /// (like ENABLE ROW LEVEL SECURITY) must also succeed without emitting.
    #[test]
    fn alter_drop_column_and_rls_on_event_enabled_table_succeeds() {
        let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
        rt.execute_query(
            "CREATE TABLE items (id INT, secret TEXT, status TEXT) WITH EVENTS TO items_events",
        )
        .unwrap();
        // DROP COLUMN — schema change event path exercises, must not error.
        rt.execute_query("ALTER TABLE items DROP COLUMN secret")
            .unwrap();
        let contract = rt.db().collection_contract("items").unwrap();
        assert!(
            !contract.declared_columns.iter().any(|c| c.name == "secret"),
            "secret column should be removed"
        );
        // ENABLE RLS — non-column op, no schema-change event (coverage).
        rt.execute_query("ALTER TABLE items ENABLE ROW LEVEL SECURITY")
            .unwrap();
        // Collection and subscription still intact.
        assert!(
            contract.subscriptions.iter().any(|s| s.enabled),
            "subscription should remain enabled"
        );
    }

    /// Slice G (#675) — every newly-created `CollectionModel::Vector`
    /// collection is marked `vector.turbo` and gains a materialised
    /// `TurboCollectionState`. The marker is what the SEARCH/INSERT
    /// hot paths read to branch between TurboQuant and the legacy
    /// brute-force fallback.
    #[test]
    fn create_vector_marks_collection_as_turbo_baseline() {
        let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
        rt.execute_query("CREATE VECTOR embeddings DIM 4").unwrap();
        let db = rt.db();
        assert!(
            crate::runtime::vector_turbo_kind::is_turbo_for_db(&db, "embeddings"),
            "new vector collections must declare VectorIndexStrategy::Turbo on contract"
        );
        assert!(
            !crate::runtime::vector_turbo_kind::is_turbo(&db.store(), "embeddings"),
            "ADR 0087: new vector collections must not write hidden red.config kind markers"
        );
        assert!(
            db.turbo_state("embeddings").is_some(),
            "turbo_state must materialise after CREATE VECTOR"
        );
    }

    /// Non-vector collections must NOT be turbo-marked. Guards against
    /// the always-baseline change accidentally leaking the marker onto
    /// CREATE TABLE / CREATE DOCUMENT / etc.
    #[test]
    fn create_table_does_not_mark_turbo() {
        let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
        rt.execute_query("CREATE TABLE plain (id INT)").unwrap();
        let db = rt.db();
        assert!(
            !crate::runtime::vector_turbo_kind::is_turbo_for_db(&db, "plain"),
            "non-vector collections must not gain the turbo strategy"
        );
        assert!(db.turbo_state("plain").is_none());
    }

    /// `CREATE COLLECTION KIND vector.turbo` records `VectorIndexStrategy::Turbo`
    /// on `CollectionContract` without writing hidden `red.config` markers.
    #[test]
    fn create_collection_kind_vector_turbo_still_marked() {
        let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
        rt.execute_query("CREATE COLLECTION turbo_v KIND vector.turbo DIM 4")
            .unwrap();
        let db = rt.db();
        assert!(crate::runtime::vector_turbo_kind::is_turbo_for_db(
            &db, "turbo_v"
        ));
        assert!(!crate::runtime::vector_turbo_kind::is_turbo(
            &db.store(),
            "turbo_v"
        ));
        assert!(db.turbo_state("turbo_v").is_some());
    }

    /// ADR 0087: `KIND blockchain` / `KIND ledger` records `TableProfile::Ledger`
    /// on `CollectionContract` (zero `red.config` kind marker), surfaces
    /// `profile = 'ledger'` in `red.collections`, and `KIND stream` creates
    /// `CollectionModel::Stream`.
    #[test]
    fn create_collection_kind_ledger_and_stream_persist_on_contract() {
        let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
        rt.execute_query("CREATE COLLECTION audit_chain KIND blockchain")
            .unwrap();
        rt.execute_query("CREATE COLLECTION event_log KIND stream")
            .unwrap();
        let db = rt.db();
        let ledger_contract = db.collection_contract("audit_chain").unwrap();
        assert!(ledger_contract.is_ledger());
        assert!(ledger_contract.append_only);
        assert!(crate::runtime::blockchain_kind::is_chain_for_db(
            &db,
            "audit_chain"
        ));
        assert!(
            !crate::runtime::blockchain_kind::is_chain(&db.store(), "audit_chain"),
            "ADR 0087: ledger collections must not write hidden red.config kind markers"
        );
        let stream_contract = db.collection_contract("event_log").unwrap();
        assert_eq!(
            stream_contract.declared_model,
            crate::catalog::CollectionModel::Stream
        );
        assert!(stream_contract.append_only);

        let res = rt
            .execute_query(
                "SELECT name, model, profile, traits FROM red.collections \
                 WHERE name IN ('audit_chain', 'event_log') ORDER BY name",
            )
            .unwrap();
        assert_eq!(res.result.records.len(), 2);
        assert_eq!(
            res.result.records[0].get("model"),
            Some(&reddb_types::Value::text("table"))
        );
        assert_eq!(
            res.result.records[0].get("profile"),
            Some(&reddb_types::Value::text("ledger"))
        );
        assert_eq!(
            res.result.records[1].get("model"),
            Some(&reddb_types::Value::text("stream"))
        );
        assert_eq!(
            res.result.records[1].get("profile"),
            Some(&reddb_types::Value::text("standard"))
        );
    }

    /// Issue #1271: a declared AI policy is persisted in the catalog and
    /// reads back identical via the collection contract (introspection).
    #[test]
    fn create_table_persists_and_introspects_ai_policy() {
        use crate::catalog::{ModerateDegradedMode, ModerateRejectAction};
        let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
        rt.execute_query(
            "CREATE TABLE posts (id INT, title TEXT, body TEXT, photo TEXT) WITH ( \
               EMBED (fields = ('title', 'body'), provider = 'openai', model = 'text-embedding-3-small'), \
               MODERATE (fields = ('body'), provider = 'openai', model = 'omni-moderation-latest', sync = true, degraded = closed, on_reject = flag), \
               VISION (image_field = 'photo', outputs = ('caption'), provider = 'openai', model = 'gpt-4o') \
             )",
        )
        .expect("create table with ai policy");

        let contracts = rt.db().collection_contracts();
        let contract = contracts
            .iter()
            .find(|c| c.name == "posts")
            .expect("contract persisted");
        let policy = contract.ai_policy.as_ref().expect("ai policy persisted");

        let embed = policy.embed.as_ref().expect("embed");
        assert_eq!(embed.fields, vec!["title".to_string(), "body".to_string()]);
        assert_eq!(embed.model, "text-embedding-3-small");

        let moderate = policy.moderate.as_ref().expect("moderate");
        assert!(moderate.sync_gate);
        assert_eq!(moderate.degraded_mode, ModerateDegradedMode::Closed);
        assert_eq!(moderate.reject_action, ModerateRejectAction::Flag);

        let vision = policy.vision.as_ref().expect("vision");
        assert_eq!(vision.image_field, "photo");
        assert_eq!(vision.model, "gpt-4o");
    }

    /// Issue #1271 / #1269: a policy wiring a provider to a modality it
    /// cannot serve is rejected at DDL time, and the collection is not
    /// created. Anthropic has no embeddings product in the matrix.
    #[test]
    fn create_table_rejects_ai_policy_incapable_provider() {
        let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
        let err = rt
            .execute_query(
                "CREATE TABLE bad (id INT, body TEXT) WITH ( \
                   EMBED (fields = ('body'), provider = 'anthropic', model = 'claude-3-5-sonnet') \
                 )",
            )
            .unwrap_err();
        assert!(
            err.to_string()
                .contains("cannot serve the 'embed' modality"),
            "{err}"
        );
        assert!(
            rt.db().store().get_collection("bad").is_none(),
            "rejected DDL must not create the collection"
        );
    }

    #[test]
    fn descriptions_cover_collection_models_and_survive_reopen() {
        let directory = tempfile::tempdir().expect("temporary database");
        let path = directory.path().join("descriptions.rdb");
        let options = RedDBOptions::persistent(&path);
        {
            let rt = RedDBRuntime::with_options(options.clone()).expect("runtime");
            assert!(!rt.config_bool("ai.collection_descriptions.auto_enrich", false));
            rt.execute_query("CREATE TABLE contacts (email EMAIL DESCRIPTION 'Contact address', balance MONEY) WITH (DESCRIPTION = 'Contact records')").expect("table");
            rt.execute_query(
                "CREATE COLLECTION articles KIND document DESCRIPTION 'Published articles'",
            )
            .expect("document");
            rt.execute_query("ALTER COLLECTION articles SET DESCRIPTION 'Editorial articles'")
                .expect("alter document");
            rt.execute_query(
                "ALTER COLLECTION contacts ALTER COLUMN balance SET DESCRIPTION 'Account balance'",
            )
            .expect("alter column");
            let contract = rt
                .db()
                .collection_contract("contacts")
                .expect("table contract");
            assert_eq!(contract.description.as_deref(), Some("Contact records"));
            assert_eq!(
                contract.declared_columns[0].description.as_deref(),
                Some("Contact address")
            );
            assert_eq!(
                contract.declared_columns[1].description.as_deref(),
                Some("Account balance")
            );
            assert!(!contract.declared_columns[1].description_generated);
            let show_create = rt
                .execute_query("SHOW CREATE TABLE contacts")
                .expect("show create");
            let Some(Value::Text(ddl)) = show_create.result.records[0].get("ddl") else {
                panic!("DDL text")
            };
            assert!(ddl.contains("DESCRIPTION 'Account balance'"), "{ddl}");
            assert!(
                ddl.contains("WITH (DESCRIPTION = 'Contact records')"),
                "{ddl}"
            );
            let collections = rt
                .execute_query("SELECT description FROM red.collections WHERE name = 'contacts'")
                .expect("collections view");
            assert_eq!(
                collections.result.records[0].get("description"),
                Some(&Value::text("Contact records"))
            );
            let columns = rt.execute_query("SELECT description FROM red.columns WHERE collection = 'contacts' AND name = 'email'").expect("columns view");
            assert_eq!(
                columns.result.records[0].get("description"),
                Some(&Value::text("Contact address"))
            );
            assert!(rt
                .execute_query(
                    "ALTER COLLECTION contacts ALTER COLUMN missing SET DESCRIPTION 'Nope'"
                )
                .is_err());
            rt.checkpoint().expect("checkpoint");
        }
        let reopened = RedDBRuntime::with_options(options).expect("reopen");
        assert_eq!(
            reopened
                .db()
                .collection_contract("articles")
                .unwrap()
                .description
                .as_deref(),
            Some("Editorial articles")
        );
        let contract = reopened.db().collection_contract("contacts").unwrap();
        assert_eq!(
            contract.declared_columns[1].description.as_deref(),
            Some("Account balance")
        );
    }

    #[test]
    fn generated_descriptions_preserve_manual_edits_and_reject_stale_versions() {
        let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
        rt.execute_query("CREATE TABLE readings (email EMAIL DESCRIPTION 'Manual', amount MONEY)")
            .expect("table");
        let contract = rt.db().collection_contract("readings").expect("contract");
        let suggestions = std::collections::HashMap::from([
            ("email".to_string(), "Generated email".to_string()),
            ("amount".to_string(), "Generated amount".to_string()),
        ]);
        assert!(rt
            .db()
            .save_generated_descriptions_if_version(
                "readings",
                contract.version,
                contract.created_at_unix_ms,
                Some("Generated collection".to_string()),
                &suggestions
            )
            .expect("save generated"));
        let generated = rt.db().collection_contract("readings").unwrap();
        assert_eq!(
            generated.declared_columns[0].description.as_deref(),
            Some("Manual")
        );
        assert!(!generated.declared_columns[0].description_generated);
        assert_eq!(
            generated.declared_columns[1].description.as_deref(),
            Some("Generated amount")
        );
        assert!(generated.declared_columns[1].description_generated);
        rt.execute_query(
            "ALTER COLLECTION readings ALTER COLUMN amount SET DESCRIPTION 'Manual amount'",
        )
        .expect("manual override");
        assert!(!rt
            .db()
            .save_generated_descriptions_if_version(
                "readings",
                generated.version,
                generated.created_at_unix_ms,
                Some("Stale".to_string()),
                &suggestions
            )
            .expect("stale rejected"));
        let updated = rt.db().collection_contract("readings").unwrap();
        assert_eq!(
            updated.declared_columns[1].description.as_deref(),
            Some("Manual amount")
        );
        assert!(!updated.declared_columns[1].description_generated);
    }

    #[test]
    fn alter_collection_description_works_across_models() {
        let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
        for (create, name) in [
            ("CREATE TABLE records (id INT)", "records"),
            ("CREATE DOCUMENT documents", "documents"),
            ("CREATE GRAPH network", "network"),
            ("CREATE VECTOR embeddings DIM 3", "embeddings"),
            (
                "CREATE TIMESERIES measurements RETENTION 90 d",
                "measurements",
            ),
            ("CREATE QUEUE jobs MAX_SIZE 100", "jobs"),
            ("CREATE KV settings", "settings"),
        ] {
            rt.execute_query(create).expect(create);
            rt.execute_query(&format!(
                "ALTER COLLECTION {name} SET DESCRIPTION 'User description'"
            ))
            .expect("alter collection");
            let contract = rt.db().collection_contract(name).expect("contract");
            assert_eq!(
                contract.description.as_deref(),
                Some("User description"),
                "{name}"
            );
            assert!(!contract.description_generated, "{name}");
        }
    }

    #[test]
    fn m05_strict_table_enforces_declared_columns_on_dml_index_and_show_create() {
        let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
        rt.execute_query(
            "CREATE TABLE orders (\
                id INT PRIMARY KEY, \
                sku TEXT NOT NULL, \
                amount INT CHECK (amount > 0)\
            ) STRICT",
        )
        .expect("create strict table");

        assert_eq!(
            rt.db().collection_contract("orders").unwrap().schema_mode,
            crate::catalog::SchemaMode::Strict
        );
        let meta = rt
            .execute_query("SELECT schema_mode FROM red.collections WHERE name = 'orders'")
            .expect("red.collections");
        assert_eq!(
            meta.result.records[0].get("schema_mode"),
            Some(&Value::text("strict"))
        );

        let show = rt
            .execute_query("SHOW CREATE TABLE orders")
            .expect("show create strict");
        let Some(Value::Text(ddl)) = show.result.records[0].get("ddl") else {
            panic!("expected DDL text");
        };
        let create_stmt = ddl
            .split(';')
            .next()
            .expect("CREATE TABLE statement")
            .trim();
        assert!(
            create_stmt.ends_with(" STRICT"),
            "expected STRICT suffix: {create_stmt}"
        );
        let reparsed = reddb_rql::parser::parse(create_stmt).expect("reparse DDL");
        assert!(matches!(
            reparsed.query,
            reddb_rql::ast::QueryExpr::CreateTable(t)
                if t.schema_mode == Some(crate::catalog::SchemaMode::Strict)
        ));

        // Undeclared column on INSERT is rejected.
        let err = rt
            .execute_query(
                "INSERT INTO orders (id, sku, amount, extra) VALUES (1, 'A', 10, 'nope')",
            )
            .expect_err("strict table must reject undeclared INSERT column");
        assert!(err.to_string().contains("strict"), "{err}");

        // Valid single and multi-row INSERTs succeed.
        rt.execute_query("INSERT INTO orders (id, sku, amount) VALUES (1, 'A', 10)")
            .expect("insert 1");
        rt.execute_query("INSERT INTO orders (id, sku, amount) VALUES (2, 'B', 20), (3, 'C', 30)")
            .expect("batch insert");

        // Undeclared column on UPDATE is rejected.
        let err = rt
            .execute_query("UPDATE orders SET extra = 'nope' WHERE id = 1")
            .expect_err("strict table must reject undeclared UPDATE column");
        assert!(err.to_string().contains("strict"), "{err}");

        // Undeclared column on CREATE INDEX is rejected; declared column succeeds.
        let err = rt
            .execute_query("CREATE INDEX idx_orders_extra ON orders (extra)")
            .expect_err("strict table must reject undeclared index column");
        assert!(err.to_string().contains("strict"), "{err}");
        rt.execute_query("CREATE INDEX idx_orders_sku ON orders (sku)")
            .expect("declared index succeeds");

        // Undeclared column in WHERE arithmetic expression remains an error.
        let err = rt
            .execute_query("SELECT id FROM orders WHERE missing + 1 > 1")
            .expect_err("unknown column must fail");
        assert!(err.to_string().contains("unknown column"), "{err}");

        // ALTER TABLE SET FLEXIBLE = true unlocks custom fields + custom indexes.
        rt.execute_query("ALTER TABLE orders SET FLEXIBLE = true")
            .expect("alter to flexible");
        assert_eq!(
            rt.db().collection_contract("orders").unwrap().schema_mode,
            crate::catalog::SchemaMode::SemiStructured
        );
        rt.execute_query(
            "INSERT INTO orders (id, sku, amount, urgency) VALUES (4, 'D', 40, 'rush')",
        )
        .expect("flexible insert with custom field");
        rt.execute_query("UPDATE orders SET urgency = 'standard' WHERE id = 1")
            .expect("flexible update attaching custom field");
        rt.execute_query("CREATE INDEX idx_orders_urgency ON orders (urgency)")
            .expect("index on custom field");
        let rush = rt
            .execute_query("SELECT id FROM orders WHERE urgency = 'rush'")
            .expect("query custom field index");
        assert_eq!(rush.result.records.len(), 1);
        assert_eq!(rush.result.records[0].get("id"), Some(&Value::Integer(4)));

        // Switching back to STRICT blocks new undeclared writes while keeping existing rows readable.
        rt.execute_query("ALTER TABLE orders SET STRICT = true")
            .expect("alter back to strict");
        assert_eq!(
            rt.db().collection_contract("orders").unwrap().schema_mode,
            crate::catalog::SchemaMode::Strict
        );
        assert!(rt
            .execute_query(
                "INSERT INTO orders (id, sku, amount, urgency) VALUES (5, 'E', 50, 'low')"
            )
            .is_err());
        assert!(rt
            .execute_query("UPDATE orders SET urgency = 'vip' WHERE id = 4")
            .is_err());
        let existing = rt
            .execute_query("SELECT id, urgency FROM orders WHERE id = 4")
            .expect("existing custom field remains readable");
        assert_eq!(
            existing.result.records[0].get("urgency"),
            Some(&Value::text("rush"))
        );
    }

    #[test]
    fn m05_flexible_table_custom_fields_generated_columns_indexes_and_paged_cold_reopen() {
        let dir = tempfile::tempdir().expect("tempdir");
        let options = RedDBOptions::persistent(dir.path().join("flexible.rdb"));
        let int_ids = |rt: &RedDBRuntime, sql: &str| -> Vec<i64> {
            rt.execute_query(sql)
                .unwrap_or_else(|e| panic!("{sql}: {e}"))
                .result
                .records
                .iter()
                .map(|r| match r.get("id") {
                    Some(Value::Integer(v)) => *v,
                    other => panic!("expected integer id in {sql}, got {other:?}"),
                })
                .collect()
        };

        {
            let rt = RedDBRuntime::with_options(options.clone()).expect("open");
            rt.execute_query(
                "CREATE TABLE products (\
                    id INT PRIMARY KEY, \
                    sku TEXT NOT NULL, \
                    price INT NOT NULL CHECK (price > 0), \
                    qty INT NOT NULL, \
                    total INT GENERATED ALWAYS AS (price * qty) STORED, \
                    double_total INT GENERATED ALWAYS AS (total * 2) VIRTUAL\
                ) FLEXIBLE",
            )
            .expect("create flexible table");

            assert_eq!(
                rt.db().collection_contract("products").unwrap().schema_mode,
                crate::catalog::SchemaMode::SemiStructured
            );

            // Declared constraints remain strictly enforced on FLEXIBLE tables.
            assert!(rt
                .execute_query("INSERT INTO products (id, price, qty) VALUES (99, 10, 1)")
                .is_err());
            assert!(rt
                .execute_query(
                    "INSERT INTO products (id, sku, price, qty, color) VALUES (99, 'BAD', 0, 1, 'red')"
                )
                .is_err());

            // Row 1: declared columns only (fixes initial column_schema without custom fields).
            rt.execute_query(
                "INSERT INTO products (id, sku, price, qty) VALUES (1, 'BULB-BASE', 10, 2)",
            )
            .expect("insert row 1");
            // Duplicate PK still rejected.
            assert!(rt
                .execute_query(
                    "INSERT INTO products (id, sku, price, qty, color) VALUES (1, 'DUP', 10, 2, 'red')"
                )
                .is_err());

            // Row 2: single-row insert with typed custom fields.
            rt.execute_query(
                "INSERT INTO products (id, sku, price, qty, color, wattage) \
                 VALUES (2, 'BULB-LED', 25, 4, 'warm-white', 12)",
            )
            .expect("insert row 2");

            // Rows 3 & 4: multi-row batch insert with typed custom fields.
            rt.execute_query(
                "INSERT INTO products (id, sku, price, qty, color, wattage) VALUES \
                 (3, 'BULB-PRO', 30, 3, 'daylight', 18), \
                 (4, 'BULB-MINI', 5, 6, 'warm-white', 5)",
            )
            .expect("batch insert rows 3-4");

            // SELECT * preserves BOTH custom fields AND STORED + VIRTUAL generated columns.
            let star = rt
                .execute_query("SELECT * FROM products WHERE id = 2")
                .expect("select * flexible with virtual");
            assert_eq!(star.result.records.len(), 1);
            assert_eq!(
                star.result.records[0].get("color"),
                Some(&Value::text("warm-white"))
            );
            assert_eq!(
                star.result.records[0].get("wattage"),
                Some(&Value::Integer(12))
            );
            assert_eq!(
                star.result.records[0].get("total"),
                Some(&Value::Integer(100))
            );
            assert_eq!(
                star.result.records[0].get("double_total"),
                Some(&Value::Integer(200))
            );

            // Sparse custom-field expression evaluates absent wattage on row 1 as NULL (no crash!).
            assert_eq!(
                int_ids(
                    &rt,
                    "SELECT id FROM products WHERE wattage + 2 > 12 ORDER BY id"
                ),
                vec![2, 3]
            );
            // Genuine typo still fails loudly with unknown column!
            let typo_err = rt
                .execute_query("SELECT id FROM products WHERE nonexistent_typo + 1 > 1")
                .expect_err("typo must remain unknown column error");
            assert!(
                typo_err.to_string().contains("unknown column"),
                "{typo_err}"
            );

            // UPDATE attaches a brand-new custom field to row 1 and updates declared qty on row 2
            // (recomputing STORED total while preserving custom fields).
            rt.execute_query("UPDATE products SET warranty_years = 3 WHERE id = 1")
                .expect("update custom field on row 1");
            rt.execute_query("UPDATE products SET qty = 5 WHERE id = 2")
                .expect("update declared qty on row 2");
            let updated2 = rt
                .execute_query("SELECT * FROM products WHERE id = 2")
                .expect("select updated row 2");
            assert_eq!(
                updated2.result.records[0].get("total"),
                Some(&Value::Integer(125))
            );
            assert_eq!(
                updated2.result.records[0].get("double_total"),
                Some(&Value::Integer(250))
            );
            assert_eq!(
                updated2.result.records[0].get("color"),
                Some(&Value::text("warm-white"))
            );
            assert_eq!(
                updated2.result.records[0].get("wattage"),
                Some(&Value::Integer(12))
            );

            // Secondary indexes on custom fields (HASH + BTREE) AND STORED generated column!
            rt.execute_query("CREATE INDEX idx_products_color ON products (color) USING HASH")
                .expect("create hash index on custom field");
            rt.execute_query("CREATE INDEX idx_products_wattage ON products (wattage) USING BTREE")
                .expect("create btree index on custom field");
            rt.execute_query("CREATE INDEX idx_products_total ON products (total) USING BTREE")
                .expect("create btree index on stored generated column");

            assert_eq!(
                int_ids(
                    &rt,
                    "SELECT id FROM products WHERE color = 'warm-white' ORDER BY id"
                ),
                vec![2, 4]
            );
            assert_eq!(
                int_ids(
                    &rt,
                    "SELECT id FROM products WHERE wattage >= 12 ORDER BY id"
                ),
                vec![2, 3]
            );
            assert_eq!(
                int_ids(&rt, "SELECT id FROM products WHERE total >= 90 ORDER BY id"),
                vec![2, 3]
            );

            // Universal cross-collection query finds a custom field absent from column_schema.
            let universal = rt
                .execute_query("SELECT * WHERE warranty_years = 3")
                .expect("universal custom field query");
            assert_eq!(universal.result.records.len(), 1);
            assert_eq!(
                universal.result.records[0].get("id"),
                Some(&Value::Integer(1))
            );

            rt.checkpoint().expect("checkpoint flexible db");
        }

        // Cold reopen from paged .rdb storage — verify contract, custom fields,
        // sparse predicates (hydrated from red.storage.metadata), virtual/stored
        // generated columns, and custom-field indexes all survive cleanly.
        {
            let reopened = RedDBRuntime::with_options(options).expect("cold reopen");
            assert_eq!(
                reopened
                    .db()
                    .collection_contract("products")
                    .unwrap()
                    .schema_mode,
                crate::catalog::SchemaMode::SemiStructured
            );
            assert_eq!(
                int_ids(
                    &reopened,
                    "SELECT id FROM products WHERE wattage + 2 > 12 ORDER BY id"
                ),
                vec![2, 3]
            );
            assert_eq!(
                int_ids(
                    &reopened,
                    "SELECT id FROM products WHERE warranty_years + 1 = 4 ORDER BY id"
                ),
                vec![1]
            );
            let typo_err = reopened
                .execute_query("SELECT id FROM products WHERE nonexistent_typo + 1 > 1")
                .expect_err("typo must still fail after cold reopen");
            assert!(
                typo_err.to_string().contains("unknown column"),
                "{typo_err}"
            );
            assert_eq!(
                int_ids(
                    &reopened,
                    "SELECT id FROM products WHERE color = 'warm-white' ORDER BY id"
                ),
                vec![2, 4]
            );
            assert_eq!(
                int_ids(
                    &reopened,
                    "SELECT id FROM products WHERE total >= 90 ORDER BY id"
                ),
                vec![2, 3]
            );
            let star = reopened
                .execute_query("SELECT * FROM products WHERE id = 2")
                .expect("select * after cold reopen");
            assert_eq!(star.result.records.len(), 1);
            assert_eq!(
                star.result.records[0].get("total"),
                Some(&Value::Integer(125))
            );
            assert_eq!(
                star.result.records[0].get("double_total"),
                Some(&Value::Integer(250))
            );
            assert_eq!(
                star.result.records[0].get("color"),
                Some(&Value::text("warm-white"))
            );
            assert_eq!(
                star.result.records[0].get("wattage"),
                Some(&Value::Integer(12))
            );
        }
    }

    #[test]
    fn b40_flexible_table_select_star_preserves_custom_fields_live_and_after_cold_reopen() {
        // Reproduces Lab A Slot 15 (`B-40`): a FLEXIBLE table with STORED generated column
        // (and NO VIRTUAL column, so `FastPointLookupPlan` / `FastIntInLookupPlan` /
        // `FastRangeLimitPlan` are eligible) must preserve custom fields (`color`, `wattage`)
        // on `SELECT * WHERE id = 2`, parameterized `SELECT * WHERE id = $1`, `WHERE id IN (...)`,
        // explicit `SELECT color, wattage`, AND full scan `SELECT *`, both live AND after
        // checkpoint + cold reopen (for both embedded `.rdb` and paged `.rdb`).
        for paged in [false, true] {
            let dir = tempfile::tempdir().expect("tempdir");
            let path = dir.path().join("b40_flex.rdb");
            let options = if paged {
                let mut opts = RedDBOptions::persistent(&path).with_memory_budget(64 * 1024 * 1024);
                opts.bounded_disk_residency = true;
                opts
            } else {
                RedDBOptions::embedded_single_file(&path).expect("embedded options")
            };
            {
                let rt = RedDBRuntime::with_options(options.clone()).expect("open");
                rt.execute_query(
                    "CREATE TABLE flex_products (\
                        id INT PRIMARY KEY, \
                        sku TEXT NOT NULL, \
                        price INT NOT NULL CHECK (price > 0), \
                        qty INT NOT NULL, \
                        total INT GENERATED ALWAYS AS (price * qty) STORED\
                    ) FLEXIBLE",
                )
                .expect("create flex_products");
                rt.execute_query(
                    "INSERT INTO flex_products (id, sku, price, qty) VALUES (1, 'BASE', 10, 2)",
                )
                .expect("insert row 1");
                rt.execute_query(
                    "INSERT INTO flex_products (id, sku, price, qty, color, wattage) \
                     VALUES (2, 'LED', 25, 4, 'warm-white', 12)",
                )
                .expect("insert row 2");
                rt.execute_query("CREATE INDEX idx_flex_sku ON flex_products (sku) USING HASH")
                    .expect("create sku index");
                rt.execute_query("CREATE INDEX idx_flex_id ON flex_products (id) USING BTREE")
                    .expect("create id btree");

                let assert_queries = |rt: &RedDBRuntime, phase: &str| {
                    // 1. Literal indexed `SELECT * WHERE id = 2` (hits `try_fast_literal_indexed_lookup`).
                    let lit = rt
                        .execute_query("SELECT * FROM flex_products WHERE id = 2")
                        .unwrap_or_else(|e| panic!("{phase} literal select *: {e}"));
                    assert_eq!(lit.result.records.len(), 1, "{phase} lit len");
                    assert_eq!(
                        lit.result.records[0].get("total"),
                        Some(&Value::Integer(100)),
                        "{phase} lit total"
                    );
                    assert_eq!(
                        lit.result.records[0].get("color"),
                        Some(&Value::text("warm-white")),
                        "{phase} lit color (columns={:?})",
                        lit.result.columns
                    );
                    assert_eq!(
                        lit.result.records[0].get("wattage"),
                        Some(&Value::Integer(12)),
                        "{phase} lit wattage"
                    );
                    assert!(
                        lit.result.columns.iter().any(|c| c == "color")
                            && lit.result.columns.iter().any(|c| c == "wattage"),
                        "{phase} lit result.columns missing custom fields: {:?}",
                        lit.result.columns
                    );

                    // 2. Parameterized `SELECT * WHERE id = $1` (hits `try_fast_param_indexed_lookup`).
                    let param = rt
                        .execute_query_with_params(
                            "SELECT * FROM flex_products WHERE id = $1",
                            &[Value::Integer(2)],
                        )
                        .unwrap_or_else(|e| panic!("{phase} param select *: {e}"));
                    assert_eq!(param.result.records.len(), 1, "{phase} param len");
                    assert_eq!(
                        param.result.records[0].get("color"),
                        Some(&Value::text("warm-white")),
                        "{phase} param color"
                    );
                    assert_eq!(
                        param.result.records[0].get("wattage"),
                        Some(&Value::Integer(12)),
                        "{phase} param wattage"
                    );

                    // 3. Literal IN `SELECT * WHERE id IN (1, 2)` (hits `try_fast_literal_in_lookup`).
                    let in_res = rt
                        .execute_query("SELECT * FROM flex_products WHERE id IN (1, 2)")
                        .unwrap_or_else(|e| panic!("{phase} in select *: {e}"));
                    assert_eq!(in_res.result.records.len(), 2, "{phase} in len");
                    let row2 = in_res
                        .result
                        .records
                        .iter()
                        .find(|r| r.get("id") == Some(&Value::Integer(2)))
                        .expect("row 2 in IN result");
                    assert_eq!(
                        row2.get("color"),
                        Some(&Value::text("warm-white")),
                        "{phase} in color"
                    );
                    assert_eq!(
                        row2.get("wattage"),
                        Some(&Value::Integer(12)),
                        "{phase} in wattage"
                    );

                    // 4. Range-limit `SELECT * WHERE sku = $1 AND id BETWEEN $2 AND $3 LIMIT 5`
                    // (hits `try_fast_param_range_limit_lookup`).
                    let range = rt
                        .execute_query_with_params(
                            "SELECT * FROM flex_products WHERE sku = $1 AND id BETWEEN $2 AND $3 ORDER BY id LIMIT 5",
                            &[Value::text("LED"), Value::Integer(1), Value::Integer(10)],
                        )
                        .unwrap_or_else(|e| panic!("{phase} range select *: {e}"));
                    assert_eq!(range.result.records.len(), 1, "{phase} range len");
                    assert_eq!(
                        range.result.records[0].get("color"),
                        Some(&Value::text("warm-white")),
                        "{phase} range color"
                    );

                    // 5. Explicit custom column projection + full table scan.
                    let explicit = rt
                        .execute_query(
                            "SELECT color, wattage, total FROM flex_products WHERE id = 2",
                        )
                        .unwrap_or_else(|e| panic!("{phase} explicit select: {e}"));
                    assert_eq!(
                        explicit.result.records[0].get("color"),
                        Some(&Value::text("warm-white")),
                        "{phase} explicit color"
                    );
                    assert_eq!(
                        explicit.result.records[0].get("wattage"),
                        Some(&Value::Integer(12)),
                        "{phase} explicit wattage"
                    );

                    let full = rt
                        .execute_query("SELECT * FROM flex_products ORDER BY id")
                        .unwrap_or_else(|e| panic!("{phase} full scan: {e}"));
                    assert_eq!(full.result.records.len(), 2, "{phase} full len");
                    assert_eq!(
                        full.result.records[1].get("color"),
                        Some(&Value::text("warm-white")),
                        "{phase} full color"
                    );
                    assert_eq!(
                        full.result.records[1].get("wattage"),
                        Some(&Value::Integer(12)),
                        "{phase} full wattage"
                    );
                };

                assert_queries(&rt, &format!("paged={paged} live"));
                rt.checkpoint().expect("checkpoint flex_products");
                assert_queries(&rt, &format!("paged={paged} post-checkpoint"));
            }

            // Full close & cold reopen.
            let reopened = RedDBRuntime::with_options(options).expect("cold reopen");
            let lit = reopened
                .execute_query("SELECT * FROM flex_products WHERE id = 2")
                .expect("reopen literal select *");
            assert_eq!(lit.result.records.len(), 1, "paged={paged} reopen len");
            assert_eq!(
                lit.result.records[0].get("total"),
                Some(&Value::Integer(100)),
                "paged={paged} reopen total"
            );
            assert_eq!(
                lit.result.records[0].get("color"),
                Some(&Value::text("warm-white")),
                "paged={paged} reopen color (columns={:?})",
                lit.result.columns
            );
            assert_eq!(
                lit.result.records[0].get("wattage"),
                Some(&Value::Integer(12)),
                "paged={paged} reopen wattage"
            );
            assert!(
                lit.result.columns.iter().any(|c| c == "color")
                    && lit.result.columns.iter().any(|c| c == "wattage"),
                "paged={paged} reopen result.columns missing custom fields: {:?}",
                lit.result.columns
            );
            let explicit = reopened
                .execute_query("SELECT color, wattage FROM flex_products WHERE id = 2")
                .expect("reopen explicit select");
            assert_eq!(
                explicit.result.records[0].get("color"),
                Some(&Value::text("warm-white")),
                "paged={paged} reopen explicit color"
            );
            assert_eq!(
                explicit.result.records[0].get("wattage"),
                Some(&Value::Integer(12)),
                "paged={paged} reopen explicit wattage"
            );
            let full = reopened
                .execute_query("SELECT * FROM flex_products ORDER BY id")
                .expect("reopen full scan");
            assert_eq!(full.result.records.len(), 2);
            assert_eq!(
                full.result.records[1].get("color"),
                Some(&Value::text("warm-white")),
                "paged={paged} reopen full color"
            );
            assert_eq!(
                full.result.records[1].get("wattage"),
                Some(&Value::Integer(12)),
                "paged={paged} reopen full wattage"
            );
            assert!(
                full.result.columns.iter().any(|c| c == "color")
                    && full.result.columns.iter().any(|c| c == "wattage"),
                "paged={paged} reopen full result.columns missing custom fields: {:?}",
                full.result.columns
            );
        }
    }

    #[test]
    fn m05_dynamic_table_treats_absent_fields_as_null_and_persists_mode() {
        let dir = tempfile::tempdir().expect("tempdir");
        let options = RedDBOptions::persistent(dir.path().join("dynamic.rdb"));
        {
            let rt = RedDBRuntime::with_options(options.clone()).expect("open");
            rt.execute_query(
                "CREATE TABLE events (id INT PRIMARY KEY) WITH (schema_mode = 'dynamic')",
            )
            .expect("create dynamic table");
            assert_eq!(
                rt.db().collection_contract("events").unwrap().schema_mode,
                crate::catalog::SchemaMode::Dynamic
            );
            let show = rt
                .execute_query("SHOW CREATE TABLE events")
                .expect("show create dynamic");
            let Some(Value::Text(ddl)) = show.result.records[0].get("ddl") else {
                panic!("expected DDL text");
            };
            let create_stmt = ddl
                .split(';')
                .next()
                .expect("CREATE TABLE statement")
                .trim();
            assert!(
                create_stmt.contains("SCHEMA_MODE = 'dynamic'"),
                "{create_stmt}"
            );
            let reparsed = reddb_rql::parser::parse(create_stmt).expect("reparse");
            assert!(matches!(
                reparsed.query,
                reddb_rql::ast::QueryExpr::CreateTable(t)
                    if t.schema_mode == Some(crate::catalog::SchemaMode::Dynamic)
            ));

            rt.execute_query("INSERT INTO events (id, kind, score) VALUES (1, 'click', 10)")
                .expect("insert dynamic row 1");
            rt.execute_query("INSERT INTO events (id) VALUES (2)")
                .expect("insert dynamic row 2");
            // Even an unseen field evaluates to NULL in Dynamic mode (matches Document semantics).
            let unseen = rt
                .execute_query("SELECT id FROM events WHERE never_written + 1 > 0")
                .expect("dynamic unseen field evaluates to NULL");
            assert!(unseen.result.records.is_empty());

            rt.execute_query("ALTER TABLE events SET SCHEMA_MODE = 'strict'")
                .expect("alter dynamic to strict");
            rt.checkpoint().expect("checkpoint");
        }
        let reopened = RedDBRuntime::with_options(options).expect("reopen");
        assert_eq!(
            reopened
                .db()
                .collection_contract("events")
                .unwrap()
                .schema_mode,
            crate::catalog::SchemaMode::Strict
        );
        assert!(reopened
            .execute_query("INSERT INTO events (id, rogue) VALUES (3, 'x')")
            .is_err());
    }

    #[test]
    fn create_bitmap_index_after_checkpoint_backfills_cold_disk_rows_and_replicated_index() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("bitmap_cold_backfill.rdb");
        let runtime = RedDBRuntime::with_options(
            RedDBOptions::persistent(&path)
                .with_memory_budget(64 * 1024 * 1024)
                .with_bounded_disk_residency(true),
        )
        .expect("runtime");

        for table in ["orders", "rep_orders"] {
            runtime
                .execute_query(&format!(
                    "CREATE TABLE {table} (id INT PRIMARY KEY, status TEXT)"
                ))
                .expect("create table");
            for i in 1..=30i64 {
                let status = if i % 2 == 0 { "open" } else { "closed" };
                runtime
                    .execute_query(&format!(
                        "INSERT INTO {table} (id, status) VALUES ({i}, '{status}')"
                    ))
                    .expect("insert");
            }
        }

        let store = runtime.db().store();
        store.persist().expect("checkpoint");
        for table in ["orders", "rep_orders"] {
            let manager = store.get_collection(table).expect("collection");
            assert!(manager.has_backing(), "{table} must have paged backing");
            assert!(
                manager.query_all(|_| true).is_empty(),
                "{table} must have zero resident rows after checkpoint"
            );
        }

        // 1. Live CREATE INDEX ... USING BITMAP after checkpoint must index all 30 cold rows.
        runtime
            .execute_query("CREATE INDEX idx_orders_status ON orders (status) USING BITMAP")
            .expect("create bitmap index");
        // Add 2 resident overlay rows after index creation.
        runtime
            .execute_query("INSERT INTO orders (id, status) VALUES (31, 'open'), (32, 'closed')")
            .expect("insert post-index rows");

        let open = runtime
            .execute_query("SELECT id FROM orders WHERE status = 'open'")
            .expect("select open");
        let closed = runtime
            .execute_query("SELECT id FROM orders WHERE status = 'closed'")
            .expect("select closed");
        assert_eq!(
            open.result.records.len(),
            16,
            "expected 15 cold + 1 live 'open' rows via bitmap index"
        );
        assert_eq!(
            closed.result.records.len(),
            16,
            "expected 15 cold + 1 live 'closed' rows via bitmap index"
        );

        // 2. Replicated CREATE INDEX ... USING BITMAP on a checkpointed replica table.
        runtime
            .apply_replicated_create_index(&crate::replication::logical::ReplicatedIndexSpec {
                name: "idx_rep_orders_status".to_string(),
                table: "rep_orders".to_string(),
                columns: vec!["status".to_string()],
                method: "bitmap".to_string(),
                unique: false,
                drop: false,
            })
            .expect("apply replicated bitmap index");
        let rep_open = runtime
            .execute_query("SELECT id FROM rep_orders WHERE status = 'open'")
            .expect("select replicated open");
        assert_eq!(
            rep_open.result.records.len(),
            15,
            "expected all 15 cold 'open' rows via replicated bitmap index"
        );
    }

    #[test]
    fn b41_document_collection_post_checkpoint_create_index_serves_select_range_update_and_reopen()
    {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("b41_docs.rdb");
        let make_opts = || {
            let mut opts =
                crate::api::RedDBOptions::persistent(&path).with_memory_budget(64 * 1024 * 1024);
            opts.bounded_disk_residency = true;
            opts
        };

        {
            let rt = RedDBRuntime::with_options(make_opts()).expect("open");
            rt.execute_query("CREATE COLLECTION docs KIND document")
                .expect("create document collection");

            // Insert 2,000 JSON documents in batches of 100.
            for batch in 0..20 {
                let mut items = Vec::with_capacity(100);
                for j in 0..100 {
                    let i = batch * 100 + j;
                    let score = i % 1000;
                    let tier = format!("tier-{}", i % 200);
                    items.push(format!(
                        "({{\"doc_id\":\"doc-{i:06}\",\"score\":{score},\"meta\":{{\"tier\":\"{tier}\"}}}})"
                    ));
                }
                rt.execute_query(&format!(
                    "INSERT INTO docs DOCUMENT VALUES {}",
                    items.join(", ")
                ))
                .expect("insert docs");
            }
            // Add one float-scored document (`10.0`) to guard cross-numeric equality on UPDATE.
            rt.execute_query(
                r#"INSERT INTO docs DOCUMENT VALUES ({"doc_id":"doc-float-10","score":10.0,"meta":{"tier":"tier-float"}})"#,
            )
            .expect("insert float doc");

            // Checkpoint so every document is cold on disk (`backing_root_page > 0`).
            rt.checkpoint().expect("checkpoint docs");
            let store = rt.db().store();
            let mgr = store.get_collection("docs").expect("docs manager");
            assert!(mgr.has_backing(), "docs must be backed on disk");
            assert!(
                mgr.backing_root_page().unwrap_or(0) > 0,
                "docs backing root must be published"
            );

            // Create HASH, BTREE, and dotted-path HASH indexes AFTER checkpoint
            // with NO subsequent manual checkpoint call!
            rt.execute_query("CREATE INDEX idx_docs_doc_id ON docs (doc_id) USING HASH")
                .expect("create hash index");
            rt.execute_query("CREATE INDEX idx_docs_score ON docs (score) USING BTREE")
                .expect("create btree index");
            rt.execute_query("CREATE INDEX idx_docs_tier ON docs (meta.tier) USING HASH")
                .expect("create dotted hash index");

            // Every secondary index tree must be immediately published & verified on disk.
            for idx_name in ["idx_docs_doc_id", "idx_docs_score", "idx_docs_tier"] {
                assert_eq!(
                    store
                        .verify_persisted_secondary_index("docs", idx_name, usize::MAX)
                        .expect("verify secondary index"),
                    None,
                    "secondary index '{idx_name}' must be published immediately by CREATE INDEX"
                );
            }

            // 1. Point equality on HASH index (`WHERE doc_id = 'doc-000420'`) — O(1) candidates.
            let eq = rt
                .execute_query("SELECT * FROM docs WHERE doc_id = 'doc-000420'")
                .expect("select doc_id");
            assert_eq!(eq.result.records.len(), 1);
            assert_eq!(
                eq.result.records[0].get("score"),
                Some(&Value::Integer(420))
            );
            let hash_ids = rt
                .index_store_ref()
                .hash_lookup("docs", "idx_docs_doc_id", b"doc-000420")
                .expect("hash lookup");
            assert_eq!(hash_ids.len(), 1);

            // 2. Range query on BTREE index (`WHERE score < 10`) — hits paged BTREE directly!
            let range_filter = reddb_rql::ast::Filter::Compare {
                field: reddb_rql::ast::FieldRef::column("docs", "score"),
                op: reddb_rql::ast::CompareOp::Lt,
                value: Value::Integer(10),
            };
            let btree_ids = rt
                .index_store_ref()
                .paged_btree_lookup("docs", &range_filter)
                .expect("paged btree lookup")
                .expect("score < 10 must hit published paged BTREE immediately");
            assert_eq!(btree_ids.len(), 20);
            let range_res = rt
                .execute_query("SELECT * FROM docs WHERE score < 10")
                .expect("select score < 10");
            assert_eq!(range_res.result.records.len(), 20);

            // 3. Dotted document path HASH index (`WHERE meta.tier = 'tier-7'`).
            let tier_res = rt
                .execute_query("SELECT * FROM docs WHERE meta.tier = 'tier-7'")
                .expect("select meta.tier");
            assert_eq!(tier_res.result.records.len(), 10);

            // 4. UPDATE on DOCUMENT collection (`UPDATE docs SET score = 777 WHERE doc_id = 'doc-000420'`)
            //    must use the secondary index (DmlIndexLookupStarted, NOT DmlTargetScanCandidate!).
            let index_lookups = std::sync::Arc::new(AtomicUsize::new(0));
            let full_scans = std::sync::Arc::new(AtomicUsize::new(0));
            let il_c = std::sync::Arc::clone(&index_lookups);
            let fs_c = std::sync::Arc::clone(&full_scans);
            rt.index_store_ref()
                .set_mutation_test_hook(Some(std::sync::Arc::new(move |col, phase| {
                    if col != "docs" {
                        return;
                    }
                    match phase {
                        super::index_store::MutationTestPhase::DmlIndexLookupStarted => {
                            il_c.fetch_add(1, Ordering::Relaxed);
                        }
                        super::index_store::MutationTestPhase::DmlTargetScanCandidate => {
                            fs_c.fetch_add(1, Ordering::Relaxed);
                        }
                        _ => {}
                    }
                })));
            let upd = rt
                .execute_query("UPDATE docs SET score = 777 WHERE doc_id = 'doc-000420'")
                .expect("update doc_id");
            assert_eq!(upd.affected_rows, 1);
            assert_eq!(
                index_lookups.load(Ordering::Relaxed),
                1,
                "document UPDATE WHERE doc_id = ? must use secondary index"
            );
            assert_eq!(
                full_scans.load(Ordering::Relaxed),
                0,
                "document UPDATE WHERE doc_id = ? must not fall back to a full scan"
            );
            // Missing string doc_id also uses index with zero full scan!
            let miss_upd = rt
                .execute_query("UPDATE docs SET score = 777 WHERE doc_id = 'doc-missing'")
                .expect("update missing doc_id");
            assert_eq!(miss_upd.affected_rows, 0);
            assert_eq!(index_lookups.load(Ordering::Relaxed), 2);
            assert_eq!(full_scans.load(Ordering::Relaxed), 0);

            // Cross-numeric safety: UPDATE WHERE score = 10 matches both Integer(10)
            // and Float(10.0) docs via paged BTREE with zero full scan!
            let cross_upd = rt
                .execute_query("UPDATE docs SET score = 1001 WHERE score = 10")
                .expect("update cross numeric");
            assert_eq!(
                cross_upd.affected_rows, 3,
                "expected 2 integer-10 docs + 1 float-10.0 doc"
            );
            assert_eq!(index_lookups.load(Ordering::Relaxed), 3);
            assert_eq!(full_scans.load(Ordering::Relaxed), 0);
            rt.index_store_ref().set_mutation_test_hook(None);

            // Verify updated document is visible via both HASH (`doc_id`) and BTREE (`score = 777`).
            let after_upd = rt
                .execute_query("SELECT * FROM docs WHERE doc_id = 'doc-000420'")
                .expect("select updated doc");
            assert_eq!(after_upd.result.records.len(), 1);
            assert_eq!(
                after_upd.result.records[0].get("score"),
                Some(&Value::Integer(777))
            );
            let by_new_score = rt
                .execute_query("SELECT * FROM docs WHERE score = 777")
                .expect("select new score");
            assert_eq!(by_new_score.result.records.len(), 3); // 777, 1777, plus updated 420
        }

        // 5. Cold reopen: published secondary trees survive restart without rebuild or scan!
        let reopened = RedDBRuntime::with_options(make_opts()).expect("reopen");
        let store = reopened.db().store();
        for idx_name in ["idx_docs_doc_id", "idx_docs_score", "idx_docs_tier"] {
            assert_eq!(
                store
                    .verify_persisted_secondary_index("docs", idx_name, usize::MAX)
                    .expect("verify secondary index after reopen"),
                None,
                "secondary index '{idx_name}' must remain valid across cold reopen"
            );
        }
        let eq = reopened
            .execute_query("SELECT * FROM docs WHERE doc_id = 'doc-000420'")
            .expect("reopen select doc_id");
        assert_eq!(eq.result.records.len(), 1);
        assert_eq!(
            eq.result.records[0].get("score"),
            Some(&Value::Integer(777))
        );
        let range = reopened
            .execute_query("SELECT * FROM docs WHERE score < 10")
            .expect("reopen select score < 10");
        assert_eq!(range.result.records.len(), 20);
        let upd2 = reopened
            .execute_query("UPDATE docs SET score = 888 WHERE doc_id = 'doc-000420'")
            .expect("reopen update doc_id");
        assert_eq!(upd2.affected_rows, 1);
        let eq2 = reopened
            .execute_query("SELECT * FROM docs WHERE doc_id = 'doc-000420'")
            .expect("reopen select updated doc_id");
        assert_eq!(
            eq2.result.records[0].get("score"),
            Some(&Value::Integer(888))
        );
    }

    fn b93_sync_primary_to_replica(
        primary: &RedDBRuntime,
        replica: &RedDBRuntime,
        applied_lsn: &mut u64,
    ) {
        // The background worker writes this file after the statement has answered.
        let sent = primary.primary_replication().expect("primary");
        sent.sync_durable_projections().expect("write the file");
        let plan = primary.primary_replica_file_plan().expect("file plan");
        let wal_path = plan.wal_segment_path(1);
        if !wal_path.exists() {
            return;
        }
        let records = reddb_file::PrimaryReplicaWalSegment::read_from_path(wal_path)
            .expect("read primary logical WAL")
            .records;
        let applier = crate::replication::logical::LogicalChangeApplier::new(*applied_lsn);
        for rec in records {
            if rec.lsn <= *applied_lsn {
                continue;
            }
            let decoded = crate::replication::cdc::ChangeRecord::decode(&rec.payload)
                .expect("decode change record");
            applier
                .apply(
                    replica.db().as_ref(),
                    &decoded,
                    crate::replication::logical::ApplyMode::Replica,
                )
                .expect("apply record to replica");
            *applied_lsn = rec.lsn;
        }
    }

    #[test]
    fn b93_1p1r_drop_index_replicates_and_persists_across_reopen_for_table_and_document() {
        use crate::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};

        let dir = tempfile::tempdir().expect("tempdir");
        let primary_path = dir.path().join("b93_primary.rdb");
        let replica_path = dir.path().join("b93_replica.rdb");
        let open_primary = || {
            RedDBRuntime::with_options(
                crate::api::RedDBOptions::persistent(&primary_path)
                    .with_replication(crate::replication::ReplicationConfig::primary()),
            )
            .expect("open primary")
        };
        let open_replica = || {
            RedDBRuntime::with_options(crate::api::RedDBOptions::persistent(&replica_path))
                .expect("open replica")
        };

        let mut applied_lsn = 0u64;
        {
            let primary = open_primary();
            let replica = open_replica();

            // TABLE + DOCUMENT collections across both HASH and BTREE indexes.
            primary
                .execute_query("CREATE TABLE b93_tbl (id INT PRIMARY KEY, amount INT, tag TEXT)")
                .expect("create table");
            primary
                .execute_query("INSERT INTO b93_tbl (id, amount, tag) VALUES (1, 100, 'a')")
                .expect("insert table row");

            primary
                .execute_query("CREATE DOCUMENT b93_doc")
                .expect("create doc on primary");
            replica
                .execute_query("CREATE DOCUMENT b93_doc")
                .expect("create doc on replica");
            primary
                .execute_query(
                    r#"INSERT INTO b93_doc DOCUMENT VALUES ({"doc_id": 1, "amount": 50})"#,
                )
                .expect("insert doc");
            b93_sync_primary_to_replica(&primary, &replica, &mut applied_lsn);

            for (coll, idx_name, method, col) in [
                ("b93_tbl", "idx_tbl_hash", "HASH", "amount"),
                ("b93_tbl", "idx_tbl_btree", "BTREE", "tag"),
                ("b93_doc", "idx_doc_hash", "HASH", "amount"),
                ("b93_doc", "idx_doc_btree", "BTREE", "doc_id"),
            ] {
                let before_create = primary.primary_logical_head_lsn();
                primary
                    .execute_query(&format!(
                        "CREATE INDEX {idx_name} ON {coll} USING {method} ({col})"
                    ))
                    .expect("create index");
                assert!(
                    primary.primary_logical_head_lsn() > before_create,
                    "{idx_name}: CREATE INDEX must advance head LSN"
                );
                b93_sync_primary_to_replica(&primary, &replica, &mut applied_lsn);
                assert!(
                    replica
                        .index_store_ref()
                        .list_indices(coll)
                        .iter()
                        .any(|idx| idx.name == idx_name),
                    "{idx_name}: replica must see created index"
                );

                // DROP INDEX inside explicit BEGIN must fail closed without advancing head or dropping.
                let before_tx = primary.primary_logical_head_lsn();
                set_current_connection_id(93_001);
                primary.execute_query("BEGIN").expect("begin");
                let tx_drop = primary.execute_query(&format!("DROP INDEX {idx_name} ON {coll}"));
                primary.execute_query("ROLLBACK").expect("rollback");
                clear_current_connection_id();
                assert!(
                    tx_drop.is_err(),
                    "{idx_name}: DROP INDEX inside explicit tx must fail closed"
                );
                assert_eq!(primary.primary_logical_head_lsn(), before_tx);
                assert!(primary
                    .index_store_ref()
                    .list_indices(coll)
                    .iter()
                    .any(|idx| idx.name == idx_name));

                // Autocommit DROP INDEX must advance primary head LSN and drop on replica.
                let before_drop = primary.primary_logical_head_lsn();
                primary
                    .execute_query(&format!("DROP INDEX {idx_name} ON {coll}"))
                    .expect("drop index");
                assert!(
                    primary.primary_logical_head_lsn() > before_drop,
                    "{idx_name}: DROP INDEX must advance replication head LSN"
                );
                b93_sync_primary_to_replica(&primary, &replica, &mut applied_lsn);
                assert!(
                    !replica
                        .index_store_ref()
                        .list_indices(coll)
                        .iter()
                        .any(|idx| idx.name == idx_name),
                    "{idx_name}: live replica must drop index"
                );
            }
            primary.checkpoint().expect("primary checkpoint");
            replica.checkpoint().expect("replica checkpoint");
        }

        // Cold reopen: BOTH Primary and Replica must still have all 4 indexes dropped.
        let primary_reopened = open_primary();
        let replica_reopened = open_replica();
        for (coll, idx_name) in [
            ("b93_tbl", "idx_tbl_hash"),
            ("b93_tbl", "idx_tbl_btree"),
            ("b93_doc", "idx_doc_hash"),
            ("b93_doc", "idx_doc_btree"),
        ] {
            assert!(
                !primary_reopened
                    .index_store_ref()
                    .list_indices(coll)
                    .iter()
                    .any(|idx| idx.name == idx_name),
                "{idx_name}: reopened primary must keep index dropped"
            );
            assert!(
                !replica_reopened
                    .index_store_ref()
                    .list_indices(coll)
                    .iter()
                    .any(|idx| idx.name == idx_name),
                "{idx_name}: reopened replica must keep index dropped"
            );
        }
    }

    #[test]
    fn b93_1p1r_same_name_index_recreate_with_new_definition_replaces_stale_replica_index() {
        let dir = tempfile::tempdir().expect("tempdir");
        let primary_path = dir.path().join("b93_recreate_p.rdb");
        let replica_path = dir.path().join("b93_recreate_r.rdb");
        let open_primary = || {
            RedDBRuntime::with_options(
                crate::api::RedDBOptions::persistent(&primary_path)
                    .with_replication(crate::replication::ReplicationConfig::primary()),
            )
            .expect("open primary")
        };
        let open_replica = || {
            RedDBRuntime::with_options(crate::api::RedDBOptions::persistent(&replica_path))
                .expect("open replica")
        };

        let mut applied_lsn = 0u64;
        {
            let primary = open_primary();
            let replica = open_replica();

            primary.execute_query("CREATE DOCUMENT b93_rec").unwrap();
            replica.execute_query("CREATE DOCUMENT b93_rec").unwrap();
            primary
                .execute_query(
                    r#"INSERT INTO b93_rec DOCUMENT VALUES ({"doc_id": 10, "amount": 500})"#,
                )
                .unwrap();
            primary
                .execute_query(
                    r#"INSERT INTO b93_rec DOCUMENT VALUES ({"doc_id": 20, "amount": 900})"#,
                )
                .unwrap();
            b93_sync_primary_to_replica(&primary, &replica, &mut applied_lsn);

            // 1. Create HASH(amount) -> replicate.
            primary
                .execute_query("CREATE INDEX idx_x ON b93_rec USING HASH (amount)")
                .unwrap();
            b93_sync_primary_to_replica(&primary, &replica, &mut applied_lsn);

            // 2. DROP INDEX idx_x -> CREATE INDEX idx_x USING BTREE (doc_id) -> replicate.
            primary
                .execute_query("DROP INDEX idx_x ON b93_rec")
                .unwrap();
            primary
                .execute_query("CREATE INDEX idx_x ON b93_rec USING BTREE (doc_id)")
                .unwrap();
            b93_sync_primary_to_replica(&primary, &replica, &mut applied_lsn);

            for (label, rt) in [("primary", &primary), ("replica", &replica)] {
                let idx = rt
                    .index_store_ref()
                    .list_indices("b93_rec")
                    .into_iter()
                    .find(|i| i.name == "idx_x")
                    .unwrap_or_else(|| panic!("{label}: idx_x must exist"));
                assert_eq!(
                    idx.method,
                    super::index_store::IndexMethodKind::BTree,
                    "{label}: idx_x method must be BTREE"
                );
                assert_eq!(idx.columns, vec!["doc_id".to_string()]);
            }

            // 3. Defense-in-depth: even if `apply_replicated_create_index` runs directly
            //    while a same-name stale definition is still loaded, it must replace it!
            replica
                .apply_replicated_create_index(&crate::replication::logical::ReplicatedIndexSpec {
                    name: "idx_x".to_string(),
                    table: "b93_rec".to_string(),
                    columns: vec!["amount".to_string()],
                    method: "hash".to_string(),
                    unique: false,
                    drop: false,
                })
                .expect("replace stale same-name index");
            let replaced = replica
                .index_store_ref()
                .list_indices("b93_rec")
                .into_iter()
                .find(|i| i.name == "idx_x")
                .expect("replaced idx_x");
            assert_eq!(replaced.method, super::index_store::IndexMethodKind::Hash);
            assert_eq!(replaced.columns, vec!["amount".to_string()]);

            // Restore back to BTREE(doc_id) before reopen check.
            replica
                .apply_replicated_create_index(&crate::replication::logical::ReplicatedIndexSpec {
                    name: "idx_x".to_string(),
                    table: "b93_rec".to_string(),
                    columns: vec!["doc_id".to_string()],
                    method: "btree".to_string(),
                    unique: false,
                    drop: false,
                })
                .expect("restore btree idx_x");

            primary.checkpoint().expect("primary checkpoint");
            replica.checkpoint().expect("replica checkpoint");
        }

        // Cold reopen: BOTH Primary and Replica must have BTREE(doc_id), never stale HASH(amount).
        for (label, rt) in [("primary", open_primary()), ("replica", open_replica())] {
            let idx = rt
                .index_store_ref()
                .list_indices("b93_rec")
                .into_iter()
                .find(|i| i.name == "idx_x")
                .unwrap_or_else(|| panic!("{label} reopened: idx_x must exist"));
            assert_eq!(
                idx.method,
                super::index_store::IndexMethodKind::BTree,
                "{label} reopened: idx_x must be BTREE"
            );
            assert_eq!(idx.columns, vec!["doc_id".to_string()]);
            let range = rt
                .execute_query("SELECT doc_id FROM b93_rec WHERE doc_id >= 15")
                .expect("range query after reopen");
            assert_eq!(range.result.records.len(), 1);
        }
    }

    #[test]
    fn b93b_create_index_fails_closed_in_explicit_tx_and_savepoint_preserving_duplicate_writes() {
        use crate::api::RedDBError;
        use crate::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};

        let dir = tempfile::tempdir().expect("tempdir");
        let primary_path = dir.path().join("b93b_primary.rdb");
        let replica_path = dir.path().join("b93b_replica.rdb");
        let open_primary = || {
            RedDBRuntime::with_options(
                crate::api::RedDBOptions::persistent(&primary_path)
                    .with_replication(crate::replication::ReplicationConfig::primary()),
            )
            .expect("open primary")
        };
        let open_replica = || {
            RedDBRuntime::with_options(crate::api::RedDBOptions::persistent(&replica_path))
                .expect("open replica")
        };

        let mut applied_lsn = 0u64;
        {
            let primary = open_primary();
            let replica = open_replica();

            primary
                .execute_query(
                    "CREATE TABLE b93b_tbl (id INT PRIMARY KEY, amount INT, status TEXT)",
                )
                .unwrap();
            primary
                .execute_query("INSERT INTO b93b_tbl (id, amount, status) VALUES (1, 10, 'open')")
                .unwrap();

            primary.execute_query("CREATE DOCUMENT b93b_doc").unwrap();
            replica.execute_query("CREATE DOCUMENT b93b_doc").unwrap();
            primary
                .execute_query(
                    r#"INSERT INTO b93b_doc DOCUMENT VALUES ({"doc_id": 1, "amount": 10, "tag": "a"})"#,
                )
                .unwrap();
            b93_sync_primary_to_replica(&primary, &replica, &mut applied_lsn);
            let head_before = primary.primary_logical_head_lsn();

            // 1. Plain BEGIN -> CREATE [UNIQUE] INDEX -> ROLLBACK fails closed for TABLE/DOCUMENT
            //    x HASH/BTREE/UNIQUE/BITMAP without advancing head LSN or registering any index.
            for (idx, sql) in [
                "CREATE INDEX idx_t_hash ON b93b_tbl USING HASH (amount)",
                "CREATE UNIQUE INDEX idx_t_uniq_hash ON b93b_tbl USING HASH (amount)",
                "CREATE INDEX idx_t_btree ON b93b_tbl USING BTREE (amount)",
                "CREATE INDEX idx_t_bitmap ON b93b_tbl USING BITMAP (status)",
                "CREATE INDEX IF NOT EXISTS idx_t_ine_new ON b93b_tbl USING HASH (amount)",
                "CREATE INDEX idx_d_hash ON b93b_doc USING HASH (amount)",
                "CREATE UNIQUE INDEX idx_d_uniq_btree ON b93b_doc USING BTREE (amount)",
                "CREATE UNIQUE INDEX IF NOT EXISTS idx_d_ine_new ON b93b_doc USING BTREE (amount)",
            ]
            .into_iter()
            .enumerate()
            {
                set_current_connection_id(93_200 + idx as u64);
                primary.execute_query("BEGIN").unwrap();
                let outcome = primary.execute_query(sql);
                let head_during = primary.primary_logical_head_lsn();
                primary.execute_query("ROLLBACK").unwrap();
                clear_current_connection_id();
                assert!(
                    matches!(outcome, Err(RedDBError::InvalidOperation(_))),
                    "{sql}: expected InvalidOperation inside BEGIN, got {outcome:?}"
                );
                assert_eq!(
                    head_during, head_before,
                    "{sql}: must not advance head LSN inside BEGIN"
                );
                assert_eq!(primary.primary_logical_head_lsn(), head_before);
            }

            // 2. SAVEPOINT -> CREATE UNIQUE INDEX -> ROLLBACK TO SAVEPOINT -> COMMIT also fails closed.
            set_current_connection_id(93_250);
            primary.execute_query("BEGIN").unwrap();
            primary.execute_query("SAVEPOINT sp1").unwrap();
            let sp_tbl = primary.execute_query(
                "CREATE UNIQUE INDEX idx_sp_tbl_uniq ON b93b_tbl USING HASH (amount)",
            );
            let sp_doc = primary.execute_query(
                "CREATE UNIQUE INDEX idx_sp_doc_uniq ON b93b_doc USING BTREE (amount)",
            );
            assert!(matches!(sp_tbl, Err(RedDBError::InvalidOperation(_))));
            assert!(matches!(sp_doc, Err(RedDBError::InvalidOperation(_))));
            primary.execute_query("ROLLBACK TO SAVEPOINT sp1").unwrap();
            primary.execute_query("COMMIT").unwrap();
            clear_current_connection_id();
            assert_eq!(primary.primary_logical_head_lsn(), head_before);

            // 3. Write-impact assertion: subsequent duplicate `amount = 10` INSERTs MUST SUCCEED
            //    on both TABLE and DOCUMENT (no leaked UNIQUE constraint!) and replicate identically.
            primary
                .execute_query("INSERT INTO b93b_tbl (id, amount, status) VALUES (37, 10, 'dup')")
                .expect("duplicate amount=10 INSERT into TABLE must succeed after aborted CREATE UNIQUE INDEX");
            primary
                .execute_query(
                    r#"INSERT INTO b93b_doc DOCUMENT VALUES ({"doc_id": 37, "amount": 10, "tag": "dup"})"#,
                )
                .expect("duplicate amount=10 INSERT into DOCUMENT must succeed after aborted CREATE UNIQUE INDEX");
            b93_sync_primary_to_replica(&primary, &replica, &mut applied_lsn);

            // 4. Autocommit CREATE INDEX positive controls still succeed and replicate.
            primary
                .execute_query("CREATE INDEX idx_t_live ON b93b_tbl USING HASH (amount)")
                .expect("autocommit table CREATE INDEX");
            primary
                .execute_query("CREATE INDEX idx_d_live ON b93b_doc USING BTREE (amount)")
                .expect("autocommit document CREATE INDEX");
            b93_sync_primary_to_replica(&primary, &replica, &mut applied_lsn);

            // 5. CREATE INDEX IF NOT EXISTS on an ALREADY-EXISTING index must also fail closed inside BEGIN.
            let head_after_live = primary.primary_logical_head_lsn();
            set_current_connection_id(93_260);
            primary.execute_query("BEGIN").unwrap();
            let ine_existing = primary.execute_query(
                "CREATE INDEX IF NOT EXISTS idx_t_live ON b93b_tbl USING HASH (amount)",
            );
            primary.execute_query("ROLLBACK").unwrap();
            clear_current_connection_id();
            assert!(
                matches!(ine_existing, Err(RedDBError::InvalidOperation(_))),
                "CREATE INDEX IF NOT EXISTS on existing index inside BEGIN must fail closed"
            );
            assert_eq!(primary.primary_logical_head_lsn(), head_after_live);

            primary.checkpoint().expect("primary checkpoint");
            replica.checkpoint().expect("replica checkpoint");
        }

        // Cold reopen BOTH Primary and Replica: zero aborted indexes, both duplicate amount=10 rows
        // present, and only the autocommit live indexes exist.
        for (label, rt) in [("primary", open_primary()), ("replica", open_replica())] {
            let tbl_rows = rt
                .execute_query("SELECT id FROM b93b_tbl WHERE amount = 10")
                .expect("select table amount=10");
            assert_eq!(
                tbl_rows.result.records.len(),
                2,
                "{label}: both duplicate table rows must persist"
            );
            let doc_rows = rt
                .execute_query("SELECT doc_id FROM b93b_doc WHERE amount = 10")
                .expect("select doc amount=10");
            assert_eq!(
                doc_rows.result.records.len(),
                2,
                "{label}: both duplicate document rows must persist"
            );

            let tbl_idx_names: Vec<String> = rt
                .index_store_ref()
                .list_indices("b93b_tbl")
                .into_iter()
                .map(|i| i.name)
                .collect();
            assert!(
                tbl_idx_names.contains(&"idx_t_live".to_string()),
                "{label}: autocommit idx_t_live must persist"
            );
            for aborted in [
                "idx_t_hash",
                "idx_t_uniq_hash",
                "idx_t_btree",
                "idx_t_bitmap",
                "idx_t_ine_new",
                "idx_sp_tbl_uniq",
            ] {
                assert!(
                    !tbl_idx_names.contains(&aborted.to_string()),
                    "{label}: aborted index '{aborted}' must not persist"
                );
            }

            let doc_idx_names: Vec<String> = rt
                .index_store_ref()
                .list_indices("b93b_doc")
                .into_iter()
                .map(|i| i.name)
                .collect();
            assert!(
                doc_idx_names.contains(&"idx_d_live".to_string()),
                "{label}: autocommit idx_d_live must persist"
            );
            for aborted in [
                "idx_d_hash",
                "idx_d_uniq_btree",
                "idx_d_ine_new",
                "idx_sp_doc_uniq",
            ] {
                assert!(
                    !doc_idx_names.contains(&aborted.to_string()),
                    "{label}: aborted index '{aborted}' must not persist"
                );
            }
        }
    }

    #[test]
    fn create_vector_partition_by_persists_across_crash_restart_and_clears_on_drop() {
        let dir = tempfile::tempdir().expect("tempdir");
        let db_path = dir.path().join("vector_partition_by.rdb");
        let open_rt = || {
            RedDBRuntime::with_options(crate::api::RedDBOptions::persistent(&db_path))
                .expect("open persistent runtime")
        };

        // 1. Create partitioned & unpartitioned vector collections, then simulate crash
        //    (drop without checkpoint) to verify WAL durability.
        {
            let rt = open_rt();
            rt.execute_query(
                "CREATE VECTOR agent_memories DIM 4 METRIC cosine PARTITION BY (org_id, space_id)",
            )
            .expect("create partitioned vector");
            rt.execute_query("CREATE VECTOR plain_vecs DIM 4 METRIC l2")
                .expect("create plain vector");

            assert_eq!(
                rt.vector_partition_by("agent_memories")
                    .expect("read partition_by"),
                vec!["org_id".to_string(), "space_id".to_string()]
            );
            assert!(rt
                .vector_partition_by("plain_vecs")
                .expect("read plain partition_by")
                .is_empty());

            // Reject invalid / duplicate partition columns fail-closed.
            assert!(rt
                .execute_query("CREATE VECTOR bad_empty DIM 4 METRIC cosine PARTITION BY ()")
                .is_err());
            assert!(rt
                .execute_query(
                    "CREATE VECTOR bad_dup DIM 4 METRIC cosine PARTITION BY (org_id, ORG_ID)"
                )
                .is_err());
        }

        // 2. Crash recovery reopen (no prior checkpoint): columns must survive WAL replay.
        {
            let rt = open_rt();
            assert_eq!(
                rt.vector_partition_by("agent_memories")
                    .expect("read after crash reopen"),
                vec!["org_id".to_string(), "space_id".to_string()]
            );
            assert!(rt
                .vector_partition_by("plain_vecs")
                .expect("read plain after crash reopen")
                .is_empty());
            rt.checkpoint().expect("checkpoint");
        }

        // 3. Cold restart after checkpoint: columns remain durable; DROP VECTOR clears them.
        {
            let rt = open_rt();
            assert_eq!(
                rt.vector_partition_by("agent_memories")
                    .expect("read after checkpoint reopen"),
                vec!["org_id".to_string(), "space_id".to_string()]
            );
            rt.execute_query("DROP VECTOR agent_memories")
                .expect("drop partitioned vector");
            assert!(rt
                .vector_partition_by("agent_memories")
                .expect("read after drop")
                .is_empty());
            rt.checkpoint().expect("checkpoint after drop");
        }

        // 4. Reopen after DROP VECTOR: partition metadata remains cleared.
        {
            let rt = open_rt();
            assert!(rt
                .vector_partition_by("agent_memories")
                .expect("read after drop reopen")
                .is_empty());
            assert!(rt
                .vector_partition_by("plain_vecs")
                .expect("plain remains empty")
                .is_empty());
        }
    }
}
