//! DDL execution: CREATE TABLE, DROP TABLE, ALTER TABLE via SQL AST
//!
//! Translates DDL statements into collection-level operations on the
//! underlying `UnifiedStore`.  RedDB uses a flexible schema-on-read
//! model, so column definitions are advisory metadata rather than
//! rigid constraints.

use super::*;
use crate::catalog::CollectionModel;
use crate::runtime::audit_log::{AuditAuthSource, AuditEvent, AuditFieldEscaper, Outcome};
use crate::runtime::ddl::polymorphic_resolver;
use reddb_engine::catalog::ddl::declared_column_contract_from_ddl;
use reddb_rql::analyzer::analyze_create_table;
use reddb_rql::ast::CreateColumnDef;
use reddb_rql::ast::{
    CreateVcsRefQuery, DropForkQuery, DropVcsRefQuery, ForkStoreQuery, VcsRefKind,
};
use std::collections::{BTreeSet, HashMap, HashSet};

fn vault_master_key_ref(collection: &str) -> String {
    format!("red.vault.{collection}.master_key")
}

fn ddl_already_exists_or_err(
    raw_query: &str,
    label: &str,
    name: &str,
    if_not_exists: bool,
) -> CommandResult {
    let msg = format!("{label} '{name}' already exists");
    if if_not_exists {
        Ok(RuntimeQueryResult::ok_message(
            raw_query.to_string(),
            &msg,
            "create",
        ))
    } else {
        Err(RedDBError::Query(msg))
    }
}

fn ddl_missing_or_err(
    raw_query: &str,
    label: &str,
    name: &str,
    if_exists: bool,
    verb: &'static str,
) -> CommandResult {
    if if_exists {
        Ok(RuntimeQueryResult::ok_message(
            raw_query.to_string(),
            &format!("{label} '{name}' does not exist"),
            verb,
        ))
    } else {
        Err(RedDBError::NotFound(format!("{label} '{name}' not found")))
    }
}

fn resolve_entity_index_col<'a>(
    e: &'a crate::storage::UnifiedEntity,
    col: &str,
    uuid_columns: &[String],
) -> Option<std::borrow::Cow<'a, Value>> {
    let raw = match &e.data {
        crate::storage::EntityData::Row(row) => {
            super::index_store::index_field_value_from(col, |name| row.get_field(name))
        }
        crate::storage::EntityData::Node(node) => {
            super::index_store::index_field_value_from(col, |name| node.properties.get(name))
        }
        crate::storage::EntityData::TimeSeries(ts) => {
            super::index_store::index_field_value_from(col, |name| ts.fields.get(name))
        }
        _ => None,
    }?;
    if let Some(uuid) = super::index_store::legacy_index_uuid(uuid_columns, col, raw.as_ref()) {
        Some(std::borrow::Cow::Owned(uuid))
    } else {
        Some(raw)
    }
}

fn refresh_analyzed_table_stats(store: &UnifiedStore, table: &str) {
    if let Some(analyzed) =
        crate::storage::query::planner::stats_catalog::analyze_collection(store, table)
    {
        crate::storage::query::planner::stats_catalog::persist_table_stats(store, &analyzed);
    }
}

impl RedDBRuntime {
    fn check_ddl_writable_collection(&self, name: &str) -> RedDBResult<()> {
        self.check_write(crate::runtime::write_gate::WriteKind::Ddl)?;
        reject_query_if!(is_system_schema_name(name), "system schema is read-only");
        Ok(())
    }
    /// Execute CREATE TABLE
    ///
    /// Creates a new collection in the store.  Column definitions are
    /// recorded for introspection but do not enforce rigid schema
    /// constraints.
    pub fn execute_create_table(&self, raw_query: &str, query: &CreateTableQuery) -> CommandResult {
        if query.collection_model != CollectionModel::Table {
            reject_query_if!(
                query.columns.iter().any(|column| {
                    column.generated.is_some()
                        || column.check.is_some()
                        || column.identity.is_some()
                }),
                "schema expressions currently require TABLE collections"
            );
            reject_query_if!(
                !query.foreign_keys.is_empty(),
                "foreign keys require a declared SQL table"
            );
            return self.execute_create_keyed_collection(raw_query, query);
        }
        self.check_ddl_writable_collection(&query.name)?;
        let store = self.inner.db.snapshot().store();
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
        // Check if the collection already exists.
        let publication = store.vault_publication_lock.lock();
        if store.get_collection(&query.name).is_some() {
            return ddl_already_exists_or_err(raw_query, "table", &query.name, query.if_not_exists);
        }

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
                .map_err(RedDBError::internal)?;
        }
        let replicated_tenant_column = query
            .tenant_by
            .as_ref()
            .filter(|_| self.primary_replication().is_some());
        let partition = query.partition_by.as_ref().map(|spec| {
            let kind = match spec.kind {
                reddb_rql::ast::PartitionKind::Range => "range",
                reddb_rql::ast::PartitionKind::List => "list",
                reddb_rql::ast::PartitionKind::Hash => "hash",
            };
            (kind, &spec.column)
        });
        if replicated_tenant_column.is_none() {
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
                .map_err(RedDBError::internal)?;
        }
        for subscription in &contract.subscriptions {
            ensure_event_target_queue(self, &subscription.target_queue)?;
        }
        let pk_columns = contract
            .table_def
            .as_ref()
            .map(|table| table.primary_key.clone())
            .unwrap_or_default();
        let owner = crate::runtime::impl_core::current_tenant();
        if let Some(column) = replicated_tenant_column {
            self.create_replicated_tenant_table(
                contract,
                crate::replication::logical::CatalogCreateOptions {
                    owner,
                    tenant_column: Some(column.clone()),
                    partition: partition.map(|(kind, column)| (kind.into(), column.clone())),
                },
            )?;
        } else {
            if let Some(default_ttl_ms) = query.default_ttl_ms {
                self.inner
                    .db
                    .snapshot()
                    .set_collection_default_ttl_ms(&query.name, default_ttl_ms);
            }
            self.persist_local_collection_contract(&query.name, contract, owner, false)?;
        }
        drop(publication);
        self.refresh_table_planner_stats(&query.name);
        let columns: Vec<String> = query.columns.iter().map(|col| col.name.clone()).collect();
        self.notify_collection_created(&query.name, columns, query.description.clone(), true);
        // Partition metadata (Phase 2.2 PG parity).
        //
        // When the CREATE TABLE carries a `PARTITION BY RANGE|LIST|HASH (col)`
        // clause, stamp the partition config into `red.config` under
        // `partition.{table}.{by,column}`. Children are registered separately
        // via `ALTER TABLE parent ATTACH PARTITION child ...`.
        if let Some((kind, column)) = partition.filter(|_| replicated_tenant_column.is_none()) {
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

    fn persist_local_collection_contract(
        &self,
        name: &str,
        contract: crate::physical::CollectionContract,
        owner: Option<String>,
        mark_turbo: bool,
    ) -> RedDBResult<()> {
        let db = self.inner.db.snapshot();
        db.save_collection_contract(contract)
            .map_err(RedDBError::internal)?;
        if let Some(tenant_id) = owner {
            db.store().set_config_tree(
                &format!("collection_tenants.{name}"),
                &crate::serde_json::Value::String(tenant_id),
            );
        }
        if mark_turbo {
            crate::runtime::vector_turbo_kind::mark_as_turbo(&db.store(), name);
        }
        db.persist_metadata().map_err(RedDBError::internal)?;
        Ok(())
    }

    fn notify_collection_created(
        &self,
        name: &str,
        columns: Vec<String>,
        description: Option<String>,
        sync_descriptions: bool,
    ) {
        self.invalidate_result_cache();
        self.schema_vocabulary_apply(
            crate::runtime::schema_vocabulary::DdlEvent::CreateCollection {
                collection: name.to_string(),
                columns,
                type_tags: Vec::new(),
                description,
            },
        );
        if sync_descriptions {
            self.schema_vocabulary_sync_descriptions(name);
        }
    }

    fn execute_create_keyed_collection(
        &self,
        raw_query: &str,
        query: &CreateTableQuery,
    ) -> CommandResult {
        self.check_ddl_writable_collection(&query.name)?;
        let store = self.inner.db.snapshot().store();
        let replicate_kv =
            query.collection_model == CollectionModel::Kv && self.primary_replication().is_some();
        let _publication = replicate_kv.then(|| store.vault_publication_lock.lock());
        let label = polymorphic_resolver::model_name(query.collection_model);
        if store.get_collection(&query.name).is_some() {
            return ddl_already_exists_or_err(raw_query, label, &query.name, query.if_not_exists);
        }

        if query.collection_model == CollectionModel::Vault {
            self.reject_vault_transaction()?;
            self.provision_vault_key_material(&query.name, query.vault_own_master_key)?;
        }
        if !replicate_kv {
            store
                .create_collection(&query.name)
                .map_err(RedDBError::internal)?;
        }
        if query.collection_model == CollectionModel::Vault {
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
        if query.collection_model == CollectionModel::Metrics {
            for spec in &query.metrics_rollup_policies {
                let policy = crate::storage::timeseries::retention::DownsamplePolicy::parse(spec)
                    .ok_or_else(|| {
                    RedDBError::Query(format!("invalid metrics rollup policy '{}'", spec))
                })?;
                reject_query_if!(
                    policy.source != "raw",
                    "invalid metrics rollup policy '{}': metrics v0 rollups must use raw as source",
                    spec
                );
                reject_query_if!(!matches!(
                    policy.aggregation.as_str(),
                    "avg" | "sum" | "min" | "max" | "count"
                ), "invalid metrics rollup policy '{}': supported aggregations are avg, sum, min, max, count",
                        spec);
            }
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
        let mut contract = if query.collection_model == CollectionModel::Metrics {
            metrics_collection_contract(query)
        } else {
            keyed_collection_contract(
                &query.name,
                query.collection_model,
                query.analytics_config.clone(),
            )
        };
        contract.description = query.description.clone();
        if replicate_kv {
            self.create_replicated_kv(contract, crate::runtime::impl_core::current_tenant())?;
        } else {
            self.persist_local_collection_contract(
                &query.name,
                contract,
                crate::runtime::impl_core::current_tenant(),
                false,
            )?;
        }
        drop(_publication);
        self.notify_collection_created(&query.name, Vec::new(), query.description.clone(), true);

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
            crate::catalog::CollectionModel::Graph,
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
    ) -> CommandResult {
        let model = match query.kind.as_str() {
            "graph" => CollectionModel::Graph,
            "document" => CollectionModel::Document,
            "metrics" => CollectionModel::Metrics,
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
                };
                let result = self.execute_create_vector(raw_query, &create)?;
                if let Some(description) = &query.description {
                    if let Some(mut contract) =
                        self.inner.db.snapshot().collection_contract(&query.name)
                    {
                        contract.description = Some(description.clone());
                        self.inner
                            .db
                            .snapshot()
                            .save_collection_contract(contract)
                            .map_err(|err| RedDBError::Internal(err.to_string()))?;
                        self.schema_vocabulary_sync_descriptions(&query.name);
                    }
                }
                // Issue #693 — durable kind marker that distinguishes
                // this collection from the legacy `vector` path on
                // every restart. Runtime state (TurboQuantIndex +
                // TurboExtent) is lazily materialised by
                // `RedDB::turbo_state` on first INSERT/SEARCH so the
                // marker is the only thing that needs to survive.
                let store = self.inner.db.snapshot().store();
                crate::runtime::vector_turbo_kind::mark_as_turbo(&store, &query.name);
                self.inner
                    .db
                    .snapshot()
                    .persist_metadata()
                    .map_err(|err| RedDBError::Internal(err.to_string()))?;
                // Eagerly construct the state so the TurboExtent (if
                // any) is reserved at creation time rather than on
                // first INSERT. Errors are swallowed: the lazy path in
                // `turbo_state` will retry on the next access.
                let _ = self.inner.db.snapshot().turbo_state(&query.name);
                return Ok(result);
            }
            // KIND blockchain — issue #523 foundation: stored on top of a
            // Table-shaped collection. The `chain` marker + reserved-column
            // discipline make the difference. Schema validation, conflict
            // retries, and `verify_chain` come in later iterations.
            "blockchain" => CollectionModel::Table,
            other => {
                return Err(RedDBError::Query(format!(
                    "NOT_YET_SUPPORTED: CREATE COLLECTION KIND {other} is not implemented"
                )));
            }
        };
        let create = CreateTableQuery {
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
            timestamps: false,
            partition_by: None,
            tenant_by: None,
            append_only: false,
            subscriptions: Vec::new(),
            analytics_config: Vec::new(),
            vault_own_master_key: false,
            ai_policy: None,
        };
        let result = self.execute_create_table(raw_query, &create)?;
        if query.kind == "blockchain" {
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
        blockchain_kind::try_mark_as_chain(&store, name)?;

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
        store
            .insert_auto(name, entity)
            .map_err(RedDBError::internal)?;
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
    ) -> CommandResult {
        self.check_ddl_writable_collection(&query.name)?;
        let store = self.inner.db.snapshot().store();
        if store.get_collection(&query.name).is_some() {
            return ddl_already_exists_or_err(
                raw_query,
                "vector",
                &query.name,
                query.if_not_exists,
            );
        }

        store
            .create_collection(&query.name)
            .map_err(|err| RedDBError::Internal(err.to_string()))?;
        // Slice G (#675) — register `vector.turbo` as the built-in baseline for newly-created vectors.
        self.persist_local_collection_contract(
            &query.name,
            vector_collection_contract(query),
            crate::runtime::impl_core::current_tenant(),
            true,
        )?;
        let _ = self.inner.db.snapshot().turbo_state(&query.name);
        self.notify_collection_created(&query.name, Vec::new(), None, false);

        Ok(RuntimeQueryResult::ok_message(
            raw_query.to_string(),
            &format!("vector '{}' created", query.name),
            "create",
        ))
    }

    fn provision_vault_key_material(
        &self,
        collection: &str,
        own_master_key: bool,
    ) -> RedDBResult<()> {
        let auth_store = self.inner.auth_store.read().clone().ok_or_else(|| {
            RedDBError::Query("CREATE VAULT requires an enabled, unsealed vault".to_string())
        })?;
        reject_query_if!(
            !auth_store.is_vault_backed(),
            "CREATE VAULT requires an enabled, unsealed vault"
        );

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
    pub fn execute_drop_table(&self, raw_query: &str, query: &DropTableQuery) -> CommandResult {
        self.execute_drop_typed_collection(
            raw_query,
            &query.name,
            query.if_exists,
            CollectionModel::Table,
            "table",
        )
    }

    pub fn execute_drop_graph(&self, raw_query: &str, query: &DropGraphQuery) -> CommandResult {
        self.execute_drop_typed_collection(
            raw_query,
            &query.name,
            query.if_exists,
            CollectionModel::Graph,
            "graph",
        )
    }

    pub fn execute_drop_vector(&self, raw_query: &str, query: &DropVectorQuery) -> CommandResult {
        self.execute_drop_typed_collection(
            raw_query,
            &query.name,
            query.if_exists,
            CollectionModel::Vector,
            "vector",
        )
    }

    pub fn execute_drop_document(
        &self,
        raw_query: &str,
        query: &DropDocumentQuery,
    ) -> CommandResult {
        self.execute_drop_typed_collection(
            raw_query,
            &query.name,
            query.if_exists,
            CollectionModel::Document,
            "document",
        )
    }

    pub fn execute_drop_kv(&self, raw_query: &str, query: &DropKvQuery) -> CommandResult {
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
    ) -> CommandResult {
        self.check_ddl_writable_collection(&query.name)?;
        let store = self.inner.db.snapshot().store();
        let _publication = store.vault_publication_lock.lock();
        self.vcs_reject_destructive_ddl(&query.name)?;
        self.refuse_referenced_table_ddl(&query.name)?;
        if store.get_collection(&query.name).is_none() {
            return ddl_missing_or_err(
                raw_query,
                "collection",
                &query.name,
                query.if_exists,
                "drop",
            );
        }

        let actual = polymorphic_resolver::resolve(
            &query.name,
            &self.inner.db.snapshot().catalog_model_snapshot(),
        )?;
        if let Some(expected) = query.model {
            polymorphic_resolver::ensure_model_match(expected, actual)?;
        }

        match actual {
            CollectionModel::Table => self.execute_drop_table(
                raw_query,
                &DropTableQuery {
                    name: query.name.clone(),
                    if_exists: query.if_exists,
                },
            ),
            CollectionModel::TimeSeries => self.execute_drop_timeseries(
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
            CollectionModel::Hll => self.execute_probabilistic_command(
                raw_query,
                &ProbabilisticCommand::DropHll {
                    name: query.name.clone(),
                    if_exists: query.if_exists,
                },
            ),
            CollectionModel::Sketch => self.execute_probabilistic_command(
                raw_query,
                &ProbabilisticCommand::DropSketch {
                    name: query.name.clone(),
                    if_exists: query.if_exists,
                },
            ),
            CollectionModel::Filter => self.execute_probabilistic_command(
                raw_query,
                &ProbabilisticCommand::DropFilter {
                    name: query.name.clone(),
                    if_exists: query.if_exists,
                },
            ),
            CollectionModel::Mixed => self.execute_drop_typed_collection(
                raw_query,
                &query.name,
                query.if_exists,
                CollectionModel::Mixed,
                "collection",
            ),
            other => self.execute_drop_typed_collection(
                raw_query,
                &query.name,
                query.if_exists,
                other,
                polymorphic_resolver::model_name(other),
            ),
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
            .map(|c| c.declared_model == crate::catalog::CollectionModel::Graph)
            .unwrap_or(false);
        reject_query_if!(
            !is_graph,
            "ALTER GRAPH ... ANALYTICS: '{name}' is not a graph collection"
        );
        Ok(())
    }

    /// Execute ALTER TABLE
    ///
    /// ADD COLUMN with a default backfills the new field. ALTER operations
    /// without a backfill update the table's metadata.
    pub fn execute_alter_table(&self, raw_query: &str, query: &AlterTableQuery) -> CommandResult {
        self.check_write(crate::runtime::write_gate::WriteKind::Ddl)?;
        let ddl_store = self.db().store();
        let _publication = ddl_store.vault_publication_lock.lock();
        if self.participates_in_foreign_key(&query.name) {
            for op in &query.operations {
                match op {
                    AlterOperation::DropColumn(col)
                    | AlterOperation::RenameColumn { from: col, .. }
                        if self.column_in_foreign_key(&query.name, col) =>
                    {
                        return Err(query_error!("column '{col}' is used by a foreign key"))
                    }
                    AlterOperation::SetRetention { .. } => {
                        self.refuse_referenced_table_ddl(&query.name)?;
                    }
                    AlterOperation::SetVersioned(true) => {
                        return Err(query_error!(
                            "versioned branches cannot enforce a cross-table foreign key"
                        ))
                    }
                    _ => {}
                }
            }
        }
        let existing_contract = self.inner.db.snapshot().collection_contract(&query.name);
        let expression_contract = existing_contract.as_ref().is_some_and(|contract| {
            crate::application::collection_contract_enforcer::has_contract_expressions(contract)
        });
        reject_query_if!(query.operations.iter().any(|operation| match operation {
            AlterOperation::AddColumn(column) => {
                expression_contract || column.generated.is_some() || column.check.is_some()
            }
            AlterOperation::DropColumn(_) | AlterOperation::RenameColumn { .. } => {
                expression_contract
            }
            _ => false,
        }), "ALTER of expression schemas requires validated backfill; create a new collection and import explicitly");
        reject_query_if!(
            query.operations.iter().any(|operation| {
                matches!(operation, AlterOperation::AddColumn(column) if column.identity.is_some())
            }),
            "adding an identity column to an existing table is unsupported"
        );

        let store = self.inner.db.snapshot().store();

        // Verify the table exists.
        let manager = store
            .get_collection(&query.name)
            .ok_or_else(|| RedDBError::NotFound(format!("table '{}' not found", query.name)))?;
        // This ALTER path changes only metadata. Existing rows keep their field
        // layout, so adding a shadowing column would expose envelope values and
        // dropping one would continue exposing the old application values.
        reject_query_if!(
            manager.count() != 0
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
                }),
            "changing declared timestamp columns on populated tables requires a row migration"
        );

        let mut messages = Vec::new();
        let mut proposed_contract = existing_contract
            .clone()
            .unwrap_or_else(|| default_collection_contract_for_existing_table(&query.name));
        apply_alter_operations_to_contract(&mut proposed_contract, &query.operations);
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
            reject_query_if!(query.operations.iter().any(|operation| {
                !matches!(operation, AlterOperation::AddColumn(column) if !column.unique && !column.primary_key)
            })
                || proposed_contract.declared_model != CollectionModel::Table
                || proposed_contract.append_only
                || proposed_contract.context_index_enabled
                || self.vcs_is_versioned(&query.name)?
                || self.inner.db.snapshot().hypertables().get(&query.name).is_some(), "backfilling column defaults requires an ordinary table and ADD COLUMN operations without new unique keys");
            reject_query_if!(
                !self.config_bool("concurrency.locking.enabled", true),
                "backfilling column defaults requires collection locking"
            );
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
            reject_query_if!(
                proposed_contract.declared_model != crate::catalog::CollectionModel::Table
                    || self
                        .inner
                        .db
                        .snapshot()
                        .hypertables()
                        .get(&query.name)
                        .is_some(),
                "SET RETENTION ... ON applies to tables with declared temporal columns"
            );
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
            reject_query_if!(
                !valid,
                "retention column '{column}' in '{}' must be a declared temporal NOT NULL column",
                query.name
            );
            reject_query_if!(
                query.operations.iter().any(|operation| match operation {
                    AlterOperation::DropColumn(name) => name == column,
                    AlterOperation::RenameColumn { from, to } => from == column || to == column,
                    _ => false,
                }),
                "unset retention before dropping or renaming its column '{column}'"
            );
        }
        for operation in &query.operations {
            let checked_column = match operation {
                AlterOperation::SetDescription {
                    column: Some(name), ..
                }
                | AlterOperation::SetColumnNotNull { column: name, .. }
                | AlterOperation::SetColumnDefault { column: name, .. }
                | AlterOperation::DropColumnDefault { column: name } => Some(name.as_str()),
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
        let (mut fields_added, mut fields_removed) = (Vec::new(), Vec::new());
        for op in &query.operations {
            match op {
                AlterOperation::AddColumn(col) => fields_added.push(col.name.clone()),
                AlterOperation::DropColumn(name) => fields_removed.push(name.clone()),
                _ => {}
            }
        }
        let invalidate_caches = || {
            self.invalidate_plan_cache();
            self.invalidate_result_cache();
        };
        let signer_actor = || {
            crate::runtime::impl_core::current_user_projected()
                .unwrap_or_else(|| "@system/alter".to_string())
        };

        for op in &query.operations {
            match op {
                AlterOperation::AddColumn(col) => {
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
                    messages.push(format!(
                        "column '{}' {} NOT NULL",
                        column,
                        if *not_null { "set" } else { "dropped" }
                    ));
                }
                AlterOperation::SetColumnDefault { column, .. } => {
                    messages.push(format!("column '{}' default set", column));
                }
                AlterOperation::DropColumnDefault { column } => {
                    messages.push(format!("column '{}' default dropped", column));
                }
                AlterOperation::AttachPartition { child, bound } => {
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
                    self.inner
                        .rls_enabled_tables
                        .write()
                        .insert(query.name.clone());
                    invalidate_caches();
                    messages.push(format!("row level security enabled on '{}'", query.name));
                }
                AlterOperation::DisableRowLevelSecurity => {
                    reject_query_if!(
                        self.tenant_column(&query.name).is_some(),
                        "disable tenancy before disabling row level security"
                    );
                    store.try_set_config_tree(
                        &format!("rls.enabled.{}", query.name),
                        &crate::serde_json::Value::Null,
                    )?;
                    self.inner.rls_enabled_tables.write().remove(&query.name);
                    invalidate_caches();
                    messages.push(format!("row level security disabled on '{}'", query.name));
                }
                AlterOperation::EnableTenancy { column } => {
                    store.try_set_config_tree(
                        &format!("tenant_tables.{}.column", query.name),
                        &crate::serde_json::Value::String(column.clone()),
                    )?;
                    self.register_tenant_table(&query.name, column);
                    invalidate_caches();
                    messages.push(format!(
                        "tenancy enabled on '{}' by column '{column}'",
                        query.name
                    ));
                }
                AlterOperation::DisableTenancy => {
                    if self.is_rls_enabled(&query.name)
                        && self.inner.rls_requires_policy.read().contains(&query.name)
                    {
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
                    invalidate_caches();
                    messages.push(format!("tenancy disabled on '{}'", query.name));
                }
                AlterOperation::SetAppendOnly(on) => {
                    messages.push(format!(
                        "append_only {} on '{}'",
                        if *on { "enabled" } else { "disabled" },
                        query.name
                    ));
                }
                AlterOperation::SetVersioned(on) => {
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
                    ensure_event_target_queue(self, &subscription.target_queue)?;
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
                    ensure_event_target_queue(self, &sub.target_queue)?;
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
                    reject_query_if!(
                        !crate::runtime::signed_writes_kind::try_is_signed(&store, &query.name)?,
                        "ALTER COLLECTION ADD SIGNER: '{}' has no signer registry; \
                             recreate it with CREATE COLLECTION ... SIGNED_BY (...)",
                        query.name
                    );
                    let actor = signer_actor();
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
                    reject_query_if!(
                        !crate::runtime::signed_writes_kind::try_is_signed(&store, &query.name)?,
                        "ALTER COLLECTION REVOKE SIGNER: '{}' has no signer registry",
                        query.name
                    );
                    let actor = signer_actor();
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
                    let has_ts_column = existing_contract
                        .as_ref()
                        .is_some_and(retention_timestamp_column_exists);
                    reject_query_if!(
                        column.is_none()
                            && proposed_contract.retention_column.is_none()
                            && !has_ts_column,
                        "ALTER COLLECTION SET RETENTION: '{}' has no timestamp \
                             column — declare a TIMESTAMP/TIMESTAMPMS/DATETIME column \
                             or enable WITH timestamps = true before setting a \
                             retention policy",
                        query.name
                    );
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
                    self.require_graph_for_analytics(&query.name)?;
                    let enabled: BTreeSet<crate::catalog::AnalyticsOutput> = existing_contract
                        .as_ref()
                        .map(|c| c.analytics_config.iter().map(|v| v.output).collect())
                        .unwrap_or_default();
                    for view in views {
                        let status = if enabled.contains(&view.output) {
                            "already enabled"
                        } else {
                            "enabled"
                        };
                        messages.push(format!(
                            "analytics '{}' {status} on '{}'",
                            view.output.as_str(),
                            query.name
                        ));
                    }
                }
                AlterOperation::DropAnalytics(output) => {
                    self.require_graph_for_analytics(&query.name)?;
                    let enabled = existing_contract
                        .as_ref()
                        .is_some_and(|c| c.analytics_config.iter().any(|v| v.output == *output));
                    reject_query_if!(!enabled, "ALTER GRAPH DROP ANALYTICS: analytics output '{}' is not enabled on graph '{}'",
                            output.as_str(),
                            query.name);
                    messages.push(format!(
                        "analytics '{}' disabled on '{}'",
                        output.as_str(),
                        query.name
                    ));
                }
            }
        }

        proposed_contract.version = proposed_contract.version.saturating_add(1);
        proposed_contract.updated_at_unix_ms = current_unix_ms();
        let sub_names: Vec<String> = if !fields_added.is_empty() || !fields_removed.is_empty() {
            proposed_contract
                .subscriptions
                .iter()
                .filter(|s| s.enabled)
                .map(|s| s.name.clone())
                .collect()
        } else {
            Vec::new()
        };
        let post_alter_columns: Vec<String> = proposed_contract
            .declared_columns
            .iter()
            .map(|col| col.name.clone())
            .collect();
        let post_alter_description = proposed_contract.description.clone();
        let db = self.inner.db.snapshot();
        if let Some(rows) = row_backfill.filter(|rows| !rows.replacements.is_empty()) {
            db.save_sql_alter_with_row_backfill(proposed_contract, rows)
                .map_err(RedDBError::internal)?;
        } else {
            db.save_collection_contract(proposed_contract)
                .map_err(RedDBError::internal)?;
        }
        // Issue #301 — emit OperatorEvent when column schema changes on a
        // collection that has active event subscriptions.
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

        self.clear_table_planner_stats(&query.name);
        self.invalidate_result_cache();
        self.schema_vocabulary_apply(
            crate::runtime::schema_vocabulary::DdlEvent::AlterCollection {
                collection: query.name.clone(),
                columns: post_alter_columns,
                type_tags: Vec::new(),
                description: post_alter_description,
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
        let mut entities = Vec::new();
        let mut failure = None;
        manager.try_for_each_entity(usize::MAX, |entity| {
            if snapshots.is_aborted(entity.xmin) {
                return true;
            }
            if snapshots.is_active(entity.xmin) || snapshots.is_active(entity.xmax) {
                failure = Some(query_error!("serialization conflict: table '{table}' has uncommitted rows; retry the schema change"));
                return false;
            }
            if let Err(error) = materialization_limit::guard(
                &self.inner.db.snapshot(),
                "ALTER TABLE column default backfill",
                entities.len().saturating_add(1),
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
                return Err(query_error!("'{table}' contains non-table rows"));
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
    ) -> CommandResult {
        self.check_write(crate::runtime::write_gate::WriteKind::Ddl)?;
        let connection_id = crate::runtime::impl_core::current_connection_id();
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

    pub fn execute_drop_vcs_ref(&self, raw_query: &str, query: &DropVcsRefQuery) -> CommandResult {
        self.check_write(crate::runtime::write_gate::WriteKind::Ddl)?;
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

    pub fn execute_fork_store(&self, raw_query: &str, query: &ForkStoreQuery) -> CommandResult {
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

    pub fn execute_drop_fork(&self, raw_query: &str, query: &DropForkQuery) -> CommandResult {
        self.check_write(crate::runtime::write_gate::WriteKind::Ddl)?;
        if !self.drop_fork_store(&query.name)? && !query.if_exists {
            return Err(RedDBError::NotFound(format!("store fork '{}'", query.name)));
        }
        Ok(RuntimeQueryResult::ok_message(
            raw_query.to_string(),
            &format!("store fork '{}' dropped", query.name),
            "drop_fork",
        ))
    }

    pub fn execute_promote_fork(&self, raw_query: &str, query: &PromoteForkQuery) -> CommandResult {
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
    ) -> CommandResult {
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
        reject_query_if!(
            !current_keys
                .into_iter()
                .eq(query.target.foreign_keys.iter()),
            "EXPLAIN ALTER cannot plan changes to foreign keys"
        );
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
        reject_query_if!(current_unique != target_unique, "NOT_YET_SUPPORTED: EXPLAIN ALTER cannot plan changes to table-level UNIQUE constraints");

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
    pub fn execute_create_index(&self, raw_query: &str, query: &CreateIndexQuery) -> CommandResult {
        self.check_write(crate::runtime::write_gate::WriteKind::Ddl)?;
        if query.concurrently {
            return self.create_concurrent_btree(raw_query, query);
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

        if let Some(existing) = self
            .inner
            .index_store
            .list_indices(&query.table)
            .into_iter()
            .find(|index| index.name == query.name)
        {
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
            reject_query_if!(
                query.method == IndexMethod::Cron
                    || existing.method == super::index_store::IndexMethodKind::Cron,
                "index '{}' already exists",
                query.name
            );
        }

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
        let project_index_fields = |e: &crate::storage::UnifiedEntity| -> Vec<(String, Value)> {
            query
                .columns
                .iter()
                .filter_map(|col| {
                    resolve_entity_index_col(e, col, &uuid_columns)
                        .map(|val| (col.clone(), val.into_owned()))
                })
                .collect()
        };

        let filter_unique_live = query.unique
            && matches!(
                method_kind,
                super::index_store::IndexMethodKind::Hash
                    | super::index_store::IndexMethodKind::BTree
            );
        let can_stream = !query.unique
            && !query.columns.is_empty()
            && query.columns.len() <= 2
            && query.columns.iter().all(|c| !c.contains('.'))
            && ((method_kind == super::index_store::IndexMethodKind::BTree)
                || (method_kind == super::index_store::IndexMethodKind::Hash
                    && query.columns.len() == 1));

        if can_stream {
            let col0 = query.columns[0].as_str();
            let col1 = query.columns.get(1).map(String::as_str);
            let mut total_count = 0usize;
            let mut growth_bytes = 0u64;
            manager.for_each_entity(|e| {
                total_count += 1;
                let v0 = resolve_entity_index_col(e, col0, &uuid_columns);
                let v1 = col1.and_then(|c| resolve_entity_index_col(e, c, &uuid_columns));
                let vals = [v0.as_deref(), v1.as_deref()];
                growth_bytes = growth_bytes.saturating_add(
                    crate::runtime::memory_admission::estimate_index_entry_growth_values(
                        vals.into_iter().flatten(),
                    ),
                );
                true
            });
            let _reservation = self.admit_non_evictable_growth(
                crate::storage::memory_pools::MemoryPool::IndexMemory,
                &format!("create index {}", query.name),
                growth_bytes,
            )?;
            let indexed_count = self
                .inner
                .index_store
                .create_index_streaming(
                    &query.name,
                    &query.table,
                    &query.columns,
                    method_kind,
                    total_count,
                    |visit| {
                        manager.for_each_entity(|e| {
                            let v0 = resolve_entity_index_col(e, col0, &uuid_columns);
                            let v1 =
                                col1.and_then(|c| resolve_entity_index_col(e, c, &uuid_columns));
                            visit(e.id, v0.as_deref(), v1.as_deref());
                            true
                        });
                    },
                )
                .map_err(RedDBError::Internal)?;
            refresh_analyzed_table_stats(&store, &query.table);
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
        manager.for_each_entity(|e| {
            if filter_unique_live && !snapshots.row_reserves_unique_key(e.xmin, e.xmax, &own_xids) {
                return true;
            }
            entity_fields.push((e.id, project_index_fields(e)));
            true
        });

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
                    .map_err(RedDBError::internal)?;
                duplicate
            } else {
                super::index_store::first_duplicate_unique_key(&query.columns, &entity_fields)
            };
            if let Some((earlier, later)) = duplicate {
                return Err(query_error!("cannot create unique index '{}' on '{}': rows {} and {} share the same ({}) key",
                    query.name,
                    query.table,
                    earlier.raw(),
                    later.raw(),
                    query.columns.join(", ")));
            }
        }

        let _reservation = self.admit_non_evictable_growth(
            crate::storage::memory_pools::MemoryPool::IndexMemory,
            &format!("create index {}", query.name),
            crate::runtime::memory_admission::estimate_index_growth_for_entities(
                &entity_fields,
                &query.columns,
            ),
        )?;

        // Build the index
        let indexed_count = self
            .inner
            .index_store
            .create_index(
                &query.name,
                &query.table,
                &query.columns,
                method_kind,
                query.unique,
                &entity_fields,
            )
            .map_err(RedDBError::Internal)?;
        let total_count = entity_fields.len();
        drop(entity_fields);

        refresh_analyzed_table_stats(&store, &query.table);
        self.finish_create_index(raw_query, query, method_kind, indexed_count, total_count)
    }

    fn finish_create_index(
        &self,
        raw_query: &str,
        query: &CreateIndexQuery,
        method_kind: super::index_store::IndexMethodKind,
        indexed_count: usize,
        total_count: usize,
    ) -> CommandResult {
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
        self.inner.index_store.register(descriptor.clone());
        if let Err(error) = self.persist_runtime_index_descriptor(descriptor) {
            if method_kind == super::index_store::IndexMethodKind::Cron {
                self.inner.index_store.drop_index(&query.name, &query.table);
            }
            return Err(error);
        }
        // Issue #120 — surface the index name + indexed columns in
        // the schema-vocabulary so AskPipeline (#121) can resolve
        // "the email index" back to its collection.
        self.schema_vocabulary_apply(crate::runtime::schema_vocabulary::DdlEvent::CreateIndex {
            collection: query.table.clone(),
            index: query.name.clone(),
            columns: query.columns.clone(),
        });

        let method_str = format!("{}", query.method);
        let unique_str = if query.unique { "unique " } else { "" };
        let cols = query.columns.join(", ");
        let coverage_detail =
            if matches!(method_kind, super::index_store::IndexMethodKind::H3 { .. })
                && total_count > 0
                && indexed_count == 0
            {
                format!(
                    "{} of {} entities indexed — no indexable geo value in '{}'; expected {}",
                    indexed_count,
                    total_count,
                    cols,
                    crate::geo::RECOGNIZED_GEO_SHAPES
                )
            } else if matches!(method_kind, super::index_store::IndexMethodKind::H3 { .. }) {
                format!("{} of {} entities indexed", indexed_count, total_count)
            } else {
                format!("{} entities indexed", indexed_count)
            };

        Ok(RuntimeQueryResult::ok_message(
            raw_query.to_string(),
            &format!(
                "{}index '{}' created on '{}' ({}) using {} ({})",
                unique_str, query.name, query.table, cols, method_str, coverage_detail
            ),
            "create",
        ))
    }

    /// Execute DROP INDEX
    ///
    /// Removes an index from a collection.
    pub fn execute_drop_index(&self, raw_query: &str, query: &DropIndexQuery) -> CommandResult {
        self.check_write(crate::runtime::write_gate::WriteKind::Ddl)?;
        let topology_lock = self
            .inner
            .index_store
            .collection_topology_lock(&query.table);
        let _topology_guard = topology_lock.write();
        let store = self.inner.db.snapshot().store();

        // Verify the table exists
        if store.get_collection(&query.table).is_none() {
            return ddl_missing_or_err(raw_query, "table", &query.table, query.if_exists, "drop");
        }

        // Remove from IndexStore
        self.inner.index_store.drop_index(&query.name, &query.table);
        self.persist_runtime_index_drop(&query.table, &query.name)?;
        self.invalidate_plan_cache();
        // Issue #120 — keep the schema-vocabulary index entry in sync.
        self.schema_vocabulary_apply(crate::runtime::schema_vocabulary::DdlEvent::DropIndex {
            collection: query.table.clone(),
            index: query.name.clone(),
        });

        Ok(RuntimeQueryResult::ok_message(
            raw_query.to_string(),
            &format!("index '{}' dropped from '{}'", query.name, query.table),
            "drop",
        ))
    }

    fn execute_drop_typed_collection(
        &self,
        raw_query: &str,
        name: &str,
        if_exists: bool,
        expected_model: CollectionModel,
        label: &str,
    ) -> CommandResult {
        self.check_ddl_writable_collection(name)?;
        // Canonical lock order across DDL and DML: topology_lock -> vault_publication_lock.
        let topology_lock = self.inner.index_store.collection_topology_lock(name);
        let _topology_guard = topology_lock.write();
        let store = self.inner.db.snapshot().store();
        let _publication = store.vault_publication_lock.lock();
        self.vcs_reject_destructive_ddl(name)?;
        self.refuse_referenced_table_ddl(name)?;
        if store.get_collection(name).is_none() {
            return ddl_missing_or_err(raw_query, label, name, if_exists, "drop");
        }

        let actual = self
            .inner
            .db
            .snapshot()
            .collection_contract(name)
            .map(|contract| contract.declared_model)
            .map(Ok)
            .unwrap_or_else(|| {
                polymorphic_resolver::resolve(
                    name,
                    &self.inner.db.snapshot().catalog_model_snapshot(),
                )
            })?;
        polymorphic_resolver::ensure_model_match(expected_model, actual)?;
        if expected_model == CollectionModel::Metrics {
            self.clear_sealed_timeseries(name)?;
        }
        self.drop_collection_storage_locked(raw_query, name, label)
    }

    pub fn execute_truncate(&self, raw_query: &str, query: &TruncateQuery) -> CommandResult {
        self.check_ddl_writable_collection(&query.name)?;

        let label = query
            .model
            .map(polymorphic_resolver::model_name)
            .unwrap_or("collection");
        let store = self.inner.db.snapshot().store();
        if store.get_collection(&query.name).is_none() {
            return ddl_missing_or_err(raw_query, label, &query.name, query.if_exists, "truncate");
        }

        let actual = polymorphic_resolver::resolve(
            &query.name,
            &self.inner.db.snapshot().catalog_model_snapshot(),
        )?;
        if let Some(expected) = query.model {
            polymorphic_resolver::ensure_model_match(expected, actual)?;
        }

        if actual == CollectionModel::Queue {
            return self.execute_queue_command(
                raw_query,
                &QueueCommand::Purge {
                    queue: query.name.clone(),
                },
            );
        }

        // Count before wiping so we can emit the aggregated truncate event.
        let affected = self.truncate_collection_entities(&query.name)?;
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

    fn truncate_collection_entities(&self, name: &str) -> RedDBResult<u64> {
        let store = self.inner.db.snapshot().store();
        let _publication = store.vault_publication_lock.lock();
        self.vcs_reject_destructive_ddl(name)?;
        self.refuse_referenced_table_ddl(name)?;
        let _indexed_mutation = self.index_store_ref().begin_indexed_mutation(name);
        let store = self.inner.db.snapshot().store();
        let Some(manager) = store.get_collection(name) else {
            return Ok(0);
        };
        let entities = manager.query_all(|_| true);
        if entities.is_empty() {
            return Ok(0);
        }

        for entity in &entities {
            let fields = entity_index_fields(&entity.data);
            self.inner
                .index_store
                .index_entity_delete(name, entity.id, &fields)
                .map_err(RedDBError::Internal)?;
        }

        let ids = entities.iter().map(|entity| entity.id).collect::<Vec<_>>();
        let deleted_ids = store
            .delete_batch(name, &ids)
            .map_err(RedDBError::internal)?;
        for id in &deleted_ids {
            store.context_index().remove_entity(*id);
        }
        Ok(deleted_ids.len() as u64)
    }

    /// Caller holds `topology_lock.write()` and `vault_publication_lock` in canonical order.
    fn drop_collection_storage_locked(
        &self,
        raw_query: &str,
        name: &str,
        label: &str,
    ) -> CommandResult {
        let store = self.inner.db.snapshot().store();
        let final_count = store
            .get_collection(name)
            .map(|manager| manager.query_all(|_| true).len() as u64)
            .unwrap_or(0);
        crate::runtime::mutation::emit_collection_dropped_event_for_collection(
            self,
            name,
            final_count,
        )?;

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

        self.clear_dropped_rls_definitions(name)?;
        store
            .drop_collection(name)
            .map_err(|err| RedDBError::Internal(err.to_string()))?;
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
        if let Some(auth_store) = self.inner.auth_store.read().clone() {
            auth_store.invalidate_visible_collections_cache();
        }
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

pub(super) fn base_collection_contract(
    name: String,
    declared_model: crate::catalog::CollectionModel,
    schema_mode: crate::catalog::SchemaMode,
    origin: crate::physical::ContractOrigin,
) -> crate::physical::CollectionContract {
    base_collection_contract_at(name, declared_model, schema_mode, origin, current_unix_ms())
}

pub(super) fn base_collection_contract_at(
    name: String,
    declared_model: crate::catalog::CollectionModel,
    schema_mode: crate::catalog::SchemaMode,
    origin: crate::physical::ContractOrigin,
    now: u128,
) -> crate::physical::CollectionContract {
    crate::physical::CollectionContract {
        graph_contract: None,
        name,
        description: None,
        description_generated: false,
        declared_model,
        schema_mode,
        origin,
        version: 1,
        created_at_unix_ms: now,
        updated_at_unix_ms: now,
        default_ttl_ms: None,
        vector_dimension: None,
        vector_metric: None,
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
    }
}

fn default_collection_contract_for_existing_table(
    name: &str,
) -> crate::physical::CollectionContract {
    let mut c = base_collection_contract(
        name.to_string(),
        CollectionModel::Table,
        crate::catalog::SchemaMode::SemiStructured,
        crate::physical::ContractOrigin::Explicit,
    );
    c.version = 0;
    c.table_def = Some(reddb_types::TableDef::new(name.to_string()));
    c
}

fn keyed_collection_contract(
    name: &str,
    model: CollectionModel,
    analytics_config: Vec<crate::catalog::AnalyticsViewDescriptor>,
) -> crate::physical::CollectionContract {
    let mut c = base_collection_contract(
        name.to_string(),
        model,
        crate::catalog::SchemaMode::Dynamic,
        crate::physical::ContractOrigin::Explicit,
    );
    c.analytics_config = analytics_config;
    c
}

fn metrics_collection_contract(query: &CreateTableQuery) -> crate::physical::CollectionContract {
    let mut c = base_collection_contract(
        query.name.clone(),
        CollectionModel::Metrics,
        crate::catalog::SchemaMode::SemiStructured,
        crate::physical::ContractOrigin::Explicit,
    );
    c.default_ttl_ms = query.default_ttl_ms;
    c.metrics_raw_retention_ms = query.default_ttl_ms;
    c.metrics_rollup_policies = query.metrics_rollup_policies.clone();
    c.metrics_tenant_identity = Some(
        query
            .tenant_by
            .clone()
            .unwrap_or_else(|| "current_tenant".to_string()),
    );
    c.metrics_namespace = Some("default".to_string());
    c.append_only = true;
    c
}

fn vector_collection_contract(query: &CreateVectorQuery) -> crate::physical::CollectionContract {
    let mut c = base_collection_contract(
        query.name.clone(),
        CollectionModel::Vector,
        crate::catalog::SchemaMode::Dynamic,
        crate::physical::ContractOrigin::Explicit,
    );
    c.vector_dimension = Some(query.dimension);
    c.vector_metric = Some(query.metric);
    c
}

fn find_declared_col_mut<'a>(
    contract: &'a mut crate::physical::CollectionContract,
    name: &str,
) -> Option<&'a mut crate::physical::DeclaredColumnContract> {
    contract
        .declared_columns
        .iter_mut()
        .find(|c| c.name == name)
}

fn find_table_col_mut<'a>(
    contract: &'a mut crate::physical::CollectionContract,
    name: &str,
) -> Option<&'a mut reddb_types::ColumnDef> {
    contract
        .table_def
        .as_mut()
        .and_then(|td| td.columns.iter_mut().find(|c| c.name == name))
}

fn upsert_subscription(
    contract: &mut crate::physical::CollectionContract,
    mut sub: crate::catalog::SubscriptionDescriptor,
    matches: impl Fn(&crate::catalog::SubscriptionDescriptor) -> bool,
) {
    sub.source = contract.name.clone();
    sub.enabled = true;
    if let Some(existing) = contract.subscriptions.iter_mut().find(|s| matches(s)) {
        *existing = sub;
    } else {
        contract.subscriptions.push(sub);
    }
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
                    if let Some(declared) = find_declared_col_mut(contract, name) {
                        declared.description = Some(description.clone());
                        declared.description_generated = false;
                    }
                } else {
                    contract.description = Some(description.clone());
                    contract.description_generated = false;
                }
            }
            AlterOperation::SetColumnNotNull { column, not_null } => {
                if let Some(declared) = find_declared_col_mut(contract, column) {
                    declared.not_null = *not_null;
                }
                if let Some(table_def) = contract.table_def.as_mut() {
                    if let Some(col_def) = table_def.columns.iter_mut().find(|c| c.name == *column)
                    {
                        col_def.nullable = !*not_null;
                    }
                    let is_col_not_null = |c: &reddb_types::Constraint| {
                        c.constraint_type == reddb_types::ConstraintType::NotNull
                            && c.columns.len() == 1
                            && c.columns[0] == *column
                    };
                    if *not_null {
                        if !table_def.constraints.iter().any(is_col_not_null) {
                            table_def.constraints.push(
                                reddb_types::Constraint::new(
                                    format!("not_null_{column}"),
                                    reddb_types::ConstraintType::NotNull,
                                )
                                .on_columns(vec![column.clone()]),
                            );
                        }
                    } else {
                        table_def.constraints.retain(|c| !is_col_not_null(c));
                    }
                }
            }
            AlterOperation::SetColumnDefault {
                column,
                default,
                default_current_timestamp,
            } => {
                if let Some(declared) = find_declared_col_mut(contract, column) {
                    declared.default = Some(default.clone());
                }
                if let Some(col_def) = find_table_col_mut(contract, column) {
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
            AlterOperation::DropColumnDefault { column } => {
                if let Some(declared) = find_declared_col_mut(contract, column) {
                    declared.default = None;
                }
                if let Some(col_def) = find_table_col_mut(contract, column) {
                    col_def.default = None;
                    col_def.metadata.remove("default_expression");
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
                            let mut add_constraint = |prefix: &str, kind| {
                                table_def.constraints.push(
                                    reddb_types::Constraint::new(
                                        format!("{prefix}_{}", column.name),
                                        kind,
                                    )
                                    .on_columns(vec![column.name.clone()]),
                                );
                            };
                            if column.primary_key {
                                table_def.primary_key.push(column.name.clone());
                                add_constraint("pk", reddb_types::ConstraintType::PrimaryKey);
                            }
                            if column.unique {
                                add_constraint("uniq", reddb_types::ConstraintType::Unique);
                            }
                            if column.not_null {
                                add_constraint("not_null", reddb_types::ConstraintType::NotNull);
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
                    table_def
                        .constraints
                        .retain(|constraint| !constraint.columns.iter().any(|col| col == name));
                    table_def
                        .indexes
                        .retain(|index| !index.columns.iter().any(|col| col == name));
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
                if let Some(column) = find_declared_col_mut(contract, from) {
                    column.name = to.clone();
                }
                if let Some(table_def) = contract.table_def.as_mut() {
                    let rename_vec = |cols: &mut [String]| {
                        for col in cols {
                            if *col == *from {
                                *col = to.clone();
                            }
                        }
                    };
                    if let Some(column) = table_def.columns.iter_mut().find(|c| c.name == *from) {
                        column.name = to.clone();
                    }
                    rename_vec(&mut table_def.primary_key);
                    for constraint in &mut table_def.constraints {
                        rename_vec(&mut constraint.columns);
                        if let Some(ref_columns) = constraint.ref_columns.as_mut() {
                            rename_vec(ref_columns);
                        }
                    }
                    for index in &mut table_def.indexes {
                        rename_vec(&mut index.columns);
                    }
                }
            }
            AlterOperation::AttachPartition { .. }
            | AlterOperation::DetachPartition { .. }
            | AlterOperation::EnableRowLevelSecurity
            | AlterOperation::DisableRowLevelSecurity
            | AlterOperation::EnableTenancy { .. }
            | AlterOperation::DisableTenancy
            | AlterOperation::SetVersioned(_)
            | AlterOperation::AddSigner { .. }
            | AlterOperation::RevokeSigner { .. } => {}
            AlterOperation::SetAppendOnly(on) => contract.append_only = *on,
            AlterOperation::EnableEvents(subscription) => {
                let target = subscription.target_queue.clone();
                upsert_subscription(contract, subscription.clone(), |s| s.target_queue == target);
            }
            AlterOperation::DisableEvents => {
                for subscription in &mut contract.subscriptions {
                    subscription.enabled = false;
                }
            }
            AlterOperation::AddSubscription { name, descriptor } => {
                let mut sub = descriptor.clone();
                sub.name = name.clone();
                upsert_subscription(contract, sub, |s| s.name == *name);
            }
            AlterOperation::DropSubscription { name } => {
                contract.subscriptions.retain(|s| s.name != *name);
            }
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
            AlterOperation::AddAnalytics(views) => {
                for view in views {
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
        crate::catalog::CollectionModel::TimeSeries | crate::catalog::CollectionModel::Metrics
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
        reject_query_if!(subscription.all_tenants && crate::runtime::impl_core::current_tenant().is_some(), "cross-tenant subscription requires cluster-admin capability (events:cluster_subscribe)");
        validate_subscription_auth(runtime, source, subscription)?;
        reject_query_if!(
            subscription.target_queue == source
                || subscription_would_create_cycle(
                    &runtime.inner.db.snapshot(),
                    source,
                    &subscription.target_queue,
                ),
            "subscription would create cycle"
        );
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
    let principal = crate::auth::UserId::from_parts(tenant.as_deref(), &username);

    if auth_store.iam_authorization_enabled() {
        let ctx = super::authz::policy_columns::runtime_iam_context(role, tenant.as_deref());
        for (kind, name, action) in [
            ("table", source, "select"),
            ("queue", subscription.target_queue.as_str(), "write"),
        ] {
            let mut resource = crate::auth::policies::ResourceRef::new(kind, name);
            if let Some(t) = tenant.as_deref() {
                resource = resource.with_tenant(t.to_string());
            }
            reject_query_if!(!auth_store.check_policy_authz_with_role(&principal, action, &resource, &ctx, role), "permission denied: principal=`{}` action=`{}` resource=`{}:{}` denied by IAM policy",
                    principal, action, resource.kind, resource.name);
        }
        return Ok(());
    }

    let ctx = crate::auth::privileges::AuthzContext {
        principal: &username,
        effective_role: role,
        tenant: tenant.as_deref(),
    };
    for (action, target) in [
        (crate::auth::privileges::Action::Select, source),
        (
            crate::auth::privileges::Action::Insert,
            subscription.target_queue.as_str(),
        ),
    ] {
        auth_store
            .check_grant(
                &ctx,
                action,
                &crate::auth::privileges::Resource::table_from_name(target),
            )
            .map_err(|err| RedDBError::Query(format!("permission denied: {err}")))?;
    }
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
    let principal = crate::auth::UserId::from_parts(tenant.as_deref(), &username);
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

fn ensure_event_target_queue(runtime: &RedDBRuntime, queue: &str) -> RedDBResult<()> {
    let store = runtime.inner.db.snapshot().store();
    if store.get_collection(queue).is_some() {
        return Ok(());
    }
    store
        .create_collection(queue)
        .map_err(|err| RedDBError::Internal(err.to_string()))?;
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
    let mut c = base_collection_contract(
        queue.to_string(),
        CollectionModel::Queue,
        crate::catalog::SchemaMode::Dynamic,
        crate::physical::ContractOrigin::Implicit,
    );
    c.append_only = true;
    c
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
    use crate::auth::{AuthConfig, Role, UserId};
    use crate::json::Value as JsonValue;
    use crate::runtime::impl_core::{clear_current_auth_identity, set_current_auth_identity};
    use crate::{RedDBOptions, RedDBRuntime};
    use reddb_types::Value;
    use std::sync::Arc;

    fn mem_rt() -> RedDBRuntime {
        RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap()
    }

    fn exec_all(rt: &RedDBRuntime, sqls: &[&str]) {
        for sql in sqls {
            rt.execute_query(sql).expect(sql);
        }
    }

    fn make_policy(id: &str, action: &str, resource: ResourcePattern) -> Policy {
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
                resources: vec![resource],
                condition: None,
            }],
        }
    }

    fn wire_auth_store(rt: &RedDBRuntime) -> Arc<AuthStore> {
        let store = Arc::new(AuthStore::new(AuthConfig::default()));
        *rt.inner.auth_store.write() = Some(store.clone());
        store
    }

    fn attach_and_run<T>(
        rt: &RedDBRuntime,
        store: &AuthStore,
        user: &str,
        policy: Policy,
        f: impl FnOnce() -> T,
    ) -> T {
        let pid = policy.id.clone();
        store.put_policy_internal(policy).unwrap();
        store
            .attach_policy(PrincipalRef::User(UserId::from_parts(None, user)), &pid)
            .unwrap();
        set_current_auth_identity(user.to_string(), Role::Write);
        let out = f();
        clear_current_auth_identity();
        let _ = rt;
        out
    }

    fn queue_payloads(rt: &RedDBRuntime, queue: &str) -> Vec<JsonValue> {
        rt.execute_query(&format!("QUEUE PEEK {queue} 100"))
            .expect("peek queue")
            .result
            .records
            .iter()
            .map(|r| match r.get("payload").expect("payload column") {
                Value::Json(bytes) => crate::json::from_slice(bytes).expect("json payload"),
                other => panic!("expected JSON queue payload, got {other:?}"),
            })
            .collect()
    }

    fn assert_collection_event(
        ev: &crate::json::Map<String, JsonValue>,
        op: &str,
        collection: &str,
        count_field: &str,
        expected_count: u64,
    ) {
        assert_eq!(ev.get("op").and_then(JsonValue::as_str), Some(op));
        assert_eq!(
            ev.get("collection").and_then(JsonValue::as_str),
            Some(collection)
        );
        assert_eq!(
            ev.get(count_field).and_then(JsonValue::as_u64),
            Some(expected_count)
        );
        assert!(ev.get("ts").and_then(JsonValue::as_u64).is_some());
        assert!(ev.get("lsn").and_then(JsonValue::as_u64).is_some());
        assert!(ev
            .get("event_id")
            .and_then(JsonValue::as_str)
            .is_some_and(|s| !s.is_empty()));
    }

    #[test]
    fn a_unique_index_is_refused_over_duplicates_that_are_only_on_disk() {
        let dir = tempfile::tempdir().expect("fixture");
        let rt = RedDBRuntime::with_options(
            RedDBOptions::persistent(dir.path().join("unique.rdb"))
                .with_memory_budget(32 * 1024 * 1024)
                .with_bounded_disk_residency(true),
        )
        .expect("runtime");
        exec_all(
            &rt,
            &[
                "CREATE TABLE duplicated (id TEXT, holder TEXT)",
                "CREATE TABLE clean (id TEXT, holder TEXT)",
                "INSERT INTO duplicated (id, holder) VALUES ('a', 'one'), ('a', 'two'), ('b', 'three')",
                "INSERT INTO clean (id, holder) VALUES ('a', 'one'), ('b', 'two')",
            ],
        );
        let store = rt.db().store();
        store.persist().expect("checkpoint");
        for table in ["duplicated", "clean"] {
            let mgr = store.get_collection(table).expect("collection");
            assert!(mgr.has_backing(), "{table} must be read from disk");
            assert!(
                mgr.query_all(|_| true).is_empty(),
                "{table} must have no row in memory"
            );
        }
        let err = rt
            .execute_query("CREATE UNIQUE INDEX idx_duplicated_id ON duplicated (id)")
            .expect_err("the duplicates are on disk");
        assert!(err.to_string().contains("share the same (id) key"), "{err}");

        rt.execute_query("CREATE UNIQUE INDEX idx_clean_id ON clean (id)")
            .expect("no duplicates");
        let err = rt
            .execute_query("INSERT INTO clean (id, holder) VALUES ('a', 'again')")
            .expect_err("a duplicate of a row on disk");
        assert!(err.to_string().contains("idx_clean_id"), "{err}");
    }

    fn run_ddl_with_policy<T>(
        table: &str,
        user: &str,
        policy: Policy,
        policy_only: bool,
        f: impl FnOnce(&RedDBRuntime) -> T,
    ) -> T {
        let rt = mem_rt();
        rt.execute_query(&format!("CREATE TABLE {table} (id INT)"))
            .unwrap();
        let store = wire_auth_store(&rt);
        if policy_only {
            store.set_enforcement_mode(
                crate::auth::enforcement_mode::PolicyEnforcementMode::PolicyOnly,
            );
        }
        attach_and_run(&rt, &store, user, policy, || f(&rt))
    }

    #[test]
    fn drop_denied_without_iam_policy() {
        let err = run_ddl_with_policy(
            "foo",
            "alice",
            make_policy("select-only", "select", ResourcePattern::Wildcard),
            false,
            |rt| rt.execute_query("DROP TABLE foo").unwrap_err(),
        );
        assert!(
            format!("{err}").contains("denied by IAM policy"),
            "got: {err}"
        );
    }

    #[test]
    fn drop_allowed_with_explicit_iam_policy() {
        run_ddl_with_policy(
            "bar",
            "bob",
            make_policy(
                "allow-drop-bar",
                "drop",
                ResourcePattern::Exact {
                    kind: "collection".into(),
                    name: "bar".into(),
                },
            ),
            false,
            |rt| rt.execute_query("DROP TABLE bar").unwrap(),
        );
    }

    #[test]
    fn drop_allowed_with_wildcard_iam_policy() {
        run_ddl_with_policy(
            "baz",
            "carl",
            make_policy("allow-drop-all", "drop", ResourcePattern::Wildcard),
            false,
            |rt| rt.execute_query("DROP TABLE baz").unwrap(),
        );
    }

    #[test]
    fn truncate_denied_without_iam_policy() {
        let err = run_ddl_with_policy(
            "qux",
            "dana",
            make_policy("select-only-2", "select", ResourcePattern::Wildcard),
            true,
            |rt| rt.execute_query("TRUNCATE TABLE qux").unwrap_err(),
        );
        assert!(
            format!("{err}").contains("denied by IAM policy"),
            "got: {err}"
        );
    }

    #[test]
    fn truncate_table_clears_rows_and_preserves_schema_and_indexes() {
        let rt = mem_rt();
        exec_all(
            &rt,
            &[
                "CREATE TABLE users (id INT, name TEXT)",
                "INSERT INTO users (id, name) VALUES (1, 'ana'), (2, 'bob')",
                "CREATE INDEX idx_users_id ON users (id) USING HASH",
            ],
        );
        let truncated = rt.execute_query("TRUNCATE TABLE users").unwrap();
        assert_eq!(
            (truncated.statement_type, truncated.affected_rows),
            ("truncate", 0)
        );
        assert!(rt
            .execute_query("SELECT id FROM users")
            .unwrap()
            .result
            .records
            .is_empty());

        rt.execute_query("INSERT INTO users (id, name) VALUES (3, 'cy')")
            .unwrap();
        assert_eq!(
            rt.execute_query("SELECT name FROM users WHERE id = 3")
                .unwrap()
                .result
                .records[0]
                .get("name"),
            Some(&Value::text("cy"))
        );
        assert!(rt.db().collection_contract("users").is_some());
        assert!(rt
            .inner
            .index_store
            .list_indices("users")
            .iter()
            .any(|i| i.name == "idx_users_id"));
    }

    #[test]
    fn truncate_collection_is_polymorphic_and_typed_mismatch_fails() {
        let rt = mem_rt();
        exec_all(&rt, &["CREATE QUEUE tasks", "QUEUE PUSH tasks {'job':'a'}"]);
        let err = rt.execute_query("TRUNCATE TABLE tasks").unwrap_err();
        assert!(format!("{err}").contains("model mismatch: expected table, got queue"));
        rt.execute_query("TRUNCATE COLLECTION tasks").unwrap();
        assert_eq!(
            rt.execute_query("QUEUE LEN tasks").unwrap().result.records[0].get("len"),
            Some(&Value::UnsignedInteger(0))
        );
    }

    #[test]
    fn truncate_system_schema_is_read_only() {
        let rt = mem_rt();
        let err = rt
            .execute_query("TRUNCATE COLLECTION red.collections")
            .unwrap_err();
        assert!(format!("{err}").contains("system schema is read-only"));
    }

    #[test]
    fn truncate_event_enabled_table_emits_single_truncate_event() {
        let rt = mem_rt();
        exec_all(
            &rt,
            &[
                "CREATE TABLE users (id INT, name TEXT) WITH EVENTS TO users_events",
                "INSERT INTO users (id, name) VALUES (1, 'alice'), (2, 'bob'), (3, 'carol')",
                "QUEUE POP users_events COUNT 10",
                "TRUNCATE TABLE users",
            ],
        );
        let events = queue_payloads(&rt, "users_events");
        assert_eq!(events.len(), 1);
        assert_collection_event(
            events[0].as_object().unwrap(),
            "truncate",
            "users",
            "entities_count",
            3,
        );
    }

    #[test]
    fn truncate_no_events_collection_emits_nothing() {
        let rt = mem_rt();
        exec_all(
            &rt,
            &[
                "CREATE TABLE plain (id INT, val TEXT)",
                "INSERT INTO plain (id, val) VALUES (1, 'a'), (2, 'b')",
                "TRUNCATE TABLE plain",
            ],
        );
        assert!(rt
            .execute_query("SELECT id FROM plain")
            .unwrap()
            .result
            .records
            .is_empty());
    }

    #[test]
    fn drop_event_enabled_table_emits_single_collection_dropped_event() {
        let rt = mem_rt();
        exec_all(
            &rt,
            &[
                "CREATE TABLE users (id INT, name TEXT) WITH EVENTS TO users_events",
                "INSERT INTO users (id, name) VALUES (1, 'alice'), (2, 'bob')",
                "QUEUE POP users_events COUNT 10",
                "DROP TABLE users",
            ],
        );
        let events = queue_payloads(&rt, "users_events");
        assert_eq!(events.len(), 1);
        assert_collection_event(
            events[0].as_object().unwrap(),
            "collection_dropped",
            "users",
            "final_entities_count",
            2,
        );
        assert!(
            format!("{}", rt.execute_query("SELECT id FROM users").unwrap_err()).contains("users")
        );
    }

    #[test]
    fn drop_no_events_collection_emits_nothing() {
        let rt = mem_rt();
        exec_all(
            &rt,
            &[
                "CREATE TABLE plain (id INT, val TEXT)",
                "INSERT INTO plain (id, val) VALUES (1, 'a')",
                "DROP TABLE plain",
            ],
        );
        assert!(
            format!("{}", rt.execute_query("SELECT id FROM plain").unwrap_err()).contains("plain")
        );
    }

    fn run_and_peek_events(sqls: &[&str], queue: &str) -> Vec<JsonValue> {
        let rt = mem_rt();
        exec_all(&rt, sqls);
        queue_payloads(&rt, queue)
    }

    #[test]
    fn ops_filter_insert_only_ignores_update_and_delete() {
        let events = run_and_peek_events(
            &[
                "CREATE TABLE items (id INT, val TEXT) WITH EVENTS (INSERT) TO items_events",
                "INSERT INTO items (id, val) VALUES (1, 'a')",
                "UPDATE items SET val = 'b' WHERE id = 1",
                "DELETE FROM items WHERE id = 1",
            ],
            "items_events",
        );
        assert_eq!(events.len(), 1);
        assert_eq!(
            events[0]
                .as_object()
                .unwrap()
                .get("op")
                .and_then(JsonValue::as_str),
            Some("insert")
        );
    }

    #[test]
    fn where_filter_skips_rows_that_do_not_match() {
        let events = run_and_peek_events(
            &[
                "CREATE TABLE users (id INT, status TEXT) WITH EVENTS WHERE status = 'active' TO users_events",
                "INSERT INTO users (id, status) VALUES (1, 'active')",
                "INSERT INTO users (id, status) VALUES (2, 'inactive')",
            ],
            "users_events",
        );
        assert_eq!(events.len(), 1);
        let ev = events[0].as_object().unwrap();
        assert_eq!(ev.get("op").and_then(JsonValue::as_str), Some("insert"));
        assert_eq!(
            ev.get("after")
                .unwrap()
                .as_object()
                .unwrap()
                .get("status")
                .and_then(JsonValue::as_str),
            Some("active")
        );
    }

    #[test]
    fn ops_filter_and_where_filter_combined() {
        let events = run_and_peek_events(
            &[
                "CREATE TABLE items (id INT, status TEXT) WITH EVENTS (INSERT, UPDATE) WHERE status = 'active' TO items_events",
                "INSERT INTO items (id, status) VALUES (1, 'active')",
                "INSERT INTO items (id, status) VALUES (2, 'inactive')",
                "UPDATE items SET status = 'inactive' WHERE id = 1",
                "DELETE FROM items WHERE id = 2",
            ],
            "items_events",
        );
        assert_eq!(events.len(), 1, "expected 1 event: {events:?}");
        assert_eq!(
            events[0]
                .as_object()
                .unwrap()
                .get("op")
                .and_then(JsonValue::as_str),
            Some("insert")
        );
    }

    #[test]
    fn where_filter_on_delete_checks_before_state() {
        let events = run_and_peek_events(
            &[
                "CREATE TABLE users (id INT, status TEXT) WITH EVENTS (DELETE) WHERE status = 'active' TO users_events",
                "INSERT INTO users (id, status) VALUES (1, 'active'), (2, 'inactive')",
                "DELETE FROM users WHERE id = 1",
                "DELETE FROM users WHERE id = 2",
            ],
            "users_events",
        );
        assert_eq!(events.len(), 1);
        assert_eq!(
            events[0]
                .as_object()
                .unwrap()
                .get("op")
                .and_then(JsonValue::as_str),
            Some("delete")
        );
    }

    #[test]
    fn alter_add_column_on_event_enabled_table_succeeds() {
        let rt = mem_rt();
        exec_all(
            &rt,
            &[
                "CREATE TABLE users (id INT, name TEXT) WITH EVENTS TO users_events",
                "ALTER TABLE users ADD COLUMN phone TEXT",
            ],
        );
        let contract = rt.db().collection_contract("users").unwrap();
        assert!(contract.declared_columns.iter().any(|c| c.name == "phone"));
        assert!(contract.subscriptions.iter().any(|s| s.enabled));
    }

    #[test]
    fn rows_inserted_together_after_add_column_keep_its_values() {
        let dir = tempfile::tempdir().expect("directory");
        let path = dir.path().join("alter.rdb");
        let text_field =
            |rec: &crate::storage::query::unified::UnifiedRecord, name: &str| match rec.get(name) {
                Some(Value::Text(t)) => Some(t.to_string()),
                Some(Value::Null) | None => None,
                other => panic!("{name}: {other:?}"),
            };
        let values = |rt: &RedDBRuntime| {
            rt.execute_query("SELECT id, e FROM t ORDER BY id")
                .expect("select")
                .result
                .records
                .iter()
                .map(|r| (text_field(r, "id").expect("id"), text_field(r, "e")))
                .collect::<Vec<_>>()
        };
        let groups = |rt: &RedDBRuntime, sql: &str| {
            let mut gs: Vec<_> = rt
                .execute_query(sql)
                .expect(sql)
                .result
                .records
                .iter()
                .map(|r| {
                    let n = match r.get("n").or_else(|| r.get("COUNT(*)")) {
                        Some(Value::Integer(n)) | Some(Value::BigInt(n)) => *n as u64,
                        Some(Value::UnsignedInteger(n)) => *n,
                        other => panic!("n: {other:?}"),
                    };
                    (text_field(r, "e"), n)
                })
                .collect();
            gs.sort();
            gs
        };
        let expected = vec![
            ("1".into(), None),
            ("2".into(), Some("v2".into())),
            ("3".into(), None),
            ("4".into(), Some("v4".into())),
        ];
        let expected_groups = vec![(None, 2), (Some("v2".into()), 1), (Some("v4".into()), 1)];
        {
            let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).unwrap();
            exec_all(
                &rt,
                &[
                    "CREATE TABLE t (id TEXT PRIMARY KEY, g TEXT)",
                    "INSERT INTO t (id, g) VALUES ('0', 'x'), ('1', 'x')",
                    "DELETE FROM t WHERE id = '0'",
                    "ALTER TABLE t ADD COLUMN e TEXT",
                    "INSERT INTO t (id, g, e) VALUES ('2', 'x', 'v2'), ('3', 'x', NULL), ('4', 'x', 'v4')",
                ],
            );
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

    #[test]
    fn alter_drop_column_and_rls_on_event_enabled_table_succeeds() {
        let rt = mem_rt();
        exec_all(
            &rt,
            &[
                "CREATE TABLE items (id INT, secret TEXT, status TEXT) WITH EVENTS TO items_events",
                "ALTER TABLE items DROP COLUMN secret",
            ],
        );
        let contract = rt.db().collection_contract("items").unwrap();
        assert!(!contract.declared_columns.iter().any(|c| c.name == "secret"));
        rt.execute_query("ALTER TABLE items ENABLE ROW LEVEL SECURITY")
            .unwrap();
        assert!(contract.subscriptions.iter().any(|s| s.enabled));
    }

    #[test]
    fn create_vector_marks_collection_as_turbo_baseline() {
        let rt = mem_rt();
        rt.execute_query("CREATE VECTOR embeddings DIM 4").unwrap();
        assert!(crate::runtime::vector_turbo_kind::is_turbo(
            &rt.db().store(),
            "embeddings"
        ));
        assert!(rt.db().turbo_state("embeddings").is_some());
    }

    #[test]
    fn create_table_does_not_mark_turbo() {
        let rt = mem_rt();
        rt.execute_query("CREATE TABLE plain (id INT)").unwrap();
        assert!(!crate::runtime::vector_turbo_kind::is_turbo(
            &rt.db().store(),
            "plain"
        ));
        assert!(rt.db().turbo_state("plain").is_none());
    }

    #[test]
    fn create_collection_kind_vector_turbo_still_marked() {
        let rt = mem_rt();
        rt.execute_query("CREATE COLLECTION turbo_v KIND vector.turbo DIM 4")
            .unwrap();
        assert!(crate::runtime::vector_turbo_kind::is_turbo(
            &rt.db().store(),
            "turbo_v"
        ));
        assert!(rt.db().turbo_state("turbo_v").is_some());
    }

    #[test]
    fn create_table_persists_and_introspects_ai_policy() {
        use crate::catalog::{ModerateDegradedMode, ModerateRejectAction};
        let rt = mem_rt();
        rt.execute_query(
            "CREATE TABLE posts (id INT, title TEXT, body TEXT, photo TEXT) WITH ( \
               EMBED (fields = ('title', 'body'), provider = 'openai', model = 'text-embedding-3-small'), \
               MODERATE (fields = ('body'), provider = 'openai', model = 'omni-moderation-latest', sync = true, degraded = closed, on_reject = flag), \
               VISION (image_field = 'photo', outputs = ('caption'), provider = 'openai', model = 'gpt-4o') \
             )",
        )
        .expect("create table with ai policy");
        let contract = rt
            .db()
            .collection_contracts()
            .into_iter()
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
        assert_eq!(
            (vision.image_field.as_str(), vision.model.as_str()),
            ("photo", "gpt-4o")
        );
    }

    #[test]
    fn create_table_rejects_ai_policy_incapable_provider() {
        let rt = mem_rt();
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
        assert!(rt.db().store().get_collection("bad").is_none());
    }

    #[test]
    fn descriptions_cover_collection_models_and_survive_reopen() {
        let dir = tempfile::tempdir().expect("temporary database");
        let options = RedDBOptions::persistent(dir.path().join("descriptions.rdb"));
        {
            let rt = RedDBRuntime::with_options(options.clone()).expect("runtime");
            assert!(!rt.config_bool("ai.collection_descriptions.auto_enrich", false));
            exec_all(
                &rt,
                &[
                    "CREATE TABLE contacts (email EMAIL DESCRIPTION 'Contact address', balance MONEY) WITH (DESCRIPTION = 'Contact records')",
                    "CREATE COLLECTION articles KIND document DESCRIPTION 'Published articles'",
                    "ALTER COLLECTION articles SET DESCRIPTION 'Editorial articles'",
                    "ALTER COLLECTION contacts ALTER COLUMN balance SET DESCRIPTION 'Account balance'",
                ],
            );
            let c = rt
                .db()
                .collection_contract("contacts")
                .expect("table contract");
            assert_eq!(c.description.as_deref(), Some("Contact records"));
            assert_eq!(
                c.declared_columns[0].description.as_deref(),
                Some("Contact address")
            );
            assert_eq!(
                c.declared_columns[1].description.as_deref(),
                Some("Account balance")
            );
            assert!(!c.declared_columns[1].description_generated);
            let show = rt
                .execute_query("SHOW CREATE TABLE contacts")
                .expect("show create");
            let Some(Value::Text(ddl)) = show.result.records[0].get("ddl") else {
                panic!("DDL text");
            };
            assert!(ddl.contains("DESCRIPTION 'Account balance'"), "{ddl}");
            assert!(
                ddl.contains("WITH (DESCRIPTION = 'Contact records')"),
                "{ddl}"
            );
            assert_eq!(
                rt.execute_query("SELECT description FROM red.collections WHERE name = 'contacts'")
                    .unwrap()
                    .result
                    .records[0]
                    .get("description"),
                Some(&Value::text("Contact records"))
            );
            assert_eq!(
                rt.execute_query("SELECT description FROM red.columns WHERE collection = 'contacts' AND name = 'email'")
                    .unwrap()
                    .result
                    .records[0]
                    .get("description"),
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
        assert_eq!(
            reopened
                .db()
                .collection_contract("contacts")
                .unwrap()
                .declared_columns[1]
                .description
                .as_deref(),
            Some("Account balance")
        );
    }

    #[test]
    fn generated_descriptions_preserve_manual_edits_and_reject_stale_versions() {
        let rt = mem_rt();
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
        let rt = mem_rt();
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
            exec_all(
                &rt,
                &[
                    create,
                    &format!("ALTER COLLECTION {name} SET DESCRIPTION 'User description'"),
                ],
            );
            let c = rt.db().collection_contract(name).expect("contract");
            assert_eq!(c.description.as_deref(), Some("User description"), "{name}");
            assert!(!c.description_generated, "{name}");
        }
    }
}
