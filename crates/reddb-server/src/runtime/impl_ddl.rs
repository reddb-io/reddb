use super::index_store::RegisteredIndex;
use super::*;
use crate::application::vcs::{CreateBranchInput, CreateTagInput};
use crate::auth::policies::{ActionPattern, ResourcePattern, ResourceRef};
use crate::auth::privileges::{Action, Resource};
use crate::catalog::{
    AnalyticsOutput, AnalyticsViewDescriptor, CollectionModel, SchemaMode, StreamConfig,
    SubscriptionDescriptor, SubscriptionTargetKind, VectorIndexStrategy,
};
use crate::physical::{CollectionContract, ContractOrigin, DeclaredColumnContract};
use crate::replication::cdc::ChangeOperation;
use crate::replication::logical::{CatalogCreateOptions, ReplicatedIndexSpec};
use crate::runtime::audit_log::{AuditAuthSource, AuditEvent, AuditFieldEscaper, Outcome};
use crate::runtime::ddl::polymorphic_resolver;
use crate::runtime::schema_vocabulary::DdlEvent;
use crate::runtime::write_gate::WriteKind;
use crate::storage::engine::distance::DistanceMetric;
use crate::storage::memory_pools::MemoryPool;
use crate::storage::SegmentManager;
use crate::telemetry::operator_event::OperatorEvent;
use reddb_engine::catalog::ddl::declared_column_contract_from_ddl;
use reddb_rql::analyzer::analyze_create_table;
use reddb_rql::ast::{
    CreateVcsRefQuery, DropForkQuery, DropVcsRefQuery, ForkStoreQuery, PartitionKind, VcsRefKind,
};
use reddb_types::encoding::hex;
use reddb_types::ConstraintType;
use std::sync::atomic::Ordering;

fn set_cfg_str(store: &UnifiedStore, key: &str, val: &str) {
    store.set_config_tree(key, &JsonValue::String(val.to_string()));
}

fn try_set_cfg_str(store: &UnifiedStore, key: &str, val: &str) -> RedDBResult<()> {
    store.try_set_config_tree(key, &JsonValue::String(val.to_string()))?;
    Ok(())
}

fn try_set_cfg_null(store: &UnifiedStore, key: &str) -> RedDBResult<()> {
    store.try_set_config_tree(key, &JsonValue::Null)?;
    Ok(())
}

fn ok_msg(raw_query: &str, msg: &str, stmt: &'static str) -> RedDBResult<RuntimeQueryResult> {
    Ok(RuntimeQueryResult::ok_message(
        raw_query.to_string(),
        msg,
        stmt,
    ))
}

fn save_and_persist_contract(db: &RedDB, contract: CollectionContract) -> RedDBResult<()> {
    db.save_collection_contract(contract)
        .map(|_| ())
        .map_err(RedDBError::internal)?;
    db.persist_metadata().map_err(RedDBError::internal)
}

fn missing_collection_response(
    raw_query: &str,
    name: &str,
    label: &str,
    stmt: &'static str,
    if_exists: bool,
) -> RedDBResult<RuntimeQueryResult> {
    if if_exists {
        return ok_msg(raw_query, &format!("{label} '{name}' does not exist"), stmt);
    }
    crate::bail!(NotFound, "{label} '{name}' not found")
}

fn vcs_ref_label(kind: VcsRefKind) -> &'static str {
    match kind {
        VcsRefKind::Branch => "branch",
        VcsRefKind::Tag => "tag",
    }
}

const MAX_VECTOR_DIMENSION: usize = 65_536;
const MAX_VECTOR_PARTITION_COLUMNS: usize = 32;

fn validate_vector_partition_by(columns: &[String]) -> RedDBResult<()> {
    crate::bail_if!(
        columns.len() > MAX_VECTOR_PARTITION_COLUMNS,
        Query,
        "VECTOR PARTITION BY supports at most {MAX_VECTOR_PARTITION_COLUMNS} columns, got {}",
        columns.len()
    );
    let mut seen: Vec<&str> = Vec::with_capacity(columns.len());
    for col in columns {
        crate::bail_if!(
            col.trim().is_empty(),
            RedDBError::query("VECTOR PARTITION BY column name must not be empty")
        );
        crate::bail_if!(
            seen.iter()
                .any(|existing| existing.eq_ignore_ascii_case(col)),
            Query,
            "duplicate column '{col}' in VECTOR PARTITION BY"
        );
        seen.push(col.as_str());
    }
    Ok(())
}

fn resolve_entity_index_col<'a>(
    e: &'a UnifiedEntity,
    col: &str,
    uuid_columns: &[String],
    is_document: bool,
) -> Option<std::borrow::Cow<'a, Value>> {
    let raw = match &e.data {
        EntityData::Row(row) => {
            index_store::index_field_value_from_entity(col, is_document, e.logical_id(), |name| {
                row.get_field(name)
            })
        }
        EntityData::Node(node) => {
            index_store::index_field_value_from(col, |name| node.properties.get(name))
        }
        EntityData::TimeSeries(ts) => index_store::index_field_value_of_point(ts, col),
        _ => None,
    }?;
    Some(
        index_store::legacy_index_uuid(uuid_columns, col, raw.as_ref())
            .map(std::borrow::Cow::Owned)
            .unwrap_or(raw),
    )
}

fn index_uses_paged_provider(
    store: &UnifiedStore,
    method: IndexMethodKind,
    columns: &[String],
) -> bool {
    store.config().resident_memory_bytes_max.is_some()
        && (matches!(method, IndexMethodKind::Hash)
            || (matches!(method, IndexMethodKind::BTree) && !columns.is_empty()))
}

fn visit_index_entities(
    manager: &SegmentManager,
    from_backing: bool,
    mut visit: impl FnMut(&UnifiedEntity),
) -> RedDBResult<()> {
    if from_backing {
        manager
            .try_for_each_entity(usize::MAX, |e| {
                visit(e);
                true
            })
            .map_err(RedDBError::internal)
    } else {
        manager.for_each_entity(|e| {
            visit(e);
            true
        });
        Ok(())
    }
}

fn persist_stats_after_index(store: &UnifiedStore, table: &str) {
    if let Ok(Some(analyzed)) =
        crate::storage::query::planner::stats_catalog::analyze_collection(store, table)
    {
        crate::storage::query::planner::stats_catalog::persist_table_stats(store, &analyzed);
    }
}

impl RedDBRuntime {
    fn check_ddl_writable(&self, kind: WriteKind, name: &str) -> RedDBResult<()> {
        self.check_write(kind)?;
        crate::bail_if!(
            is_system_schema_name(name),
            RedDBError::query("system schema is read-only")
        );
        Ok(())
    }
    fn check_drop_target(&self, name: &str, legacy_uuid: bool) -> RedDBResult<()> {
        self.check_write(WriteKind::Drop)?;
        if legacy_uuid {
            self.check_legacy_uuid_writable(name)?;
        }
        crate::bail_if!(
            is_system_schema_name(name),
            RedDBError::query("system schema is read-only")
        );
        self.check_masked_source_stays(name)
    }
    fn check_destructive_ddl(&self, name: &str) -> RedDBResult<()> {
        self.vcs_reject_destructive_ddl(name)?;
        self.refuse_referenced_table_ddl(name)
    }
    fn invalidate_caches(&self) {
        self.invalidate_plan_cache();
        self.invalidate_result_cache();
    }
    fn check_not_existing(
        &self,
        store: &UnifiedStore,
        raw_query: &str,
        name: &str,
        label: &str,
        if_not_exists: bool,
    ) -> RedDBResult<Option<RuntimeQueryResult>> {
        if store.get_collection(name).is_some() {
            if if_not_exists {
                return ok_msg(
                    raw_query,
                    &format!("{label} '{name}' already exists"),
                    "create",
                )
                .map(Some);
            }
            crate::bail!(Query, "{label} '{name}' already exists");
        }
        self.refuse_name_of_a_view(name)?;
        Ok(None)
    }
    fn sync_saved_masking(&self, db: &RedDB, name: &str) {
        if let Some(saved) = db.collection_contract(name) {
            self.sync_table_masking_from_contract(&saved);
        }
    }
    fn finish_create_vocabulary(
        &self,
        name: &str,
        columns: Vec<String>,
        description: Option<String>,
        sync_descriptions: bool,
    ) {
        self.invalidate_result_cache();
        self.schema_vocabulary_apply(DdlEvent::CreateCollection {
            collection: name.to_string(),
            columns,
            type_tags: Vec::new(),
            description,
        });
        if sync_descriptions {
            self.schema_vocabulary_sync_descriptions(name);
        }
    }
    fn validate_create_table_prechecks(&self, query: &CreateTableQuery) -> RedDBResult<()> {
        self.check_ddl_writable(WriteKind::Ddl, &query.name)?;
        analyze_create_table(query).map_err(RedDBError::query)?;
        validate_create_table_placement(query)?;
        if let Some(policy) = &query.ai_policy {
            validate_ai_policy_modalities(policy)?;
        }
        crate::reserved_fields::ensure_no_reserved_public_item_fields(
            query
                .columns
                .iter()
                .map(|c| c.name.as_str())
                .filter(|n| !crate::reserved_fields::is_sql_timestamp_column(n)),
            &format!("table '{}'", query.name),
        )
    }
    fn validate_create_keyed_collection_prechecks(
        &self,
        query: &CreateTableQuery,
    ) -> RedDBResult<()> {
        crate::bail_if!(
            query
                .columns
                .iter()
                .any(|c| c.generated.is_some() || c.check.is_some() || c.identity.is_some()),
            RedDBError::query("schema expressions currently require TABLE collections")
        );
        crate::bail_if!(
            !query.foreign_keys.is_empty(),
            RedDBError::query("foreign keys require a declared SQL table")
        );
        self.check_ddl_writable(WriteKind::Ddl, &query.name)
    }
    pub(super) fn try_noop_create_table_if_not_exists(
        &self,
        raw_query: &str,
        query: &CreateTableQuery,
    ) -> RedDBResult<Option<RuntimeQueryResult>> {
        if query.temporary || !query.if_not_exists {
            return Ok(None);
        }
        let label = if query.collection_model != CollectionModel::TABLE {
            self.validate_create_keyed_collection_prechecks(query)?;
            polymorphic_resolver::model_name(query.collection_model)
        } else {
            self.validate_create_table_prechecks(query)?;
            "table"
        };
        if self.db().store().get_collection(&query.name).is_some() {
            return ok_msg(
                raw_query,
                &format!("{label} '{}' already exists", query.name),
                "create",
            )
            .map(Some);
        }
        Ok(None)
    }
    pub(super) fn try_noop_create_index_if_not_exists(
        &self,
        raw_query: &str,
        query: &CreateIndexQuery,
    ) -> RedDBResult<Option<RuntimeQueryResult>> {
        if !query.if_not_exists {
            return Ok(None);
        }
        self.check_write(WriteKind::Ddl)?;
        self.check_legacy_uuid_writable(&query.table)?;
        crate::bail_if!(
            query.concurrently
                && self.connection_in_transaction(crate::runtime::mvcc::current_connection_id()),
            RedDBError::query("CREATE INDEX CONCURRENTLY cannot run inside a transaction block")
        );
        crate::bail_if!(
            self.current_xid().is_some(),
            RedDBError::invalid_op("CREATE INDEX is not supported inside an explicit transaction")
        );
        let exists = self.db().store().get_collection(&query.table).is_some()
            && self
                .inner
                .index_store
                .list_indices(&query.table)
                .iter()
                .any(|i| i.name == query.name);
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
        ok_msg(raw_query, &msg, "create").map(Some)
    }
    pub fn execute_create_table(
        &self,
        raw_query: &str,
        query: &CreateTableQuery,
    ) -> RedDBResult<RuntimeQueryResult> {
        crate::bail_if!(
            query.temporary,
            RedDBError::query("temporary tables require a PostgreSQL session")
        );
        let mut renamed = std::borrow::Cow::Borrowed(query);
        if let Some(column) = &query.tenant_by {
            let declared = query.columns.iter().map(|c| c.name.as_str());
            let name = super::keyword_columns::declared_tenant_column(declared, column);
            if name != *column {
                renamed.to_mut().tenant_by = Some(name);
            }
        }
        let query = &*renamed;
        crate::bail_if!(
            query.collection_model.is_ledger() && query.default_ttl_ms.is_some(),
            InvalidOperation,
            "ledger collection '{}' does not allow TTL because deleting a block breaks the hash chain",
            query.name
        );
        if !query.collection_model.is_table() {
            self.validate_create_keyed_collection_prechecks(query)?;
            return self.execute_create_keyed_collection(raw_query, query);
        }
        let parsed_durability = match query.durability.as_deref() {
            Some(spec) => {
                let (mode, window_ms) =
                    crate::api::DurabilityMode::parse_spec(spec).ok_or_else(|| {
                        crate::err!(Query, "invalid durability policy '{spec}': expected strict, sync, async, everysec, or async_window(<ms>)")
                    })?;
                Some((spec.to_string(), mode, window_ms))
            }
            None => None,
        };
        self.validate_create_table_prechecks(query)?;
        let name = query.name.as_str();
        let db = self.db();
        let store = db.store();
        let publication = store.vault_publication_lock.lock();
        if let Some(res) =
            self.check_not_existing(&store, raw_query, name, "table", query.if_not_exists)?
        {
            return Ok(res);
        }
        let mut contract = collection_contract_from_create_table(query)?;
        if let Some(table) = &mut contract.table_def {
            for col in &mut table.columns {
                if col.metadata.contains_key("identity_generation") {
                    col.metadata.insert(
                        "identity_sequence".into(),
                        crate::crypto::uuid::Uuid::new_v4().to_string(),
                    );
                }
            }
        }
        self.validate_foreign_key_definition(&contract, query.tenant_by.as_deref())?;
        crate::application::collection_contract_enforcer::validate_contract_expressions(&contract)?;
        validate_event_subscriptions(self, name, &contract.subscriptions)?;
        if !query.foreign_keys.is_empty() {
            self.db()
                .fence_contract_capabilities(reddb_file::file_format::FILE_CAPABILITY_FOREIGN_KEYS)
                .map_err(RedDBError::internal)?;
        }
        let replicate = self.primary_replication().is_some();
        let partition = query.partition_by.as_ref().map(|spec| {
            let kind = match spec.kind {
                PartitionKind::Range => "range",
                PartitionKind::List => "list",
                PartitionKind::Hash => "hash",
            };
            (kind, &spec.column)
        });
        if !replicate {
            if let Some(col) = &query.tenant_by {
                try_set_cfg_str(&store, &format!("tenant_tables.{name}.column"), col)?;
                self.install_tenant_policy(name, col);
            }
            store
                .create_collection(name)
                .map_err(RedDBError::internal)?;
        }
        for sub in &contract.subscriptions {
            ensure_event_target(self, sub)?;
        }
        let pk_columns = contract
            .table_def
            .as_ref()
            .map(|t| t.primary_key.clone())
            .unwrap_or_default();
        if replicate {
            let opts = CatalogCreateOptions {
                owner: crate::runtime::tenant_of_new_collection(name),
                tenant_column: query.tenant_by.clone(),
                partition: partition.map(|(k, c)| (k.into(), c.clone())),
                default_ttl_ms: query.default_ttl_ms,
            };
            if opts.tenant_column.is_some() {
                self.create_replicated_tenant_table(contract, opts)?;
            } else {
                self.create_replicated_table(contract, opts)?;
            }
        } else {
            if let Some(ms) = query.default_ttl_ms {
                db.set_collection_default_ttl_ms(name, ms);
            }
            save_and_persist_contract(&db, contract)?;
        }
        self.sync_saved_masking(&db, name);
        if let Some((spec, crate::api::DurabilityMode::Async, window_ms)) = parsed_durability {
            try_set_cfg_str(&store, &format!("durability.collection.{name}"), &spec)?;
            store.set_collection_async_window_ms(name, Some(window_ms.unwrap_or(1_000)));
            self.definition_changed(name);
        }
        drop(publication);
        self.refresh_table_planner_stats(name);
        let columns = query.columns.iter().map(|c| c.name.clone()).collect();
        self.finish_create_vocabulary(name, columns, query.description.clone(), true);
        if let Some((kind, col)) = partition.filter(|_| !replicate) {
            set_cfg_str(&store, &format!("partition.{name}.by"), kind);
            set_cfg_str(&store, &format!("partition.{name}.column"), col);
        }
        if !pk_columns.is_empty() {
            self.ensure_primary_key_index(name, &pk_columns);
        }
        if let Some(col) = &query.tenant_by {
            self.ensure_tenant_index(name, col);
        }
        let ttl = query
            .default_ttl_ms
            .map(|ms| format!(" with default TTL {ms}ms"))
            .unwrap_or_default();
        let ten = query
            .tenant_by
            .as_ref()
            .map(|c| format!(" (tenant-scoped by {c})"))
            .unwrap_or_default();
        ok_msg(
            raw_query,
            &format!("table '{name}' created{ttl}{ten}"),
            "create",
        )
    }
    fn execute_create_keyed_collection(
        &self,
        raw_query: &str,
        query: &CreateTableQuery,
    ) -> RedDBResult<RuntimeQueryResult> {
        let name = query.name.as_str();
        self.check_ddl_writable(WriteKind::Ddl, name)?;
        let db = self.db();
        let store = db.store();
        let replicate_kv =
            query.collection_model == CollectionModel::KV && self.primary_replication().is_some();
        let metrics = query.collection_model == CollectionModel::METRICS;
        let _publication = (replicate_kv || metrics).then(|| store.vault_publication_lock.lock());
        let label = polymorphic_resolver::model_name(query.collection_model);
        if let Some(res) =
            self.check_not_existing(&store, raw_query, name, label, query.if_not_exists)?
        {
            return Ok(res);
        }
        let metrics_contract = if metrics {
            let contract = metrics_collection_contract(query);
            let next = metrics_sums::next_generation(&store, &contract, true)?;
            store.try_set_storage_metadata_value(
                &metrics_sums::generation_key(name),
                Value::UnsignedInteger(next),
            )?;
            Some(contract)
        } else {
            None
        };
        if query.collection_model == CollectionModel::VAULT {
            self.reject_vault_transaction()?;
            self.provision_vault_key_material(name, query.vault_own_master_key)?;
        }
        if !replicate_kv {
            store
                .create_collection(name)
                .map_err(RedDBError::internal)?;
        }
        if query.collection_model == CollectionModel::VAULT {
            let scope = if query.vault_own_master_key {
                "own"
            } else {
                "cluster"
            };
            set_cfg_str(&store, &format!("vault.{name}.key_scope"), scope);
            set_cfg_str(&store, &format!("vault.{name}.status"), "sealed");
        }
        if metrics {
            if let Some(ms) = query.default_ttl_ms {
                db.set_collection_default_ttl_ms(name, ms);
                store.set_config_tree(
                    &format!("metrics.{name}.raw_retention_ms"),
                    &JsonValue::Number(ms as f64),
                );
            }
            let tid = query.tenant_by.as_deref().unwrap_or("current_tenant");
            set_cfg_str(&store, &format!("metrics.{name}.tenant_identity"), tid);
            set_cfg_str(&store, &format!("metrics.{name}.namespace"), "default");
            if !query.metrics_rollup_policies.is_empty() {
                let arr = query
                    .metrics_rollup_policies
                    .iter()
                    .cloned()
                    .map(JsonValue::String)
                    .collect();
                store.set_config_tree(
                    &format!("metrics.{name}.rollup_policies"),
                    &JsonValue::Array(arr),
                );
            }
        }
        let mut contract = metrics_contract.unwrap_or_else(|| {
            keyed_collection_contract(name, query.collection_model, query.analytics_config.clone())
        });
        contract.description = query.description.clone();
        if replicate_kv {
            self.create_replicated_kv(contract, crate::runtime::tenant_of_new_collection(name))?;
        } else {
            save_and_persist_contract(&db, contract)?;
        }
        self.sync_saved_masking(&db, name);
        drop(_publication);
        self.finish_create_vocabulary(name, Vec::new(), query.description.clone(), true);
        ok_msg(raw_query, &format!("{label} '{name}' created"), "create")
    }
    pub fn ensure_system_graph_with_analytics(
        &self,
        name: &str,
        outputs: &[AnalyticsOutput],
    ) -> RedDBResult<()> {
        self.lock_system_graph_with_analytics(name, outputs)
            .map(drop)
    }
    pub(crate) fn lock_system_graph_with_analytics(
        &self,
        name: &str,
        outputs: &[AnalyticsOutput],
    ) -> RedDBResult<parking_lot::MutexGuard<'_, ()>> {
        let guard = self.inner.topology_init.lock();
        let db = self.db();
        let store = db.store();
        let has_contract = db.collection_contract_arc(name).is_some();
        if store.get_collection(name).is_none() {
            if db.options().read_only || has_contract {
                store.get_or_create_collection(name);
            } else {
                store
                    .create_collection(name)
                    .map_err(RedDBError::internal)?;
            }
        } else if has_contract {
            return Ok(guard);
        }
        if !has_contract {
            let analytics_config = outputs
                .iter()
                .map(|output| AnalyticsViewDescriptor {
                    output: *output,
                    algorithm: None,
                    resolution: None,
                    max_iterations: None,
                    tolerance: None,
                })
                .collect();
            let contract =
                keyed_collection_contract(name, CollectionModel::GRAPH, analytics_config);
            if db.options().read_only {
                db.cache_read_only_bootstrap_contract(contract);
            } else {
                db.save_collection_contract(contract)
                    .map_err(RedDBError::internal)?;
                if !db.contract_save_publishes_immediately() {
                    db.persist_metadata().map_err(RedDBError::internal)?;
                }
            }
        }
        self.invalidate_result_cache_process_only();
        Ok(guard)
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
                    RedDBError::query("CREATE COLLECTION KIND vector.turbo requires DIM")
                })?;
                let create = CreateVectorQuery {
                    name: query.name.clone(),
                    dimension,
                    metric: query.vector_metric.unwrap_or(DistanceMetric::Cosine),
                    if_not_exists: query.if_not_exists,
                    partition_by: Vec::new(),
                };
                let result = self.execute_create_vector(raw_query, &create)?;
                let db = self.db();
                if let Some(mut contract) = db.collection_contract(&query.name) {
                    let mut changed = false;
                    if contract.vector_index_strategy != VectorIndexStrategy::Turbo {
                        contract.vector_index_strategy = VectorIndexStrategy::Turbo;
                        changed = true;
                    }
                    if let Some(description) = &query.description {
                        contract.description = Some(description.clone());
                        changed = true;
                    }
                    if changed {
                        db.save_collection_contract(contract)
                            .map_err(RedDBError::internal)?;
                        self.schema_vocabulary_sync_descriptions(&query.name);
                    }
                }
                db.persist_metadata().map_err(RedDBError::internal)?;
                let _ = db.turbo_state(&query.name);
                return Ok(result);
            }
            "blockchain" | "ledger" => CollectionModel::TABLE,
            other => {
                crate::bail!(
                    Query,
                    "NOT_YET_SUPPORTED: CREATE COLLECTION KIND {other} is not implemented"
                );
            }
        };
        let is_ledger = matches!(query.kind.as_str(), "blockchain" | "ledger");
        let create = CreateTableQuery {
            collection_model: model,
            name: query.name.clone(),
            description: query.description.clone(),
            if_not_exists: query.if_not_exists,
            timestamps: model == CollectionModel::Stream,
            append_only: is_ledger || model == CollectionModel::Stream,
            ..Default::default()
        };
        let result = self.execute_create_table(raw_query, &create)?;
        if is_ledger {
            let db = self.db();
            if let Some(mut contract) = db.collection_contract(&query.name) {
                contract.declared_model = CollectionModel::LEDGER;
                contract.append_only = true;
                contract.version = contract.version.saturating_add(1);
                save_and_persist_contract(&db, contract)?;
            }
            self.install_blockchain_kind(&query.name)?;
        }
        if !query.allowed_signers.is_empty() {
            #[cfg(feature = "signed-writes")]
            {
                let actor = crate::runtime::impl_core::current_user_projected()
                    .unwrap_or_else(|| "@system/create-collection".to_string());
                crate::runtime::signed_writes_kind::try_install(
                    &self.db().store(),
                    &query.name,
                    &query.allowed_signers,
                    &actor,
                )?;
                self.definition_changed(&query.name);
            }
            #[cfg(not(feature = "signed-writes"))]
            {
                return Err(crate::RedDBError::FeatureNotEnabled(
                    "signed writes require the `signed-writes` feature".to_string(),
                ));
            }
        }
        Ok(result)
    }
    fn install_blockchain_kind(&self, name: &str) -> RedDBResult<()> {
        use crate::runtime::blockchain_kind;
        use crate::storage::unified::RowData;
        let store = self.db().store();
        if blockchain_kind::try_chain_tip(&store, name)?
            .height
            .is_some()
        {
            return Ok(());
        }
        let named: HashMap<String, Value> =
            blockchain_kind::genesis_fields(blockchain_kind::now_ms())
                .into_iter()
                .collect();
        let entity = UnifiedEntity::new(
            EntityId::new(0),
            EntityKind::TableRow {
                table: Arc::from(name),
                row_id: 0,
            },
            EntityData::Row(RowData {
                named: Some(Box::new(named)),
                ..Default::default()
            }),
        );
        let genesis = store
            .insert_auto(name, entity)
            .map_err(RedDBError::internal)?;
        self.publish_rows(ChangeOperation::Insert, name, &[genesis])?;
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
        let name = query.name.as_str();
        self.check_ddl_writable(WriteKind::Ddl, name)?;
        crate::bail_if!(
            query.dimension > MAX_VECTOR_DIMENSION,
            Query,
            "VECTOR DIM must not exceed {MAX_VECTOR_DIMENSION}, got {}",
            query.dimension
        );
        validate_vector_partition_by(&query.partition_by)?;
        let db = self.db();
        let store = db.store();
        if let Some(res) =
            self.check_not_existing(&store, raw_query, name, "vector", query.if_not_exists)?
        {
            return Ok(res);
        }
        store
            .create_collection(name)
            .map_err(RedDBError::internal)?;
        db.save_collection_contract(vector_collection_contract(query))
            .map_err(RedDBError::internal)?;
        if !query.partition_by.is_empty() {
            try_set_cfg_str(&store, &format!("partition.{name}.by"), "vector_columns")?;
            let cols = query
                .partition_by
                .iter()
                .cloned()
                .map(JsonValue::String)
                .collect();
            store.try_set_config_tree(
                &format!("partition.{name}.columns"),
                &JsonValue::Array(cols),
            )?;
        }
        db.persist_metadata().map_err(RedDBError::internal)?;
        let _ = db.turbo_state(name);
        self.finish_create_vocabulary(name, Vec::new(), None, false);
        ok_msg(raw_query, &format!("vector '{name}' created"), "create")
    }
    pub fn vector_partition_by(&self, collection: &str) -> RedDBResult<Vec<String>> {
        let store = self.db().store();
        let Some(value) = store.try_get_config(&format!("partition.{collection}.columns"))? else {
            return Ok(Vec::new());
        };
        let corrupt = |detail: &str| {
            crate::err!(
                Internal,
                "corrupt partition.{collection}.columns metadata: {detail}"
            )
        };
        match value {
            Value::Null => Ok(Vec::new()),
            Value::Text(raw) => {
                let parsed = crate::serde_json::from_str::<JsonValue>(&raw)
                    .map_err(|err| corrupt(&err.to_string()))?;
                let JsonValue::Array(items) = parsed else {
                    return Err(corrupt("expected JSON array"));
                };
                items
                    .into_iter()
                    .map(|item| match item {
                        JsonValue::String(col) => Ok(col),
                        _ => Err(corrupt("expected string")),
                    })
                    .collect()
            }
            other => Err(corrupt(&format!("unexpected value {other:?}"))),
        }
    }
    fn provision_vault_key_material(
        &self,
        collection: &str,
        own_master_key: bool,
    ) -> RedDBResult<()> {
        let auth_store = self
            .inner
            .auth_store
            .read()
            .clone()
            .filter(|s| s.is_vault_backed())
            .ok_or_else(|| RedDBError::query("CREATE VAULT requires an enabled, unsealed vault"))?;
        auth_store
            .ensure_vault_secret_key_result()
            .map_err(RedDBError::query)?;
        let key_ref = format!("red.vault.{collection}.master_key");
        if own_master_key && auth_store.vault_kv_get(&key_ref).is_none() {
            let key = crate::auth::store::random_bytes(32);
            auth_store
                .vault_kv_try_set(key_ref, hex::encode(key))
                .map_err(RedDBError::query)?;
        }
        Ok(())
    }
    pub fn execute_drop_table(
        &self,
        raw_query: &str,
        query: &DropTableQuery,
    ) -> RedDBResult<RuntimeQueryResult> {
        self.check_drop_target(&query.name, true)?;
        let locks = self.locks_to_change(&query.name);
        let _held = locks.lock();
        let db = self.db();
        self.check_destructive_ddl(&query.name)?;
        if db.store().get_collection(&query.name).is_none() {
            if let Some(kind) = self.sketch_kind_for(&query.name) {
                crate::bail!(
                    InvalidOperation,
                    "'{}' is a '{}' sketch in red.sketches; use DROP {} {}",
                    query.name,
                    kind,
                    kind.to_ascii_uppercase(),
                    query.name
                );
            }
            return missing_collection_response(
                raw_query,
                &query.name,
                "table",
                "drop",
                query.if_exists,
            );
        }
        let actual = polymorphic_resolver::resolve(&query.name, &db)?;
        polymorphic_resolver::ensure_model_match(CollectionModel::TABLE, actual)?;
        self.drop_collection_storage_locked(raw_query, &query.name, "table", true)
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
        let store = self.db().store();
        let by_key = format!("partition.{}.by", query.name);
        if store
            .try_get_config(&by_key)?
            .as_ref()
            .and_then(Value::as_text)
            == Some("vector_columns")
        {
            try_set_cfg_null(&store, &by_key)?;
            try_set_cfg_null(&store, &format!("partition.{}.columns", query.name))?;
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
        self.check_drop_target(&query.name, true)?;
        let (name, if_exists) = (query.name.clone(), query.if_exists);
        if query.model.is_none() {
            if let Some(kind) = self.sketch_kind_for(&name) {
                let cmd = match kind {
                    "hll" => ProbabilisticCommand::DropHll { name, if_exists },
                    "sketch" => ProbabilisticCommand::DropSketch { name, if_exists },
                    _ => ProbabilisticCommand::DropFilter { name, if_exists },
                };
                return self.execute_probabilistic_command(raw_query, &cmd);
            }
        }
        let locks = self.locks_to_change(&name);
        let _held = locks.lock();
        let db = self.db();
        self.check_destructive_ddl(&name)?;
        if db.store().get_collection(&name).is_none() {
            return missing_collection_response(raw_query, &name, "collection", "drop", if_exists);
        }
        let actual = polymorphic_resolver::resolve(&name, &db)?;
        if let Some(expected) = query.model {
            polymorphic_resolver::ensure_model_match(expected, actual)?;
        }
        match actual {
            CollectionModel::Table(_) => {
                self.execute_drop_table(raw_query, &DropTableQuery { name, if_exists })
            }
            CollectionModel::TIME_SERIES => {
                self.execute_drop_timeseries(raw_query, &DropTimeSeriesQuery { name, if_exists })
            }
            CollectionModel::Queue => {
                self.execute_drop_queue(raw_query, &DropQueueQuery { name, if_exists })
            }
            CollectionModel::Vector => {
                self.execute_drop_vector(raw_query, &DropVectorQuery { name, if_exists })
            }
            CollectionModel::Graph(_) => self.execute_drop_typed_collection(
                raw_query,
                &name,
                if_exists,
                CollectionModel::GRAPH,
                "graph",
            ),
            CollectionModel::Document
            | CollectionModel::KV
            | CollectionModel::CONFIG
            | CollectionModel::VAULT
            | CollectionModel::METRICS => {
                let label = polymorphic_resolver::model_name(actual);
                self.execute_drop_typed_collection(raw_query, &name, if_exists, actual, label)
            }
            CollectionModel::Stream => {
                let res = self.execute_drop_typed_collection(
                    raw_query,
                    &name,
                    if_exists,
                    CollectionModel::Stream,
                    "stream",
                )?;
                self.cleanup_dropped_stream_state(&name);
                Ok(res)
            }
        }
    }
    fn require_graph_for_analytics(&self, name: &str) -> RedDBResult<()> {
        let is_graph = self
            .db()
            .collection_contract(name)
            .is_some_and(|c| c.declared_model == CollectionModel::GRAPH);
        crate::bail_if!(
            !is_graph,
            Query,
            "ALTER GRAPH ... ANALYTICS: '{name}' is not a graph collection"
        );
        Ok(())
    }
    fn apply_rls_enabled(
        &self,
        store: &UnifiedStore,
        name: &str,
        enabled: bool,
    ) -> RedDBResult<String> {
        let val = if enabled {
            self.require_application_rls_policy(name)?;
            JsonValue::Bool(true)
        } else {
            crate::bail_if!(
                self.tenant_column(name).is_some(),
                RedDBError::query("disable tenancy before disabling row level security")
            );
            JsonValue::Null
        };
        store.try_set_config_tree(&format!("rls.enabled.{name}"), &val)?;
        {
            let mut tables = self.inner.rls_enabled_tables.write();
            if enabled {
                tables.insert(name.to_string());
            } else {
                tables.remove(name);
            }
            self.inner
                .rls_enabled_count
                .store(tables.len(), Ordering::Release);
        }
        self.invalidate_caches();
        let state = if enabled { "enabled" } else { "disabled" };
        Ok(format!("row level security {state} on '{name}'"))
    }
    pub fn execute_alter_table(
        &self,
        raw_query: &str,
        query: &AlterTableQuery,
    ) -> RedDBResult<RuntimeQueryResult> {
        self.check_write(WriteKind::Ddl)?;
        self.check_legacy_uuid_writable(&query.name)?;
        self.check_masked_column_stays(query)?;
        let locks = self.locks_to_change(&query.name);
        let _held = locks.lock();
        let ddl_store = self.db().store();
        let altered = self.alter_table_locked(raw_query, query);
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
        use AlterOperation as Op;
        let (name, ops) = (query.name.as_str(), &query.operations);
        if self.participates_in_foreign_key(name) {
            for op in ops {
                match op {
                    Op::DropColumn(col) | Op::RenameColumn { from: col, .. }
                        if self.column_in_foreign_key(name, col) =>
                    {
                        crate::bail!(Query, "column '{col}' is used by a foreign key")
                    }
                    Op::SetRetention { .. } => self.refuse_referenced_table_ddl(name)?,
                    Op::EnableTenancy { column } => {
                        let col = self.tenant_column_name(name, column);
                        self.check_foreign_key_tenancy(name, Some(&col))?;
                    }
                    Op::DisableTenancy => self.check_foreign_key_tenancy(name, None)?,
                    Op::SetVersioned(true) => {
                        return Err(RedDBError::query(
                            "versioned branches cannot enforce a cross-table foreign key",
                        ));
                    }
                    _ => {}
                }
            }
        }
        let partial_indexes = self.index_store_ref().list_indices(name);
        for op in ops {
            if let Op::DropColumn(col) | Op::RenameColumn { from: col, .. } = op {
                if let Some(idx) = partial_indexes.iter().find(|idx| {
                    idx.predicate_columns()
                        .iter()
                        .any(|pcol| pcol.eq_ignore_ascii_case(col))
                }) {
                    crate::bail!(
                        Query,
                        "cannot drop or rename column '{col}': referenced by partial index '{}' predicate; drop the index first",
                        idx.name
                    );
                }
            }
        }
        let db = self.db();
        let existing_contract = db.collection_contract(name);
        let has_col = |col: &str| {
            existing_contract
                .as_ref()
                .is_some_and(|c| c.declared_columns.iter().any(|d| d.name == col))
        };
        let expr_contract = existing_contract.as_ref().is_some_and(|c| {
            crate::application::collection_contract_enforcer::has_contract_expressions(c)
        });
        crate::bail_if!(
            ops.iter().any(|op| match op {
                Op::AddColumn(c) => {
                    let instant_v = c.generated.as_ref().is_some_and(|e| e.is_virtual()) && c.check.is_none();
                    !instant_v && (expr_contract || c.generated.is_some() || c.check.is_some())
                }
                Op::DropColumn(_) | Op::RenameColumn { .. } => expr_contract,
                _ => false,
            }),
            RedDBError::query(
                "ALTER of expression schemas requires validated backfill; create a new collection and import explicitly"
            )
        );
        crate::bail_if!(
            ops.iter()
                .any(|op| matches!(op, Op::AddColumn(c) if c.identity.is_some())),
            RedDBError::query("adding an identity column to an existing table is unsupported")
        );
        let store = db.store();
        let manager = store
            .get_collection(name)
            .ok_or_else(|| crate::err!(NotFound, "table '{name}' not found"))?;
        crate::bail_if!(
            manager.count() != 0
                && ops.iter().any(|op| {
                    use crate::reserved_fields::is_sql_timestamp_column as is_ts;
                    match op {
                        Op::AddColumn(c) => is_ts(&c.name),
                        Op::DropColumn(c) => is_ts(c),
                        Op::RenameColumn { from, to } => is_ts(from) || is_ts(to),
                        _ => false,
                    }
                }),
            RedDBError::query(
                "changing declared timestamp columns on populated tables requires a row migration"
            )
        );
        let mut proposed_contract = existing_contract
            .clone()
            .unwrap_or_else(|| default_collection_contract_for_existing_table(name));
        apply_alter_operations_to_contract(&mut proposed_contract, ops);
        reddb_engine::catalog::schema::validate_contract_expressions(&proposed_contract)
            .map_err(|err| RedDBError::Query(err.message))?;
        self.check_rows_have_values(
            name,
            ops,
            existing_contract.as_ref(),
            &proposed_contract,
            &manager,
        )?;
        let added_defaults: Vec<&str> = ops
            .iter()
            .filter_map(|op| match op {
                Op::AddColumn(c) if c.default.is_some() && !has_col(&c.name) => {
                    Some(c.name.as_str())
                }
                _ => None,
            })
            .collect();
        let row_backfill = if !added_defaults.is_empty() && manager.count() != 0 {
            crate::bail_if!(
                ops.iter().any(|op| !matches!(op, Op::AddColumn(c) if !c.unique && !c.primary_key))
                    || proposed_contract.declared_model != CollectionModel::TABLE
                    || proposed_contract.append_only
                    || proposed_contract.context_index_enabled
                    || self.vcs_is_versioned(name)?
                    || db.hypertables().get(name).is_some(),
                RedDBError::query(
                    "backfilling column defaults requires an ordinary table and ADD COLUMN operations without new unique keys"
                )
            );
            crate::bail_if!(
                !self.config_bool("concurrency.locking.enabled", true),
                RedDBError::query("backfilling column defaults requires collection locking")
            );
            let defaults = reddb_engine::catalog::enforcement::sql_added_column_defaults(
                &proposed_contract,
                &added_defaults,
                super::sql_transaction_timestamp_ms(),
            )?;
            Some(self.sql_added_column_backfill(name, &manager, &defaults)?)
        } else {
            None
        };
        if let Some(column) = proposed_contract.retention_column.as_ref() {
            crate::bail_if!(
                proposed_contract.declared_model != CollectionModel::TABLE
                    || db.hypertables().get(name).is_some(),
                RedDBError::query(
                    "SET RETENTION ... ON applies to tables with declared temporal columns"
                )
            );
            let valid = proposed_contract.declared_columns.iter().any(|d| {
                use reddb_types::DataType as DT;
                d.name == *column
                    && d.not_null
                    && matches!(
                        DT::from_sql_name(&d.data_type),
                        Some(DT::Timestamp | DT::TimestampMs | DT::Date)
                    )
            });
            crate::bail_if!(
                !valid,
                Query,
                "retention column '{column}' in '{name}' must be a declared temporal NOT NULL column"
            );
            crate::bail_if!(
                ops.iter().any(|op| match op {
                    Op::DropColumn(c) => c == column,
                    Op::RenameColumn { from, to } => from == column || to == column,
                    _ => false,
                }),
                Query,
                "unset retention before dropping or renaming its column '{column}'"
            );
        }
        let (mut fields_added, mut fields_removed) = (Vec::new(), Vec::new());
        for op in ops {
            match op {
                Op::AddColumn(c) => fields_added.push(c.name.clone()),
                Op::DropColumn(c) => fields_removed.push(c.clone()),
                Op::SetDescription {
                    column: Some(c), ..
                }
                | Op::SetColumnNotNull { column: c, .. }
                | Op::SetColumnDefault { column: c, .. }
                | Op::DropColumnDefault { column: c }
                | Op::SetColumnMasking { column: c, .. }
                | Op::DropColumnMasking { column: c } => {
                    crate::bail_if!(
                        !has_col(c),
                        NotFound,
                        "column '{c}' not found in collection '{name}'"
                    );
                }
                _ => {}
            }
        }
        let on_off = |b: bool| if b { "enabled" } else { "disabled" };
        let mut messages = Vec::new();
        for op in ops {
            let msg = match op {
                Op::AddColumn(col) => format!("column '{}' added", col.name),
                Op::DropColumn(col) => format!("column '{col}' dropped"),
                Op::RenameColumn { from, to } => format!("column '{from}' renamed to '{to}'"),
                Op::SetDescription {
                    column: Some(c), ..
                } => format!("column '{c}' description set"),
                Op::SetDescription { column: None, .. } => "collection description set".into(),
                Op::SetColumnNotNull { column, not_null } => {
                    format!(
                        "column '{column}' {} NOT NULL",
                        if *not_null { "set" } else { "dropped" }
                    )
                }
                Op::SetColumnDefault { column, .. } => format!("column '{column}' default set"),
                Op::DropColumnDefault { column } => format!("column '{column}' default dropped"),
                Op::SetColumnMasking { column, masking } => {
                    format!("column '{column}' masking set to {}", masking.to_spec())
                }
                Op::DropColumnMasking { column } => format!("column '{column}' masking dropped"),
                Op::AttachPartition { child, bound } => {
                    set_cfg_str(&store, &format!("partition.{name}.children.{child}"), bound);
                    format!("partition '{child}' attached to '{name}' ({bound})")
                }
                Op::DetachPartition { child } => {
                    store.set_config_tree(
                        &format!("partition.{name}.children.{child}"),
                        &JsonValue::Null,
                    );
                    format!("partition '{child}' detached from '{name}'")
                }
                Op::EnableRowLevelSecurity | Op::DisableRowLevelSecurity => {
                    self.apply_rls_enabled(&store, name, matches!(op, Op::EnableRowLevelSecurity))?
                }
                Op::EnableTenancy { column } => {
                    let col = self.tenant_column_name(name, column);
                    try_set_cfg_str(&store, &format!("tenant_tables.{name}.column"), &col)?;
                    self.register_tenant_table(name, &col);
                    self.invalidate_caches();
                    format!("tenancy enabled on '{name}' by column '{col}'")
                }
                Op::DisableTenancy => {
                    if self.is_rls_enabled(name)
                        && self.inner.rls_requires_policy.read().contains(name)
                    {
                        store.try_set_config_tree(
                            &format!("rls.enabled.{name}"),
                            &JsonValue::Bool(true),
                        )?;
                    }
                    try_set_cfg_null(&store, &format!("tenant_tables.{name}.column"))?;
                    self.unregister_tenant_table(name);
                    self.invalidate_caches();
                    format!("tenancy disabled on '{name}'")
                }
                Op::SetAppendOnly(on) => {
                    crate::bail_if!(
                        !*on && db.collection_contract_arc(name).is_some_and(|c| c.declared_model == CollectionModel::Stream),
                        InvalidOperation,
                        "stream collection '{name}' is unconditionally append-only and cannot disable append_only"
                    );
                    format!("append_only {} on '{name}'", on_off(*on))
                }
                Op::SetSchemaMode(mode) => {
                    self.invalidate_caches();
                    format!("schema_mode set to '{}' on '{name}'", mode.as_str())
                }
                Op::SetVersioned(on) => {
                    self.vcs_set_versioned(name, *on)?;
                    format!("versioned {} on '{name}'", on_off(*on))
                }
                Op::EnableEvents(desc)
                | Op::AddSubscription {
                    descriptor: desc, ..
                } => {
                    let mut sub = desc.clone();
                    sub.source = name.to_string();
                    if let Op::AddSubscription { name: s, .. } = op {
                        sub.name = s.clone();
                    }
                    validate_event_subscriptions(self, name, std::slice::from_ref(&sub))?;
                    ensure_event_target(self, &sub)?;
                    match op {
                        Op::AddSubscription { name: s, .. } => {
                            format!(
                                "subscription '{s}' added on '{name}' to '{}'",
                                sub.target_queue
                            )
                        }
                        _ => format!("events enabled on '{name}' to '{}'", sub.target_queue),
                    }
                }
                Op::DisableEvents => format!("events disabled on '{name}'"),
                Op::DropSubscription { name: s } => {
                    format!("subscription '{s}' dropped on '{name}'")
                }
                Op::AddSigner { pubkey } | Op::RevokeSigner { pubkey } => {
                    #[cfg(not(feature = "signed-writes"))]
                    {
                        let _ = pubkey;
                        return Err(crate::RedDBError::FeatureNotEnabled(
                            "signed writes require the `signed-writes` feature".to_string(),
                        ));
                    }
                    #[cfg(feature = "signed-writes")]
                    {
                        use crate::runtime::signed_writes_kind as swk;
                        let is_add = matches!(op, Op::AddSigner { .. });
                        if !swk::try_is_signed(&store, name)? {
                            if is_add {
                                crate::bail!(
                                    Query,
                                    "ALTER COLLECTION ADD SIGNER: '{name}' has no signer registry; \
                                     recreate it with CREATE COLLECTION ... SIGNED_BY (...)"
                                );
                            }
                            crate::bail!(
                                Query,
                                "ALTER COLLECTION REVOKE SIGNER: '{name}' has no signer registry"
                            );
                        }
                        let actor = crate::runtime::impl_core::current_user_projected()
                            .unwrap_or_else(|| "@system/alter".to_string());
                        let label = if is_add {
                            if swk::try_add_signer(&store, name, *pubkey, &actor)? {
                                "added"
                            } else {
                                "already present"
                            }
                        } else if swk::try_revoke_signer(&store, name, pubkey, &actor)? {
                            "revoked"
                        } else {
                            "already revoked"
                        };
                        format!("signer {label} on '{name}'")
                    }
                }
                Op::SetRetention {
                    duration_ms,
                    column,
                } => {
                    let existing = db.collection_contract(name);
                    crate::bail_if!(
                        existing.as_ref().is_some_and(|c| c.is_ledger()),
                        InvalidOperation,
                        "ledger collection '{name}' does not allow retention policies because deleting a block breaks the hash chain"
                    );
                    let has_ts = existing
                        .as_ref()
                        .is_some_and(retention_timestamp_column_exists);
                    crate::bail_if!(
                        column.is_none() && proposed_contract.retention_column.is_none() && !has_ts,
                        Query,
                        "ALTER COLLECTION SET RETENTION: '{name}' has no timestamp \
                         column — declare a TIMESTAMP/TIMESTAMPMS/DATETIME column \
                         or enable WITH timestamps = true before setting a \
                         retention policy"
                    );
                    let anchor = column
                        .as_ref()
                        .map_or_else(String::new, |c| format!(" using '{c}'"));
                    format!("retention set to {duration_ms} ms on '{name}'{anchor}")
                }
                Op::UnsetRetention => format!("retention cleared on '{name}'"),
                Op::AddAnalytics(views) => {
                    self.require_graph_for_analytics(name)?;
                    let enabled: BTreeSet<AnalyticsOutput> = db
                        .collection_contract(name)
                        .map(|c| c.analytics_config.iter().map(|v| v.output).collect())
                        .unwrap_or_default();
                    for view in views {
                        let st = if enabled.contains(&view.output) {
                            "already enabled"
                        } else {
                            "enabled"
                        };
                        messages.push(format!(
                            "analytics '{}' {st} on '{name}'",
                            view.output.as_str()
                        ));
                    }
                    continue;
                }
                Op::DropAnalytics(output) => {
                    self.require_graph_for_analytics(name)?;
                    let enabled = db
                        .collection_contract(name)
                        .is_some_and(|c| c.analytics_config.iter().any(|v| v.output == *output));
                    crate::bail_if!(
                        !enabled,
                        Query,
                        "ALTER GRAPH DROP ANALYTICS: analytics output '{}' is not enabled on graph '{name}'",
                        output.as_str()
                    );
                    format!("analytics '{}' disabled on '{name}'", output.as_str())
                }
                Op::SetPlacement { partition, options } => {
                    if partition.is_some() && options.colocate_with.is_some() {
                        crate::bail!(
                            Query,
                            "COLOCATE_WITH cannot be specified on a partition-level placement clause"
                        );
                    }
                    if options
                        .colocate_with
                        .as_deref()
                        .is_some_and(|target| target.trim().eq_ignore_ascii_case(name))
                    {
                        crate::bail!(Query, "table '{name}' cannot specify COLOCATE_WITH itself");
                    }
                    #[cfg(all(feature = "server", not(target_family = "wasm")))]
                    crate::cluster::placement_ddl::compile_table_placement_policy(options)
                        .map_err(RedDBError::query)?;
                    #[cfg(any(not(feature = "server"), target_family = "wasm"))]
                    if !options.is_empty() {
                        crate::bail!(
                            Query,
                            "table placement policies require RedDB built with the `server` feature"
                        );
                    }
                    match partition {
                        Some(part) => {
                            format!("placement policy updated for partition '{part}' on '{name}'")
                        }
                        None => format!("placement policy updated on '{name}'"),
                    }
                }
            };
            messages.push(msg);
        }
        let of_a_view = self.has_contract_of_a_view(name)?;
        let mut contract = db
            .collection_contract(name)
            .unwrap_or_else(|| default_collection_contract_for_existing_table(name));
        apply_alter_operations_to_contract(&mut contract, ops);
        if of_a_view {
            contract.table_def = None;
        }
        contract.version = contract.version.saturating_add(1);
        contract.updated_at_unix_ms = current_unix_ms();
        if let Some(rows) = row_backfill.filter(|r| !r.replacements.is_empty()) {
            let changed: Vec<_> = rows.replacements.iter().map(|(_, row, _)| row.id).collect();
            db.save_sql_alter_with_row_backfill(contract, rows)
                .map_err(RedDBError::internal)?;
            self.publish_rows(ChangeOperation::Update, name, &changed)?;
        } else {
            db.save_collection_contract(contract)
                .map_err(RedDBError::internal)?;
        }
        let saved_contract = db.collection_contract(name);
        if let Some(saved) = saved_contract.as_ref() {
            self.sync_table_masking_from_contract(saved);
        }
        self.invalidate_plan_cache();
        if !fields_added.is_empty() || !fields_removed.is_empty() {
            let sub_names: Vec<String> = saved_contract
                .as_ref()
                .map(|c| {
                    c.subscriptions
                        .iter()
                        .filter(|s| s.enabled)
                        .map(|s| s.name.clone())
                        .collect()
                })
                .unwrap_or_default();
            if !sub_names.is_empty() {
                OperatorEvent::SubscriptionSchemaChange {
                    collection: name.to_string(),
                    subscription_names: sub_names.join(", "),
                    fields_added: fields_added.join(", "),
                    fields_removed: fields_removed.join(", "),
                    lsn: self.cdc_current_lsn(),
                }
                .emit_global();
            }
        }
        self.clear_table_planner_stats(name);
        self.invalidate_result_cache();
        let cols = saved_contract
            .as_ref()
            .map(|c| {
                c.declared_columns
                    .iter()
                    .map(|col| col.name.clone())
                    .collect()
            })
            .unwrap_or_default();
        self.schema_vocabulary_apply(DdlEvent::AlterCollection {
            collection: name.to_string(),
            columns: cols,
            type_tags: Vec::new(),
            description: saved_contract.and_then(|c| c.description),
        });
        self.schema_vocabulary_sync_descriptions(name);
        let message = if messages.is_empty() {
            format!("table '{name}' altered (no operations)")
        } else {
            format!("table '{name}' altered: {}", messages.join(", "))
        };
        ok_msg(raw_query, &message, "alter")
    }
    fn sql_added_column_backfill(
        &self,
        table: &str,
        manager: &SegmentManager,
        defaults: &[(String, Value)],
    ) -> RedDBResult<crate::storage::unified::store::RowPublication> {
        use crate::storage::unified::store::RowPublication;
        crate::bail_if!(
            UnifiedStore::deferred_store_wal_capture_active(),
            RedDBError::invalid_op(
                "cannot backfill a SQL column inside an active store publication"
            )
        );
        let snapshots = self.snapshot_manager();
        let max_rows = materialization_limit::max_materialized_rows(&self.db())?;
        let mut entities = Vec::new();
        let mut failure = None;
        manager.try_for_each_entity(usize::MAX, |entity| {
            if snapshots.is_aborted(entity.xmin) {
                return true;
            }
            if snapshots.is_active(entity.xmin) || snapshots.is_active(entity.xmax) {
                failure = Some(crate::err!(
                    Query,
                    "serialization conflict: table '{table}' has uncommitted rows; retry the schema change"
                ));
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
                crate::bail!(Query, "'{table}' contains non-table rows");
            };
            let mut fields: HashMap<String, Value> = row
                .iter_fields()
                .map(|(k, v)| (k.to_owned(), v.clone()))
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
        self.check_write(WriteKind::Ddl)?;
        let connection_id = crate::runtime::request_connection::lasting_connection_id();
        match query.kind {
            VcsRefKind::Branch => {
                self.vcs_branch_create(CreateBranchInput {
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
                            RedDBError::invalid_config("cannot create tag: HEAD has no commits")
                        })?,
                };
                self.vcs_tag_create(CreateTagInput {
                    name: query.name.clone(),
                    target,
                    annotation: None,
                })?;
            }
        }
        ok_msg(
            raw_query,
            &format!("{} '{}' created", vcs_ref_label(query.kind), query.name),
            "create",
        )
    }
    pub fn execute_drop_vcs_ref(
        &self,
        raw_query: &str,
        query: &DropVcsRefQuery,
    ) -> RedDBResult<RuntimeQueryResult> {
        self.check_write(WriteKind::Drop)?;
        match query.kind {
            VcsRefKind::Branch => self.vcs_branch_delete(&query.name)?,
            VcsRefKind::Tag => self.vcs_tag_delete(&query.name)?,
        }
        ok_msg(
            raw_query,
            &format!("{} '{}' dropped", vcs_ref_label(query.kind), query.name),
            "drop",
        )
    }
    pub fn execute_fork_store(
        &self,
        raw_query: &str,
        query: &ForkStoreQuery,
    ) -> RedDBResult<RuntimeQueryResult> {
        self.check_write(WriteKind::Ddl)?;
        let fork = self.fork_store_at_lsn(&query.name, query.at_lsn)?;
        let path = self
            .fork_store_path(&query.name)?
            .ok_or_else(|| RedDBError::internal("created fork path is missing"))?;
        ok_msg(
            raw_query,
            &format!(
                "store fork '{}' created at LSN {}; database {}",
                fork.name,
                fork.fork_lsn,
                path.display()
            ),
            "fork_store",
        )
    }
    pub fn execute_drop_fork(
        &self,
        raw_query: &str,
        query: &DropForkQuery,
    ) -> RedDBResult<RuntimeQueryResult> {
        self.check_write(WriteKind::Drop)?;
        crate::bail_if!(
            !self.drop_fork_store(&query.name)? && !query.if_exists,
            NotFound,
            "store fork '{}'",
            query.name
        );
        ok_msg(
            raw_query,
            &format!("store fork '{}' dropped", query.name),
            "drop_fork",
        )
    }
    pub fn execute_promote_fork(
        &self,
        raw_query: &str,
        query: &PromoteForkQuery,
    ) -> RedDBResult<RuntimeQueryResult> {
        self.check_write(WriteKind::Ddl)?;
        let path = self.promote_fork_store(&query.name)?;
        ok_msg(
            raw_query,
            &format!(
                "store fork '{}' promoted; reopen the server with database {}; the previous database is preserved",
                query.name,
                path.display()
            ),
            "promote_fork",
        )
    }
    pub fn execute_explain_alter(
        &self,
        raw_query: &str,
        query: &ExplainAlterQuery,
    ) -> RedDBResult<RuntimeQueryResult> {
        let analyzed = analyze_create_table(&query.target).map_err(RedDBError::query)?;
        let current_contract = self
            .inner
            .db
            .snapshot()
            .collection_contract(&query.target.name);
        let current_keys = current_contract
            .iter()
            .flat_map(|c| &c.table_def)
            .flat_map(|t| &t.constraints)
            .filter(|c| c.constraint_type.is_foreign_key());
        crate::bail_if!(
            !current_keys.eq(query.target.foreign_keys.iter()),
            RedDBError::query("EXPLAIN ALTER cannot plan changes to foreign keys")
        );
        let current_unique: BTreeSet<_> = current_contract
            .iter()
            .flat_map(|c| {
                c.table_def.iter().flat_map(|t| &t.constraints).filter(|k| {
                    k.constraint_type == ConstraintType::Unique
                        && !c.declared_columns.iter().any(|col| {
                            col.unique
                                && k.columns == [col.name.clone()]
                                && k.name == format!("uniq_{}", col.name)
                        })
                })
            })
            .map(|c| (c.name.clone(), c.columns.clone()))
            .collect();
        let target_unique: BTreeSet<_> = analyzed
            .unique_constraints
            .into_iter()
            .map(|c| (c.name, c.columns))
            .collect();
        crate::bail_if!(
            current_unique != target_unique,
            RedDBError::query(
                "NOT_YET_SUPPORTED: EXPLAIN ALTER cannot plan changes to table-level UNIQUE constraints"
            )
        );
        let current_columns = current_contract
            .map(|c| c.declared_columns)
            .unwrap_or_default();
        let diff = super::schema_diff::compute_column_diff(
            &query.target.name,
            &current_columns,
            &query.target.columns,
        );
        let (rendered, fmt) = match query.format {
            ExplainFormat::Sql => (super::schema_diff::format_as_sql(&diff), "sql"),
            ExplainFormat::Json => (super::schema_diff::format_as_json(&diff), "json"),
        };
        Ok(RuntimeQueryResult::ok_records(
            raw_query.to_string(),
            vec!["table".into(), "format".into(), "diff".into()],
            vec![vec![
                ("table".into(), Value::text(query.target.name.clone())),
                ("format".into(), Value::text(fmt)),
                ("diff".into(), Value::text(rendered)),
            ]],
            "explain",
        ))
    }
    pub fn execute_create_index(
        &self,
        raw_query: &str,
        query: &CreateIndexQuery,
    ) -> RedDBResult<RuntimeQueryResult> {
        self.create_index(raw_query, query, false)
    }
    pub(super) fn create_index(
        &self,
        raw_query: &str,
        query: &CreateIndexQuery,
        replaces: bool,
    ) -> RedDBResult<RuntimeQueryResult> {
        self.check_write(WriteKind::Ddl)?;
        self.check_legacy_uuid_writable(&query.table)?;
        let named = self.name_index_columns(query)?;
        let query = named.as_ref();
        self.check_index_rights(query)?;
        if query.concurrently {
            return self.create_concurrent_btree(raw_query, query);
        }
        crate::bail_if!(
            self.current_xid().is_some(),
            RedDBError::invalid_op("CREATE INDEX is not supported inside an explicit transaction")
        );
        let idx = &self.inner.index_store;
        let topology_lock = idx.collection_topology_lock(&query.table);
        let _topology_guard = topology_lock.write();
        let db = self.db();
        let store = db.store();
        let manager = store
            .get_collection(&query.table)
            .ok_or_else(|| crate::err!(NotFound, "table '{}' not found", query.table))?;
        let contract = db.collection_contract_arc(&query.table);
        let compiled_predicate = match (&query.predicate, &query.predicate_sql) {
            (Some(expr), raw_opt) => {
                crate::bail_if!(
                    !matches!(query.method, IndexMethod::BTree | IndexMethod::Hash),
                    Query,
                    "partial index WHERE predicate is only supported for BTREE and HASH indexes"
                );
                let raw_sql = match raw_opt {
                    Some(raw) => raw.clone(),
                    None => super::partial_index::render_predicate_expr_sql(expr.as_ref())?,
                };
                Some(std::sync::Arc::new(
                    super::partial_index::CompiledIndexPredicate::compile_from_expr(
                        expr.as_ref(),
                        &raw_sql,
                        &query.table,
                        contract.as_deref(),
                    )?,
                ))
            }
            (None, _) => None,
        };
        if let Some(contract) = contract.as_ref() {
            let strict_table = contract.declared_model.is_table()
                && contract.schema_mode == SchemaMode::Strict
                && !contract.declared_columns.is_empty();
            for col in &query.columns {
                crate::bail_if!(
                    contract.declared_columns.iter().any(|d| {
                        d.name.eq_ignore_ascii_case(col)
                            && d.generated.as_ref().is_some_and(|e| e.is_virtual())
                    }),
                    Query,
                    "virtual generated column '{col}' cannot be indexed directly; use STORED instead"
                );
                if strict_table {
                    let root_col = col.split('.').next().unwrap_or(col);
                    crate::bail_if!(
                        !contract
                            .declared_columns
                            .iter()
                            .any(|d| d.name.eq_ignore_ascii_case(root_col)),
                        Query,
                        "collection '{}' is strict and cannot index undeclared column '{col}'",
                        query.table
                    );
                }
            }
            if let Some(pred) = &compiled_predicate {
                for col in pred.columns.iter() {
                    crate::bail_if!(
                        contract.declared_columns.iter().any(|d| {
                            d.name.eq_ignore_ascii_case(col)
                                && d.generated.as_ref().is_some_and(|e| e.is_virtual())
                        }),
                        Query,
                        "virtual generated column '{col}' cannot be referenced in a partial index predicate; use STORED instead"
                    );
                    if strict_table {
                        let root_col = col.split('.').next().unwrap_or(col);
                        crate::bail_if!(
                            !contract
                                .declared_columns
                                .iter()
                                .any(|d| d.name.eq_ignore_ascii_case(root_col)),
                            Query,
                            "collection '{}' is strict and cannot reference undeclared column '{col}' in a partial index predicate",
                            query.table
                        );
                    }
                }
            }
        }
        let existing = idx
            .list_indices(&query.table)
            .into_iter()
            .find(|i| i.name == query.name);
        if let Some(existing) = existing.filter(|_| !replaces) {
            if query.if_not_exists {
                return ok_msg(
                    raw_query,
                    &format!(
                        "index '{}' already exists on '{}'; skipped",
                        query.name, query.table
                    ),
                    "create",
                );
            }
            let automatic = existing.name == "idx_id" && !existing.unique;
            crate::bail_if!(
                !(automatic && existing.columns == ["id"] && query.columns == existing.columns),
                Query,
                "index '{}' already exists on '{}'",
                query.name,
                query.table
            );
        }
        self.snapshot_manager().index_built(&query.table);
        let method_kind = match query.method {
            IndexMethod::Cron => {
                let count = self.build_cron_index(query, &manager)?;
                return self.finish_create_index(
                    raw_query,
                    query,
                    IndexMethodKind::Cron,
                    None,
                    count,
                    count,
                );
            }
            IndexMethod::Hash => IndexMethodKind::Hash,
            IndexMethod::BTree => IndexMethodKind::BTree,
            IndexMethod::Bitmap => IndexMethodKind::Bitmap,
            IndexMethod::Spatial => IndexMethodKind::default_spatial(),
            IndexMethod::H3 { resolution } => IndexMethodKind::H3 { resolution },
        };
        #[cfg(not(feature = "geo-h3"))]
        if matches!(method_kind, IndexMethodKind::H3 { .. }) {
            return Err(crate::RedDBError::FeatureNotEnabled(
                "H3 spatial indexes require the `geo-h3` feature".to_string(),
            ));
        }
        let cur_db = self.db();
        let uuid_columns = index_store::declared_uuid_columns(&cur_db, &query.table);
        let is_document = cur_db
            .collection_contract(&query.table)
            .is_some_and(|c| c.declared_model == CollectionModel::Document);
        idx.bind_uuid_columns(&query.table, &cur_db);
        let mut projection_columns = query.columns.clone();
        if let Some(pred) = &compiled_predicate {
            for col in pred.columns.iter() {
                if !projection_columns.iter().any(|c| c == col) {
                    projection_columns.push(col.clone());
                }
            }
        }
        let project_index_fields = |e: &UnifiedEntity| -> Vec<(String, Value)> {
            projection_columns
                .iter()
                .filter_map(|col| {
                    resolve_entity_index_col(e, col, &uuid_columns, is_document)
                        .map(|v| (col.clone(), v.into_owned()))
                })
                .collect()
        };
        let filter_unique_live =
            query.unique && matches!(method_kind, IndexMethodKind::Hash | IndexMethodKind::BTree);
        let uses_paged_provider = index_uses_paged_provider(&store, method_kind, &query.columns);
        let backfill_from_backing = manager.has_backing() && !uses_paged_provider;
        let can_stream = !query.unique
            && compiled_predicate.is_none()
            && !backfill_from_backing
            && !query.columns.is_empty()
            && query.columns.len() <= 2
            && query.columns.iter().all(|c| !c.contains('.'))
            && (method_kind == IndexMethodKind::BTree
                || (method_kind == IndexMethodKind::Hash && query.columns.len() == 1));
        let (growth_bytes, total_count, keyed_count, batch_fields) = if can_stream {
            let (col0, col1) = (
                query.columns[0].as_str(),
                query.columns.get(1).map(String::as_str),
            );
            let (mut total, mut keyed, mut growth) = (0usize, 0usize, 0u64);
            manager.for_each_entity(|e| {
                total += 1;
                let (v0, v1) = (
                    resolve_entity_index_col(e, col0, &uuid_columns, is_document),
                    col1.and_then(|c| resolve_entity_index_col(e, c, &uuid_columns, is_document)),
                );
                let vals = [v0.as_deref(), v1.as_deref()];
                if vals.into_iter().flatten().count() == query.columns.len() {
                    keyed += 1;
                }
                growth =
                    growth.saturating_add(memory_admission::estimate_index_entry_growth_values(
                        vals.into_iter().flatten(),
                    ));
                true
            });
            (growth, total, keyed, None)
        } else {
            let snapshots = self.snapshot_manager();
            let own_xids = self.own_transaction_xids();
            let mut entity_fields: Vec<(EntityId, Vec<(String, Value)>)> = Vec::new();
            visit_index_entities(&manager, backfill_from_backing, |e| {
                if !filter_unique_live
                    || snapshots.row_reserves_unique_key(e.xmin, e.xmax, &own_xids)
                {
                    let fields = project_index_fields(e);
                    if compiled_predicate
                        .as_deref()
                        .is_none_or(|pred| pred.matches_fields(&fields, is_document, e.id))
                    {
                        entity_fields.push((e.id, fields));
                    }
                }
            })?;
            if filter_unique_live {
                let duplicate = if manager.has_backing() {
                    let (mut seen, mut dup) = (HashMap::new(), None);
                    manager
                        .try_scan_for_each(None, usize::MAX, |e| {
                            if !snapshots.row_reserves_unique_key(e.xmin, e.xmax, &own_xids) {
                                return true;
                            }
                            let fields = project_index_fields(e);
                            if !compiled_predicate
                                .as_deref()
                                .is_none_or(|pred| pred.matches_fields(&fields, is_document, e.id))
                            {
                                return true;
                            }
                            let Some(key) = index_store::unique_index_key(&query.columns, &fields)
                            else {
                                return true;
                            };
                            match seen.insert(*blake3::hash(&key).as_bytes(), e.id) {
                                Some(earlier) => {
                                    dup = Some((earlier, e.id));
                                    false
                                }
                                None => true,
                            }
                        })
                        .map_err(RedDBError::internal)?;
                    dup
                } else {
                    index_store::first_duplicate_unique_key(&query.columns, &entity_fields)
                };
                if let Some((earlier, later)) = duplicate {
                    let rows = if self.index_covers_hidden_data(query) {
                        "rows".to_string()
                    } else {
                        format!("rows {} and {}", earlier.raw(), later.raw())
                    };
                    crate::bail!(
                        Query,
                        "cannot create unique index '{}' on '{}': {rows} share the same ({}) key",
                        query.name,
                        query.table,
                        query.columns.join(", ")
                    );
                }
            }
            let growth = memory_admission::estimate_index_growth_for_entities(
                &entity_fields,
                &query.columns,
            );
            let total = entity_fields.len();
            (growth, total, 0, Some(entity_fields))
        };
        self.check_memory_line(&query.table, growth_bytes)?;
        let _reservation = self.admit_non_evictable_growth(
            MemoryPool::IndexMemory,
            &format!("create index {}", query.name),
            growth_bytes,
        )?;
        index_store::check_path_columns(&query.columns).map_err(RedDBError::Internal)?;
        self.drop_replaced_index(query, method_kind)?;
        let indexed_count = match batch_fields {
            None if uses_paged_provider => keyed_count,
            None => {
                let (col0, col1) = (
                    query.columns[0].as_str(),
                    query.columns.get(1).map(String::as_str),
                );
                idx.create_index_streaming(
                    &query.name,
                    &query.table,
                    &query.columns,
                    method_kind,
                    total_count,
                    |visit| {
                        manager.for_each_entity(|e| {
                            let (v0, v1) = (
                                resolve_entity_index_col(e, col0, &uuid_columns, is_document),
                                col1.and_then(|c| {
                                    resolve_entity_index_col(e, c, &uuid_columns, is_document)
                                }),
                            );
                            visit(e.id, v0.as_deref(), v1.as_deref());
                            true
                        });
                    },
                )
                .map_err(RedDBError::Internal)?
            }
            Some(fields) => {
                let count = if uses_paged_provider {
                    fields
                        .iter()
                        .filter(|(_, f)| {
                            query
                                .columns
                                .iter()
                                .all(|col| f.iter().any(|(name, _)| name == col))
                        })
                        .count()
                } else {
                    idx.create_index_with_predicate(
                        &query.name,
                        &query.table,
                        &query.columns,
                        method_kind,
                        query.unique,
                        compiled_predicate.as_deref(),
                        &fields,
                    )
                    .map_err(RedDBError::Internal)?
                };
                drop(fields);
                count
            }
        };
        persist_stats_after_index(&store, &query.table);
        self.finish_create_index(
            raw_query,
            query,
            method_kind,
            compiled_predicate,
            indexed_count,
            total_count,
        )
    }
    fn drop_replaced_index(
        &self,
        query: &CreateIndexQuery,
        method: IndexMethodKind,
    ) -> RedDBResult<()> {
        let idx = &self.inner.index_store;
        if idx.list_indices(&query.table).iter().any(|i| {
            i.name == query.name
                && (i.columns != query.columns
                    || i.method != method
                    || i.unique != query.unique
                    || i.predicate_sql() != query.predicate_sql.as_deref())
        }) {
            idx.drop_index(&query.name, &query.table);
            self.unregister_index_storage(&query.table, &query.name);
        }
        Ok(())
    }
    fn persist_and_register_index(&self, index: RegisteredIndex) -> RedDBResult<()> {
        let persisted = self.persist_runtime_index_descriptor(index.clone());
        let idx = &self.inner.index_store;
        idx.register(index.clone());
        if persisted.is_err() {
            idx.drop_index(&index.name, &index.collection);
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
        method_kind: IndexMethodKind,
        compiled_predicate: Option<std::sync::Arc<super::partial_index::CompiledIndexPredicate>>,
        indexed_count: usize,
        total_count: usize,
    ) -> RedDBResult<RuntimeQueryResult> {
        self.invalidate_plan_cache();
        let predicate_sql = compiled_predicate.as_deref().map(|p| p.sql.to_string());
        let descriptor = RegisteredIndex {
            name: query.name.clone(),
            collection: query.table.clone(),
            columns: query.columns.clone(),
            method: method_kind,
            unique: query.unique,
            predicate: compiled_predicate,
        };
        self.inner
            .index_store
            .bind_uuid_columns(&query.table, &self.db());
        self.persist_and_register_index(descriptor)?;
        self.schema_vocabulary_apply(DdlEvent::CreateIndex {
            collection: query.table.clone(),
            index: query.name.clone(),
            columns: query.columns.clone(),
        });
        if self.primary_replication().is_some() {
            let method = match method_kind {
                IndexMethodKind::Hash => Some("hash"),
                IndexMethodKind::BTree => Some("btree"),
                IndexMethodKind::Bitmap => Some("bitmap"),
                _ => None,
            };
            if let Some(method) = method {
                self.replicate_create_index(ReplicatedIndexSpec {
                    name: query.name.clone(),
                    table: query.table.clone(),
                    columns: query.columns.clone(),
                    method: method.to_string(),
                    unique: query.unique,
                    drop: false,
                    predicate_sql,
                })?;
            }
        }
        let unique_str = if query.unique { "unique " } else { "" };
        let cols = query.columns.join(", ");
        let coverage = if self.index_covers_hidden_data(query) {
            String::new()
        } else if matches!(method_kind, IndexMethodKind::H3 { .. })
            && total_count > 0
            && indexed_count == 0
        {
            format!(
                " ({indexed_count} of {total_count} entities indexed — no indexable geo value in '{cols}'; expected {})",
                crate::geo::RECOGNIZED_GEO_SHAPES
            )
        } else if matches!(method_kind, IndexMethodKind::H3 { .. }) {
            format!(" ({indexed_count} of {total_count} entities indexed)")
        } else {
            format!(" ({indexed_count} entities indexed)")
        };
        ok_msg(
            raw_query,
            &format!(
                "{unique_str}index '{}' created on '{}' ({cols}) using {}{coverage}",
                query.name, query.table, query.method
            ),
            "create",
        )
    }
    pub(crate) fn apply_replicated_create_index(
        &self,
        spec: &ReplicatedIndexSpec,
    ) -> RedDBResult<()> {
        let method_kind = match spec.method.to_ascii_lowercase().as_str() {
            "hash" => IndexMethodKind::Hash,
            "btree" => IndexMethodKind::BTree,
            "bitmap" => IndexMethodKind::Bitmap,
            _ => return Ok(()),
        };
        let idx = &self.inner.index_store;
        let topology_lock = idx.collection_topology_lock(&spec.table);
        let _topology_guard = topology_lock.write();
        if let Some(existing) = idx
            .list_indices(&spec.table)
            .into_iter()
            .find(|i| i.name == spec.name)
        {
            if existing.columns == spec.columns
                && existing.method == method_kind
                && existing.unique == spec.unique
                && existing.predicate_sql() == spec.predicate_sql.as_deref()
            {
                return Ok(());
            }
            idx.drop_index(&spec.name, &spec.table);
            self.persist_runtime_index_drop(&spec.table, &spec.name)?;
        }
        let db = self.db();
        let store = db.store();
        let Some(manager) = store.get_collection(&spec.table) else {
            return Ok(());
        };
        let contract = db.collection_contract_arc(&spec.table);
        let compiled_predicate = match spec.predicate_sql.as_deref() {
            Some(sql) => Some(std::sync::Arc::new(
                super::partial_index::CompiledIndexPredicate::compile_from_sql(
                    sql,
                    &spec.table,
                    contract.as_deref(),
                )?,
            )),
            None => None,
        };
        let uses_paged = index_uses_paged_provider(&store, method_kind, &spec.columns);
        let mut entity_fields = Vec::new();
        if !uses_paged {
            visit_index_entities(&manager, manager.has_backing(), |e| {
                let fields = match &e.data {
                    EntityData::Row(row) => row
                        .iter_fields()
                        .map(|(k, v)| (k.to_string(), v.clone()))
                        .collect(),
                    _ => Vec::new(),
                };
                entity_fields.push((e.id, fields));
            })?;
        }
        idx.bind_uuid_columns(&spec.table, &db);
        self.snapshot_manager().index_built(&spec.table);
        if !uses_paged {
            idx.create_index_with_predicate(
                &spec.name,
                &spec.table,
                &spec.columns,
                method_kind,
                spec.unique,
                compiled_predicate.as_deref(),
                &entity_fields,
            )
            .map_err(RedDBError::Query)?;
        }
        self.persist_and_register_index(RegisteredIndex {
            name: spec.name.clone(),
            collection: spec.table.clone(),
            columns: spec.columns.clone(),
            method: method_kind,
            unique: spec.unique,
            predicate: compiled_predicate,
        })?;
        self.invalidate_plan_cache();
        self.invalidate_result_cache_process_only();
        Ok(())
    }
    fn drop_index_and_invalidate(&self, table: &str, name: &str) -> RedDBResult<()> {
        self.inner.index_store.drop_index(name, table);
        self.persist_runtime_index_drop(table, name)?;
        self.invalidate_plan_cache();
        self.invalidate_result_cache_process_only();
        self.schema_vocabulary_apply(DdlEvent::DropIndex {
            collection: table.to_string(),
            index: name.to_string(),
        });
        Ok(())
    }
    pub(crate) fn apply_replicated_drop_index(
        &self,
        spec: &ReplicatedIndexSpec,
    ) -> RedDBResult<()> {
        let topology_lock = self.inner.index_store.collection_topology_lock(&spec.table);
        let _topology_guard = topology_lock.write();
        self.drop_index_and_invalidate(&spec.table, &spec.name)
    }
    pub fn execute_drop_index(
        &self,
        raw_query: &str,
        query: &DropIndexQuery,
    ) -> RedDBResult<RuntimeQueryResult> {
        self.check_write(WriteKind::Drop)?;
        crate::bail_if!(
            self.current_xid().is_some(),
            RedDBError::invalid_op("DROP INDEX is not supported inside an explicit transaction")
        );
        self.check_legacy_uuid_writable(&query.table)?;
        let topology_lock = self
            .inner
            .index_store
            .collection_topology_lock(&query.table);
        let _topology_guard = topology_lock.write();
        if self.db().store().get_collection(&query.table).is_none() {
            return missing_collection_response(
                raw_query,
                &query.table,
                "table",
                "drop",
                query.if_exists,
            );
        }
        self.drop_index_and_invalidate(&query.table, &query.name)?;
        if self.primary_replication().is_some() {
            self.replicate_create_index(ReplicatedIndexSpec {
                name: query.name.clone(),
                table: query.table.clone(),
                method: "drop".into(),
                drop: true,
                ..Default::default()
            })?;
        }
        ok_msg(
            raw_query,
            &format!("index '{}' dropped from '{}'", query.name, query.table),
            "drop",
        )
    }
    pub(super) fn execute_drop_typed_collection(
        &self,
        raw_query: &str,
        name: &str,
        if_exists: bool,
        expected_model: CollectionModel,
        label: &str,
    ) -> RedDBResult<RuntimeQueryResult> {
        self.check_drop_target(name, false)?;
        let locks = self.locks_to_change(name);
        let _held = locks.lock();
        let db = self.db();
        self.check_destructive_ddl(name)?;
        if db.store().get_collection(name).is_none() {
            return missing_collection_response(raw_query, name, label, "drop", if_exists);
        }
        let actual = match db.collection_contract(name) {
            Some(c) => c.declared_model,
            None => polymorphic_resolver::resolve(name, &db)?,
        };
        polymorphic_resolver::ensure_model_match(expected_model, actual)?;
        if expected_model == CollectionModel::METRICS {
            self.clear_sealed_timeseries(name)?;
        }
        self.drop_collection_storage_locked(raw_query, name, label, false)
    }
    pub(super) fn removal_in_transaction(&self, expr: &QueryExpr) -> Option<RedDBError> {
        self.current_xid()?;
        let model = polymorphic_resolver::model_name;
        let refusal = |what: &str| {
            let stmt = format!("DROP {}", what.to_uppercase());
            Some(RedDBError::InvalidOperation(no_rollback(&stmt)))
        };
        let (what, collection) = match expr {
            QueryExpr::DropVcsRef(d) => return refusal(vcs_ref_label(d.kind)),
            QueryExpr::DropTable(d) => ("table", &d.name),
            QueryExpr::DropGraph(d) => ("graph", &d.name),
            QueryExpr::DropVector(d) => ("vector", &d.name),
            QueryExpr::DropDocument(d) => ("document", &d.name),
            QueryExpr::DropTimeSeries(d) => ("timeseries", &d.name),
            QueryExpr::DropQueue(d) => ("queue", &d.name),
            QueryExpr::DropKv(d) => (model(d.model), &d.name),
            QueryExpr::DropCollection(d) => (d.model.map_or("collection", model), &d.name),
            QueryExpr::AlterTable(a)
                if a.operations
                    .iter()
                    .any(|op| matches!(op, AlterOperation::DropColumn(_))) =>
            {
                ("column", &a.name)
            }
            _ => return None,
        };
        self.db().store().get_collection(collection)?;
        refusal(what)
    }
    pub fn execute_truncate(
        &self,
        raw_query: &str,
        query: &TruncateQuery,
    ) -> RedDBResult<RuntimeQueryResult> {
        self.check_write(WriteKind::Drop)?;
        self.check_legacy_uuid_writable(&query.name)?;
        crate::bail_if!(
            is_system_schema_name(&query.name),
            RedDBError::query("system schema is read-only")
        );
        let label = query
            .model
            .map(polymorphic_resolver::model_name)
            .unwrap_or("collection");
        if let Some(kind) = self.sketch_kind_for(&query.name) {
            crate::bail!(
                InvalidOperation,
                "'{}' is a '{}' sketch in red.sketches and does not support TRUNCATE",
                query.name,
                kind
            );
        }
        let db = self.db();
        if db.store().get_collection(&query.name).is_none() {
            return missing_collection_response(
                raw_query,
                &query.name,
                label,
                "truncate",
                query.if_exists,
            );
        }
        let actual = polymorphic_resolver::resolve(&query.name, &db)?;
        if let Some(expected) = query.model {
            polymorphic_resolver::ensure_model_match(expected, actual)?;
        }
        if actual == CollectionModel::Queue {
            let purge = QueueCommand::Purge {
                queue: query.name.clone(),
            };
            return super::queue_policies::as_server(|| {
                self.with_deferred_store_wal_if_transaction(|| {
                    self.execute_queue_command(raw_query, &purge)
                })
            });
        }
        crate::bail_if!(
            self.current_xid().is_some(),
            InvalidOperation,
            "{}, or use DELETE FROM {}",
            no_rollback("TRUNCATE"),
            query.name
        );
        let affected = if actual == CollectionModel::METRICS {
            self.with_locks_of(&query.name, || {
                self.check_destructive_ddl(&query.name)?;
                super::metrics_reset::truncate(&self.db(), Some(self), &query.name, None)
            })?
        } else {
            self.truncate_collection_entities(&query.name)?
        };
        if actual == CollectionModel::Stream {
            self.inner.stream_coordinator.drop_stream(&query.name);
        }
        crate::runtime::mutation::emit_truncate_event_for_collection(self, &query.name, affected)?;
        db.invalidate_vector_index(&query.name);
        self.clear_table_planner_stats(&query.name);
        self.invalidate_result_cache();
        ok_msg(
            raw_query,
            &format!(
                "{affected} entities truncated from {label} '{}'",
                query.name
            ),
            "truncate",
        )
    }
    pub(super) fn truncate_collection_entities(&self, name: &str) -> RedDBResult<u64> {
        let locks = self.locks_to_change(name);
        let _held = locks.lock();
        self.check_destructive_ddl(name)?;
        let _indexed_mutation = self.index_store_ref().begin_indexed_mutation(name);
        let store = self.db().store();
        let Some(manager) = store.get_collection(name) else {
            return Ok(0);
        };
        manager.note_truncation();
        let mut ids = Vec::new();
        let remove_idx = |id, fields: Vec<(String, Value)>| {
            self.inner
                .index_store
                .index_entity_delete(name, id, &fields)
                .map_err(RedDBError::Internal)
        };
        if let Some(rows) = manager.try_paged_physical_cursor()? {
            for row in rows {
                let entity = row?.0;
                remove_idx(entity.id, entity_index_fields(&entity.data))?;
                ids.push(entity.id);
            }
        } else {
            manager.for_each_entity(|e| {
                ids.push(e.id);
                true
            });
            for &id in &ids {
                if let Some(fields) = manager.get_with(id, |r| entity_index_fields(&r.data)) {
                    remove_idx(id, fields)?;
                }
            }
        }
        if ids.is_empty() {
            return Ok(0);
        }
        let deleted_ids = self.delete_all_rows(name, &ids)?;
        self.snapshot_manager().forget_closed(name);
        for id in &deleted_ids {
            store.context_index().remove_entity(*id);
        }
        Ok(deleted_ids.len() as u64)
    }
    fn drop_collection_storage_locked(
        &self,
        raw_query: &str,
        name: &str,
        label: &str,
        is_table: bool,
    ) -> RedDBResult<RuntimeQueryResult> {
        let db = self.db();
        let store = db.store();
        let idx = &self.inner.index_store;
        let final_count = store
            .get_collection(name)
            .map(|m| count_rows(&m))
            .unwrap_or(0);
        crate::runtime::mutation::emit_collection_dropped_event_for_collection(
            self,
            name,
            final_count,
        )?;
        self.publish_collection_drop(name)?;
        let was_hypertable = if is_table {
            self.clear_sealed_timeseries(name)?;
            db.hypertables().unregister(name).is_some()
        } else {
            false
        };
        for index in idx.list_indices(name) {
            idx.drop_index(&index.name, name);
        }
        if !is_table {
            idx.forget_incomplete_collection(name);
            self.snapshot_manager().forget_closed(name);
        }
        self.clear_dropped_rls_definitions(name)?;
        if is_table {
            self.remove_table_masking(name);
            if store.collection_async_window_ms(name).is_some() {
                store.set_collection_async_window_ms(name, None);
                let _ = try_set_cfg_null(&store, &format!("durability.collection.{name}"));
            }
        }
        if store
            .get_collection(name)
            .is_some_and(|m| m.has_observed_extra_row_fields() || m.has_backing())
        {
            let _ = store.try_set_storage_metadata_value(
                &format!("table_custom_fields.{name}"),
                Value::Null,
            );
        }
        store.drop_collection(name).map_err(RedDBError::internal)?;
        if !is_table {
            self.inner.reconciled_rollups.lock().remove(name);
        }
        self.forget_dropped_table_rls(name)?;
        db.invalidate_vector_index(name);
        db.clear_collection_default_ttl_ms(name);
        db.remove_collection_contract(name)
            .map_err(RedDBError::internal)?;
        if was_hypertable {
            db.persist_metadata().map_err(RedDBError::internal)?;
        }
        self.clear_table_planner_stats(name);
        self.invalidate_result_cache();
        if let Some(auth) = self.inner.auth_store.read().clone() {
            auth.invalidate_visible_collections_cache();
        }
        self.schema_vocabulary_apply(DdlEvent::DropCollection {
            collection: name.to_string(),
        });
        ok_msg(raw_query, &format!("{label} '{name}' dropped"), "drop")
    }
}

pub(crate) fn is_system_schema_name(name: &str) -> bool {
    let lower = name.trim().to_ascii_lowercase();
    let name = reddb_engine::storage::system_collection_names::canonical_or_self(&lower);
    name == "red"
        || name.starts_with("red.")
        || name.starts_with("__red_schema_")
        || crate::runtime::impl_kv::is_retired_config_alias(name)
}

fn count_rows(manager: &SegmentManager) -> u64 {
    let mut rows = 0;
    manager.for_each_entity(|_| {
        rows += 1;
        true
    });
    rows
}

fn entity_index_fields(data: &EntityData) -> Vec<(String, Value)> {
    match data {
        EntityData::Row(row) => row
            .iter_fields()
            .map(|(k, v)| (k.to_string(), v.clone()))
            .collect(),
        EntityData::Node(node) => node
            .properties
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect(),
        _ => Vec::new(),
    }
}

fn validate_ai_policy_modalities(policy: &crate::catalog::AiPolicy) -> RedDBResult<()> {
    #[cfg(feature = "ai")]
    {
        use crate::runtime::ai::provider_capabilities::{Modality, Registry};
        let registry = Registry::new();
        let check = |p: &str, m: &str, mod_: Modality| {
            registry
                .validate_policy_modality(p, m, mod_)
                .map_err(RedDBError::query)
        };
        if let Some(e) = &policy.embed {
            check(&e.provider, &e.model, Modality::Embed)?;
        }
        if let Some(m) = &policy.moderate {
            check(&m.provider, &m.model, Modality::Moderate)?;
        }
        if let Some(v) = &policy.vision {
            check(&v.provider, &v.model, Modality::Vision)?;
        }
        Ok(())
    }
    #[cfg(not(feature = "ai"))]
    {
        if policy.embed.is_some() || policy.moderate.is_some() || policy.vision.is_some() {
            return Err(RedDBError::query(
                "AI collection policies require RedDB built with the `ai` feature",
            ));
        }
        Ok(())
    }
}

fn collection_contract_from_create_table(
    query: &CreateTableQuery,
) -> RedDBResult<CollectionContract> {
    reddb_engine::catalog::ddl::collection_contract_from_create_table(query, current_unix_ms())
        .map_err(RedDBError::Query)
}

fn new_collection_contract(
    name: String,
    declared_model: CollectionModel,
    schema_mode: SchemaMode,
    origin: ContractOrigin,
    version: u32,
) -> CollectionContract {
    let now = current_unix_ms();
    CollectionContract {
        name,
        declared_model,
        schema_mode,
        origin,
        version,
        created_at_unix_ms: now,
        updated_at_unix_ms: now,
        vector_index_strategy: VectorIndexStrategy::Standard,
        ..Default::default()
    }
}

fn default_collection_contract_for_existing_table(name: &str) -> CollectionContract {
    let mut c = new_collection_contract(
        name.to_string(),
        CollectionModel::TABLE,
        SchemaMode::SemiStructured,
        ContractOrigin::Explicit,
        0,
    );
    c.table_def = Some(reddb_types::TableDef::new(name.to_string()));
    c
}

fn keyed_collection_contract(
    name: &str,
    model: CollectionModel,
    analytics_config: Vec<AnalyticsViewDescriptor>,
) -> CollectionContract {
    let is_stream = model == CollectionModel::Stream;
    let mut c = new_collection_contract(
        name.to_string(),
        model,
        SchemaMode::Dynamic,
        ContractOrigin::Explicit,
        1,
    );
    c.timestamps_enabled = is_stream;
    c.append_only = is_stream;
    c.analytics_config = analytics_config;
    c.stream_config = is_stream.then(StreamConfig::default);
    c
}

fn metrics_collection_contract(query: &CreateTableQuery) -> CollectionContract {
    let mut c = new_collection_contract(
        query.name.clone(),
        CollectionModel::METRICS,
        SchemaMode::SemiStructured,
        ContractOrigin::Explicit,
        1,
    );
    c.default_ttl_ms = query.default_ttl_ms;
    c.metrics_raw_retention_ms = query.default_ttl_ms;
    c.metrics_rollup_policies = query.metrics_rollup_policies.clone();
    c.metrics_tenant_identity = Some(
        query
            .tenant_by
            .clone()
            .unwrap_or_else(|| "current_tenant".into()),
    );
    c.metrics_namespace = Some("default".into());
    c.append_only = true;
    c
}

fn vector_collection_contract(query: &CreateVectorQuery) -> CollectionContract {
    let mut c = new_collection_contract(
        query.name.clone(),
        CollectionModel::Vector,
        SchemaMode::Dynamic,
        ContractOrigin::Explicit,
        1,
    );
    c.vector_dimension = Some(query.dimension);
    c.vector_metric = Some(query.metric);
    c.vector_index_strategy = VectorIndexStrategy::Turbo;
    c
}

fn no_rollback(statement: &str) -> String {
    format!(
        "{statement} is not supported inside an explicit transaction, because a ROLLBACK can't \
         undo it. Run it outside the transaction"
    )
}

fn col_constraint(prefix: &str, column: &str, kind: ConstraintType) -> reddb_types::Constraint {
    reddb_types::Constraint::new(format!("{prefix}_{column}"), kind)
        .on_columns(vec![column.to_string()])
}

fn declared_col_mut<'a>(
    c: &'a mut CollectionContract,
    name: &str,
) -> Option<&'a mut DeclaredColumnContract> {
    c.declared_columns.iter_mut().find(|d| d.name == name)
}

fn table_col_mut<'a>(
    c: &'a mut CollectionContract,
    name: &str,
) -> Option<&'a mut reddb_types::ColumnDef> {
    c.table_def
        .as_mut()
        .and_then(|td| td.columns.iter_mut().find(|col| col.name == name))
}

fn apply_alter_operations_to_contract(
    contract: &mut CollectionContract,
    operations: &[AlterOperation],
) {
    use AlterOperation as Op;
    if contract.table_def.is_none() {
        contract.table_def = Some(reddb_types::TableDef::new(contract.name.clone()));
    }
    for op in operations {
        match op {
            Op::SetDescription {
                column: Some(name),
                description,
            } => {
                if let Some(d) = declared_col_mut(contract, name) {
                    d.description = Some(description.clone());
                    d.description_generated = false;
                }
            }
            Op::SetDescription {
                column: None,
                description,
            } => {
                contract.description = Some(description.clone());
                contract.description_generated = false;
            }
            Op::SetColumnNotNull { column, not_null } => {
                if let Some(d) = declared_col_mut(contract, column) {
                    d.not_null = *not_null;
                }
                if let Some(td) = contract.table_def.as_mut() {
                    if let Some(c) = td.columns.iter_mut().find(|c| c.name == *column) {
                        c.nullable = !*not_null;
                    }
                    let is_target = |c: &reddb_types::Constraint| {
                        c.constraint_type == ConstraintType::NotNull
                            && c.columns.len() == 1
                            && c.columns[0] == *column
                    };
                    if *not_null {
                        if !td.constraints.iter().any(is_target) {
                            td.constraints.push(col_constraint(
                                "not_null",
                                column,
                                ConstraintType::NotNull,
                            ));
                        }
                    } else {
                        td.constraints.retain(|c| !is_target(c));
                    }
                }
            }
            Op::SetColumnDefault {
                column,
                default,
                default_current_timestamp,
            } => {
                if let Some(d) = declared_col_mut(contract, column) {
                    d.default = Some(default.clone());
                }
                if let Some(c) = table_col_mut(contract, column) {
                    c.default = Some(default.as_bytes().to_vec());
                    if *default_current_timestamp {
                        c.metadata
                            .insert("default_expression".into(), "CURRENT_TIMESTAMP".into());
                    } else {
                        c.metadata.remove("default_expression");
                    }
                }
            }
            Op::DropColumnDefault { column } => {
                if let Some(d) = declared_col_mut(contract, column) {
                    d.default = None;
                }
                if let Some(c) = table_col_mut(contract, column) {
                    c.default = None;
                    c.metadata.remove("default_expression");
                }
            }
            Op::SetColumnMasking { column, masking } => {
                if let Some(d) = declared_col_mut(contract, column) {
                    d.masking = Some(masking.clone());
                }
            }
            Op::DropColumnMasking { column } => {
                if let Some(d) = declared_col_mut(contract, column) {
                    d.masking = None;
                }
            }
            Op::AddColumn(column) => {
                if !contract
                    .declared_columns
                    .iter()
                    .any(|e| e.name == column.name)
                {
                    contract
                        .declared_columns
                        .push(declared_column_contract_from_ddl(column));
                }
                if let Some(td) = contract.table_def.as_mut() {
                    if td.get_column(&column.name).is_none() {
                        if let Ok(column_def) =
                            reddb_engine::catalog::ddl::column_def_from_ddl(column)
                        {
                            if column.primary_key {
                                td.primary_key.push(column.name.clone());
                            }
                            for (enabled, prefix, kind) in [
                                (column.primary_key, "pk", ConstraintType::PrimaryKey),
                                (column.unique, "uniq", ConstraintType::Unique),
                                (column.not_null, "not_null", ConstraintType::NotNull),
                            ] {
                                if enabled {
                                    td.constraints
                                        .push(col_constraint(prefix, &column.name, kind));
                                }
                            }
                            td.columns.push(column_def);
                        }
                    }
                }
            }
            Op::DropColumn(name) => {
                contract.declared_columns.retain(|c| c.name != *name);
                if let Some(td) = contract.table_def.as_mut() {
                    if let Some(index) = td.column_index(name) {
                        td.columns.remove(index);
                    }
                    td.primary_key.retain(|c| c != name);
                    td.constraints
                        .retain(|c| !c.columns.iter().any(|col| col == name));
                    td.indexes
                        .retain(|i| !i.columns.iter().any(|col| col == name));
                }
            }
            Op::RenameColumn { from, to } => {
                if contract.declared_columns.iter().any(|c| c.name == *to) {
                    continue;
                }
                if let Some(col) = declared_col_mut(contract, from) {
                    col.name = to.clone();
                }
                if let Some(td) = contract.table_def.as_mut() {
                    let rename = |cols: &mut [String]| {
                        for col in cols {
                            if col == from {
                                *col = to.clone();
                            }
                        }
                    };
                    if let Some(col) = td.columns.iter_mut().find(|c| c.name == *from) {
                        col.name = to.clone();
                    }
                    rename(&mut td.primary_key);
                    for c in &mut td.constraints {
                        rename(&mut c.columns);
                        if let Some(rc) = c.ref_columns.as_mut() {
                            rename(rc);
                        }
                    }
                    for i in &mut td.indexes {
                        rename(&mut i.columns);
                    }
                }
            }
            Op::SetAppendOnly(on) => {
                if contract.declared_model != CollectionModel::Stream {
                    contract.append_only = *on;
                }
            }
            Op::SetSchemaMode(mode) => contract.schema_mode = *mode,
            Op::EnableEvents(desc)
            | Op::AddSubscription {
                descriptor: desc, ..
            } => {
                let mut sub = desc.clone();
                sub.source = contract.name.clone();
                sub.enabled = true;
                let existing = match op {
                    Op::AddSubscription { name, .. } => {
                        sub.name = name.clone();
                        contract.subscriptions.iter_mut().find(|s| s.name == *name)
                    }
                    _ => contract
                        .subscriptions
                        .iter_mut()
                        .find(|e| e.target_queue == sub.target_queue),
                };
                if let Some(slot) = existing {
                    *slot = sub;
                } else {
                    contract.subscriptions.push(sub);
                }
            }
            Op::DisableEvents => {
                for sub in &mut contract.subscriptions {
                    sub.enabled = false;
                }
            }
            Op::DropSubscription { name } => contract.subscriptions.retain(|s| s.name != *name),
            Op::SetRetention {
                duration_ms,
                column,
            } => {
                contract.retention_duration_ms = Some(*duration_ms);
                if let Some(col) = column {
                    contract.retention_column = Some(col.clone());
                }
            }
            Op::UnsetRetention => {
                contract.retention_duration_ms = None;
                contract.retention_column = None;
            }
            Op::AddAnalytics(views) => {
                for view in views {
                    if !contract
                        .analytics_config
                        .iter()
                        .any(|e| e.output == view.output)
                    {
                        contract.analytics_config.push(view.clone());
                    }
                }
            }
            Op::DropAnalytics(output) => contract.analytics_config.retain(|v| v.output != *output),
            Op::AttachPartition { .. }
            | Op::DetachPartition { .. }
            | Op::EnableRowLevelSecurity
            | Op::DisableRowLevelSecurity
            | Op::EnableTenancy { .. }
            | Op::DisableTenancy
            | Op::SetVersioned(_)
            | Op::AddSigner { .. }
            | Op::RevokeSigner { .. }
            | Op::SetPlacement { .. } => {}
        }
    }
}

fn validate_create_table_placement(query: &CreateTableQuery) -> RedDBResult<()> {
    if let Some(placement) = query.placement.as_ref() {
        if placement
            .colocate_with
            .as_deref()
            .is_some_and(|target| target.trim().eq_ignore_ascii_case(&query.name))
        {
            crate::bail!(
                Query,
                "table '{}' cannot specify COLOCATE_WITH itself",
                query.name
            );
        }
        #[cfg(all(feature = "server", not(target_family = "wasm")))]
        crate::cluster::placement_ddl::compile_table_placement_policy(placement)
            .map_err(RedDBError::query)?;
        #[cfg(any(not(feature = "server"), target_family = "wasm"))]
        if !placement.is_empty() {
            crate::bail!(
                Query,
                "table placement policies require RedDB built with the `server` feature"
            );
        }
    }
    #[cfg(all(feature = "server", not(target_family = "wasm")))]
    if let Some(partition_spec) = query.partition_by.as_ref() {
        let compiled = crate::cluster::placement_ddl::compile_partition_definitions(partition_spec)
            .map_err(RedDBError::query)?;
        if let Some(table_placement) = query
            .placement
            .as_ref()
            .filter(|_| !compiled.partition_layers.is_empty())
        {
            let mut check_store = crate::cluster::placement_policy::PlacementPolicyStore::new();
            let mut table_only = table_placement.clone();
            table_only.colocate_with = None;
            if !table_only.is_empty() {
                crate::cluster::placement_ddl::apply_set_placement_to_store(
                    &mut check_store,
                    "default",
                    &query.name,
                    None,
                    &table_only,
                )
                .map_err(RedDBError::query)?;
            }
            for def in &partition_spec.list_partitions {
                if let Some(part_placement) = def.placement.as_ref() {
                    crate::cluster::placement_ddl::apply_set_placement_to_store(
                        &mut check_store,
                        "default",
                        &query.name,
                        Some(&def.name),
                        part_placement,
                    )
                    .map_err(RedDBError::query)?;
                }
            }
        }
    }
    #[cfg(any(not(feature = "server"), target_family = "wasm"))]
    if let Some(partition_spec) = query.partition_by.as_ref() {
        if partition_spec
            .list_partitions
            .iter()
            .any(|def| def.placement.as_ref().is_some_and(|p| !p.is_empty()))
        {
            crate::bail!(
                Query,
                "partition placement policies require RedDB built with the `server` feature"
            );
        }
    }
    Ok(())
}

pub(crate) fn retention_timestamp_column_exists(contract: &CollectionContract) -> bool {
    contract.timestamps_enabled
        || matches!(
            contract.declared_model,
            CollectionModel::TIME_SERIES | CollectionModel::METRICS
        )
        || contract.declared_columns.iter().any(|c| {
            matches!(
                c.data_type.to_ascii_uppercase().as_str(),
                "TIMESTAMP" | "TIMESTAMPMS" | "TIMESTAMP_MS" | "DATETIME" | "DATE"
            )
        })
}

fn validate_event_subscriptions(
    runtime: &RedDBRuntime,
    source: &str,
    subscriptions: &[SubscriptionDescriptor],
) -> RedDBResult<()> {
    for subscription in subscriptions.iter().filter(|s| s.enabled) {
        crate::bail_if!(
            subscription.all_tenants && crate::runtime::impl_core::current_tenant().is_some(),
            RedDBError::query(
                "cross-tenant subscription requires cluster-admin capability (events:cluster_subscribe)"
            )
        );
        validate_subscription_auth(runtime, source, subscription)?;
        if let Some(filter) = &subscription.where_filter {
            super::event_filter::event_filter(&runtime.db(), source, filter)?;
        }
        crate::bail_if!(
            subscription.target_queue == source
                || subscription_would_create_cycle(
                    &runtime.db(),
                    source,
                    &subscription.target_queue,
                ),
            RedDBError::query("subscription would create cycle")
        );
        audit_subscription_redact_gap(runtime, source, subscription);
    }
    Ok(())
}

fn validate_subscription_auth(
    runtime: &RedDBRuntime,
    source: &str,
    subscription: &SubscriptionDescriptor,
) -> RedDBResult<()> {
    let Some(auth_store) = runtime.inner.auth_store.read().clone() else {
        return Ok(());
    };
    let Some((username, role)) = crate::runtime::impl_core::current_auth_identity() else {
        return Ok(());
    };
    let tenant = crate::runtime::impl_core::current_tenant();
    let principal = crate::runtime::execution_context::caller_account(&username);
    if auth_store.iam_authorization_enabled() {
        let ctx = crate::runtime::authz::policy_columns::runtime_iam_context(
            role,
            &principal,
            tenant.as_deref(),
        );
        let target_kind = match subscription.target_kind {
            SubscriptionTargetKind::Queue => "queue",
            SubscriptionTargetKind::Stream => "stream",
        };
        for (kind, name, action) in [
            ("table", source, "select"),
            (target_kind, subscription.target_queue.as_str(), "write"),
        ] {
            let mut resource = ResourceRef::new(kind, name);
            if let Some(t) = tenant.as_deref() {
                resource = resource.with_tenant(t.to_string());
            }
            crate::bail_if!(
                !auth_store.check_policy_authz_with_role(&principal, action, &resource, &ctx, role),
                Query,
                "permission denied: principal=`{principal}` action=`{action}` resource=`{}:{}` denied by IAM policy",
                resource.kind,
                resource.name
            );
        }
        return Ok(());
    }
    let ctx = crate::auth::privileges::AuthzContext::of(&principal, role);
    for (action, target) in [
        (Action::Select, source),
        (Action::Insert, subscription.target_queue.as_str()),
    ] {
        auth_store
            .check_grant(&ctx, action, &Resource::table_from_name(target))
            .map_err(|err| crate::err!(Query, "permission denied: {err}"))?;
    }
    Ok(())
}

fn audit_subscription_redact_gap(
    runtime: &RedDBRuntime,
    source: &str,
    subscription: &SubscriptionDescriptor,
) {
    let Some(auth_store) = runtime
        .inner
        .auth_store
        .read()
        .clone()
        .filter(|s| s.iam_authorization_enabled())
    else {
        return;
    };
    let Some((username, role)) = crate::runtime::impl_core::current_auth_identity() else {
        return;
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
            "subscription:{source}->{}",
            subscription.target_queue
        ))
        .outcome(Outcome::Success);
    for (k, v) in [
        ("source", source),
        ("target_queue", subscription.target_queue.as_str()),
        ("subscription", subscription.name.as_str()),
        ("columns", columns.as_str()),
        ("role", role.as_str()),
    ] {
        event = event.field(AuditFieldEscaper::field(k, v));
    }
    if let Some(t) = tenant {
        event = event.tenant(t);
    }
    runtime.inner.audit_log.record_event(event.build());
}

fn subscription_redact_gap_columns(
    auth_store: &crate::auth::store::AuthStore,
    principal: &crate::auth::UserId,
    source: &str,
    subscription: &SubscriptionDescriptor,
) -> BTreeSet<String> {
    let redacted: HashSet<String> = subscription
        .redact_fields
        .iter()
        .map(|f| f.to_ascii_lowercase())
        .collect();
    let src_lo = source.to_ascii_lowercase();
    let matches_select = |p: &ActionPattern| match p {
        ActionPattern::Wildcard => true,
        ActionPattern::Exact(a) => a == "select",
        ActionPattern::Prefix(pfx) => {
            "select".len() > pfx.len() + 1
                && "select".starts_with(pfx)
                && "select".as_bytes()[pfx.len()] == b':'
        }
    };
    auth_store
        .effective_policies(principal)
        .iter()
        .flat_map(|p| &p.statements)
        .filter(|s| {
            s.effect == crate::auth::policies::Effect::Deny && s.actions.iter().any(matches_select)
        })
        .flat_map(|s| &s.resources)
        .filter_map(|r| match r {
            ResourcePattern::Exact { kind, name } if kind == "column" => {
                let col = crate::auth::ColumnRef::parse_resource_name(name).ok()?;
                (col.table_resource_name() == source).then_some(col.column)
            }
            _ => None,
        })
        .filter(|col| {
            let lo = col.to_ascii_lowercase();
            !redacted.contains("*")
                && !redacted.contains(&lo)
                && !redacted.contains(&format!("{src_lo}.{lo}"))
        })
        .collect()
}

fn subscription_would_create_cycle(db: &RedDB, source: &str, target: &str) -> bool {
    let mut graph: HashMap<String, Vec<String>> = HashMap::new();
    for contract in db.collection_contracts() {
        for sub in contract.subscriptions.into_iter().filter(|s| s.enabled) {
            graph.entry(sub.source).or_default().push(sub.target_queue);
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
    subscription: &SubscriptionDescriptor,
) -> RedDBResult<()> {
    match subscription.target_kind {
        SubscriptionTargetKind::Queue => {
            ensure_event_target_queue(runtime, &subscription.target_queue)
        }
        SubscriptionTargetKind::Stream => {
            ensure_event_target_stream(runtime, &subscription.target_queue)
        }
    }
}

fn ensure_event_target_stream(runtime: &RedDBRuntime, stream: &str) -> RedDBResult<()> {
    let db = runtime.db();
    let store = db.store();
    if store.get_collection(stream).is_some() {
        if let Some(contract) = db.collection_contract_arc(stream) {
            crate::bail_if!(
                contract.declared_model != CollectionModel::Stream,
                Query,
                "event subscription target '{stream}' exists with model '{}', expected 'stream'",
                contract.declared_model.core_name()
            );
        }
        return Ok(());
    }
    if !polymorphic_resolver::create_if_missing(&db, stream, CollectionModel::Stream)? {
        return Ok(());
    }
    crate::runtime::stream_storage_index::prepare_stream_store(store.as_ref(), stream)?;
    let mut contract = crate::runtime::impl_stream::stream_collection_contract(
        stream,
        None,
        None,
        StreamConfig::default(),
    );
    contract.origin = ContractOrigin::Implicit;
    db.save_collection_contract(contract)
        .map(|_| ())
        .map_err(RedDBError::internal)
}

fn ensure_event_target_queue(runtime: &RedDBRuntime, queue: &str) -> RedDBResult<()> {
    let db = runtime.db();
    let store = db.store();
    if store.get_collection(queue).is_some()
        || !polymorphic_resolver::create_if_missing(&db, queue, CollectionModel::Queue)?
    {
        return Ok(());
    }
    crate::runtime::queue_storage_index::prepare_queue(runtime, queue)?;
    let mut c = new_collection_contract(
        queue.to_string(),
        CollectionModel::Queue,
        SchemaMode::Dynamic,
        ContractOrigin::Implicit,
        1,
    );
    c.append_only = true;
    db.save_collection_contract(c)
        .map_err(RedDBError::internal)?;
    set_cfg_str(&store, &format!("queue.{queue}.mode"), "fanout");
    Ok(())
}

fn current_unix_ms() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
}

#[cfg(test)]
mod tests {
    use super::index_store::{IndexMethodKind, MutationTestPhase, RegisteredIndex};
    use crate::api::RedDBError;
    use crate::auth::policies::{ActionPattern, Effect, Policy, ResourcePattern, Statement};
    use crate::auth::store::{AuthStore, PrincipalRef};
    use crate::auth::{AuthConfig, Role, UserId};
    use crate::catalog::{CollectionModel, SchemaMode};
    use crate::physical::CollectionContract;
    use crate::replication::logical::ReplicatedIndexSpec;
    use crate::runtime::impl_core::{clear_current_auth_identity, set_current_auth_identity};
    use crate::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
    use crate::{RedDBOptions, RedDBResult, RedDBRuntime, RuntimeQueryResult};
    use reddb_types::Value;
    use std::path::{Path, PathBuf};
    use std::sync::Arc;
    fn vi(n: i64) -> Value {
        Value::Integer(n)
    }
    fn vt(s: &str) -> Value {
        Value::text(s)
    }
    trait DdlRt {
        fn n(&self, sql: &str) -> usize;
        fn val(&self, sql: &str, col: &str) -> Option<Value>;
        fn err_has(&self, sql: &str, needle: &str);
        fn is_err(&self, sql: &str) -> bool;
        fn coll(&self, name: &str) -> CollectionContract;
        fn find_idx(&self, coll: &str, name: &str) -> Option<RegisteredIndex>;
        fn has_idx(&self, coll: &str, name: &str) -> bool;
        fn on(&self, conn: u64, sql: &str) -> RedDBResult<RuntimeQueryResult>;
        fn in_tx_rb<T>(&self, conn: u64, f: impl FnOnce() -> T) -> T;
        fn cold_empty(&self, tables: &[&str]);
    }
    impl DdlRt for RedDBRuntime {
        fn n(&self, sql: &str) -> usize {
            self.rows(sql).len()
        }
        fn val(&self, sql: &str, col: &str) -> Option<Value> {
            self.rows(sql)[0].get(col).cloned()
        }
        fn err_has(&self, sql: &str, needle: &str) {
            assert!(self.exec_err(sql).to_string().contains(needle));
        }
        fn is_err(&self, sql: &str) -> bool {
            self.execute_query(sql).is_err()
        }
        fn coll(&self, name: &str) -> CollectionContract {
            self.db().collection_contract(name).unwrap()
        }
        fn find_idx(&self, coll: &str, name: &str) -> Option<RegisteredIndex> {
            self.index_store_ref()
                .list_indices(coll)
                .into_iter()
                .find(|i| i.name == name)
        }
        fn has_idx(&self, coll: &str, name: &str) -> bool {
            self.find_idx(coll, name).is_some()
        }
        fn on(&self, conn: u64, sql: &str) -> RedDBResult<RuntimeQueryResult> {
            set_current_connection_id(conn);
            let res = self.execute_query(sql);
            clear_current_connection_id();
            res
        }
        fn in_tx_rb<T>(&self, conn: u64, f: impl FnOnce() -> T) -> T {
            set_current_connection_id(conn);
            self.exec("BEGIN");
            let out = f();
            self.exec("ROLLBACK");
            clear_current_connection_id();
            out
        }
        fn cold_empty(&self, tables: &[&str]) {
            let store = self.db().store();
            for t in tables {
                let mgr = store.get_collection(t).unwrap();
                assert!(mgr.has_backing() && mgr.query_all(|_| true).is_empty());
            }
        }
    }
    fn open_bounded(path: &Path, mb: u64) -> RedDBRuntime {
        let opts = RedDBOptions::persistent(path)
            .with_memory_budget(mb * 1024 * 1024)
            .with_bounded_disk_residency(true);
        RedDBRuntime::with_options(opts).unwrap()
    }
    fn open_primary(path: &Path) -> RedDBRuntime {
        let cfg = crate::replication::ReplicationConfig::primary();
        RedDBRuntime::with_options(RedDBOptions::persistent(path).with_replication(cfg)).unwrap()
    }
    fn open_replica(path: &Path) -> RedDBRuntime {
        RedDBRuntime::with_options(RedDBOptions::persistent(path)).unwrap()
    }
    fn make_allow_policy(id: &str, action: &str, collection: Option<&str>) -> Policy {
        let res = match collection {
            Some(c) => ResourcePattern::Exact {
                kind: "collection".into(),
                name: c.into(),
            },
            None => ResourcePattern::Wildcard,
        };
        Policy {
            id: id.into(),
            version: 1,
            tenant: None,
            created_at: 0,
            updated_at: 0,
            statements: vec![Statement {
                sid: None,
                effect: Effect::Allow,
                actions: vec![ActionPattern::Exact(action.into())],
                resources: vec![res],
                condition: None,
            }],
        }
    }
    fn with_iam_user<T>(
        rt: &RedDBRuntime,
        user: &str,
        policy: Policy,
        policy_only: bool,
        f: impl FnOnce() -> T,
    ) -> T {
        let store = Arc::new(AuthStore::new(AuthConfig::default()));
        if policy_only {
            store.set_enforcement_mode(
                crate::auth::enforcement_mode::PolicyEnforcementMode::PolicyOnly,
            );
        }
        *rt.inner.auth_store.write() = Some(store.clone());
        rt.inner
            .auth_store_present
            .store(true, std::sync::atomic::Ordering::Release);
        let id = policy.id.clone();
        store.put_policy_internal(policy).unwrap();
        store
            .attach_policy(PrincipalRef::User(UserId::from_parts(None, user)), &id)
            .unwrap();
        set_current_auth_identity(user.into(), Role::Write);
        let out = f();
        clear_current_auth_identity();
        out
    }
    fn queue_payloads(rt: &RedDBRuntime, queue: &str) -> Vec<crate::json::Value> {
        rt.rows(&format!("QUEUE PEEK {queue} 100"))
            .iter()
            .map(|r| match r.get("payload").unwrap() {
                Value::Json(b) => crate::json::from_slice(b).unwrap(),
                other => panic!("{other:?}"),
            })
            .collect()
    }
    fn assert_collection_event(
        rt: &RedDBRuntime,
        queue: &str,
        op: &str,
        col: &str,
        cnt_key: &str,
        cnt: u64,
    ) {
        let events = queue_payloads(rt, queue);
        assert_eq!(events.len(), 1);
        let ev = events[0].as_object().unwrap();
        assert_eq!(ev.get("op").and_then(crate::json::Value::as_str), Some(op));
        assert_eq!(
            ev.get("collection").and_then(crate::json::Value::as_str),
            Some(col)
        );
        assert_eq!(
            ev.get(cnt_key).and_then(crate::json::Value::as_u64),
            Some(cnt)
        );
        assert!(ev.get("ts").and_then(crate::json::Value::as_u64).is_some());
        assert!(ev.get("lsn").and_then(crate::json::Value::as_u64).is_some());
        assert!(ev
            .get("event_id")
            .and_then(crate::json::Value::as_str)
            .is_some_and(|s| !s.is_empty()));
    }
    fn assert_show_create_mode(
        rt: &RedDBRuntime,
        table: &str,
        mode: SchemaMode,
        check: impl FnOnce(&str) -> bool,
    ) {
        assert_eq!(rt.coll(table).schema_mode, mode);
        let Some(Value::Text(ddl)) = rt.val(&format!("SHOW CREATE TABLE {table}"), "ddl") else {
            panic!()
        };
        let stmt = ddl.split(';').next().unwrap().trim();
        assert!(check(stmt));
        let parsed = reddb_rql::parser::parse(stmt).unwrap();
        assert!(
            matches!(parsed.query, reddb_rql::ast::QueryExpr::CreateTable(t) if t.schema_mode == Some(mode))
        );
    }
    fn assert_single_event_op(
        rt: &RedDBRuntime,
        queue: &str,
        expected_op: &str,
    ) -> crate::json::Value {
        let events = queue_payloads(rt, queue);
        assert_eq!(events.len(), 1);
        assert_eq!(
            events[0]
                .as_object()
                .unwrap()
                .get("op")
                .and_then(crate::json::Value::as_str),
            Some(expected_op)
        );
        events.into_iter().next().unwrap()
    }
    fn assert_turbo_collection(rt: &RedDBRuntime, name: &str, expected: bool) {
        let db = rt.db();
        assert_eq!(
            crate::runtime::vector_turbo_kind::is_turbo_for_db(&db, name),
            expected
        );
        if expected {
            assert!(!crate::runtime::vector_turbo_kind::is_turbo(
                &db.store(),
                name
            ));
        }
        assert_eq!(db.turbo_state(name).is_some(), expected);
    }
    #[test]
    fn a_unique_index_is_refused_over_duplicates_that_are_only_on_disk() {
        let dir = tempfile::tempdir().unwrap();
        let rt = open_bounded(&dir.path().join("unique.rdb"), 32);
        rt.exec("CREATE TABLE duplicated (id TEXT, holder TEXT)");
        rt.exec("CREATE TABLE clean (id TEXT, holder TEXT)");
        rt.exec(
            "INSERT INTO duplicated (id, holder) VALUES ('a', 'one'), ('a', 'two'), ('b', 'three')",
        );
        rt.exec("INSERT INTO clean (id, holder) VALUES ('a', 'one'), ('b', 'two')");
        rt.db().store().persist().unwrap();
        rt.cold_empty(&["duplicated", "clean"]);
        rt.err_has(
            "CREATE UNIQUE INDEX idx_duplicated_id ON duplicated (id)",
            "share the same (id) key",
        );
        rt.exec("CREATE UNIQUE INDEX idx_clean_id ON clean (id)");
        rt.err_has(
            "INSERT INTO clean (id, holder) VALUES ('a', 'again')",
            "idx_clean_id",
        );
    }
    #[test]
    fn truncate_in_a_transaction_is_refused_and_keeps_the_rows() {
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
            let rt = RedDBRuntime::mem();
            let found = |sql: &str| rt.on(2, sql).expect(sql).result.records.len();
            for sql in fill {
                rt.on(2, sql).expect(sql);
            }
            let trunc = format!("TRUNCATE {kind} t");
            for steps in [
                &[trunc.as_str(), "ROLLBACK"][..],
                &["SAVEPOINT s", &trunc, "ROLLBACK TO SAVEPOINT s", "COMMIT"],
            ] {
                rt.on(1, "BEGIN").unwrap();
                for sql in steps {
                    let res = rt.on(1, sql);
                    if *sql == trunc && kind != "QUEUE" {
                        let e = res.expect_err(sql).to_string();
                        assert!(
                            e.contains("inside an explicit transaction")
                                && e.contains("DELETE FROM t")
                        );
                    } else {
                        res.expect(sql);
                    }
                }
                assert_eq!((found(read), found("QUEUE PEEK sent 10")), (2, 0));
            }
            rt.on(1, &trunc).unwrap();
            assert_eq!(found(read), 0);
        }
    }
    #[test]
    fn drop_in_a_transaction_is_refused_and_keeps_the_values() {
        let rt = RedDBRuntime::mem();
        let cases: &[(&[&str], &str, &[&str])] = &[
            (
                &[
                    "CREATE TABLE t (id INT, n INT)",
                    "INSERT INTO t (id, n) VALUES (1, 7)",
                ],
                "SELECT n FROM t WHERE n = 7",
                &[
                    "ALTER TABLE t DROP COLUMN n",
                    "ALTER TABLE t ADD COLUMN m INT, DROP COLUMN n",
                    "DROP COLLECTION t",
                    "DROP TABLE IF EXISTS t",
                    "DROP TABLE t",
                ],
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
        ];
        for &(fill, read, drops) in cases {
            for sql in fill {
                rt.on(2, sql).expect(sql);
            }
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
                        let res = rt.on(1, sql);
                        if *sql == drop {
                            let err = res.expect_err(sql).to_string();
                            assert!(err.contains("outside the transaction"));
                            let parsed = reddb_rql::parser::parse(sql).expect(sql).query;
                            set_current_connection_id(1);
                            let prep = rt.execute_prepared_query(sql, parsed);
                            clear_current_connection_id();
                            let prep = prep.expect_err(sql).to_string();
                            assert!(prep == err || prep.contains("execution does not support"));
                        } else {
                            res.expect(sql);
                        }
                    }
                    assert_eq!(rt.on(2, read).expect(read).result.records.len(), 1);
                }
            }
            let last = drops.last().unwrap();
            rt.on(1, last).expect(last);
            assert!(rt.on(2, read).is_err());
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
            rt.on(1, sql).expect(sql);
        }
        for sql in ["DROP BRANCH 'side'", "DROP TAG 'first'"] {
            assert!(rt
                .on(1, sql)
                .expect_err(sql)
                .to_string()
                .contains("outside the transaction"));
        }
        for sql in [
            "ROLLBACK",
            "DROP BRANCH 'side'",
            "DROP TAG 'first'",
            "BEGIN",
            "DROP TABLE IF EXISTS missing",
            "CREATE TABLE missing (id INT)",
            "INSERT INTO missing (id) VALUES (1)",
            "ALTER TABLE missing ADD COLUMN n INT",
            "COMMIT",
        ] {
            rt.on(1, sql).expect(sql);
        }
    }
    struct TruncateCase {
        name: &'static str,
        fill: &'static [&'static str],
        in_memory: &'static str,
        truncate: &'static str,
        again: &'static str,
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
            fill: &["CREATE KV settings", "KV PUT settings.color = 'red'", "KV PUT settings.size = 'big'"],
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
            in_memory: "INSERT INTO faces VECTOR (embedding, content) VALUES ([0.0, 0.0, 1.0], 'three')",
            truncate: "TRUNCATE VECTOR faces",
            again: "INSERT INTO faces VECTOR (embedding, content) VALUES ([1.0, 0.0, 0.0], 'four')",
            reads: &[
                ("SELECT COUNT(*) AS total FROM faces", "total"),
                ("VECTOR SEARCH faces SIMILAR TO [1.0, 0.0, 0.0] LIMIT 5", "content"),
                ("VECTOR SEARCH faces SIMILAR TO [1.0, 0.0, 0.0] MODE EXACT LIMIT 5", "content"),
            ],
        },
        TruncateCase {
            name: "cpu",
            fill: &[
                "CREATE TIMESERIES cpu RETENTION 9000 d",
                "INSERT INTO cpu (timestamp, metric, value) VALUES (1790000000000000000, 'load', 1), (1790000001000000000, 'load', 2)",
            ],
            in_memory: "INSERT INTO cpu (timestamp, metric, value) VALUES (1790000002000000000, 'load', 3)",
            truncate: "TRUNCATE TIMESERIES cpu",
            again: "INSERT INTO cpu (timestamp, metric, value) VALUES (1790000000000000000, 'load', 4)",
            reads: &[
                ("SELECT COUNT(*) AS total FROM cpu", "total"),
                ("SELECT value FROM cpu WHERE metric = 'load'", "value"),
            ],
        },
    ];
    fn rows_found(rt: &RedDBRuntime, sql: &str, col: &str) -> i64 {
        let rows = rt.rows(sql);
        let mut vals = rows
            .iter()
            .filter_map(|r| r.get(col))
            .filter(|v| !matches!(v, Value::Null));
        if col == "total" {
            return vals.next().and_then(Value::as_integer).unwrap();
        }
        i64::try_from(vals.count()).unwrap()
    }
    #[test]
    fn b320_truncate_removes_rows_on_disk_and_in_memory() {
        for case in TRUNCATE_CASES {
            for restart_first in [false, true] {
                let dir = tempfile::tempdir().unwrap();
                let path = dir.path().join("truncate.rdb");
                let open = || open_bounded(&path, 64);
                let all_find = |rt: &RedDBRuntime, exp: i64| {
                    for (sql, col) in case.reads {
                        assert_eq!(rows_found(rt, sql, col), exp);
                    }
                };
                let mut rt = open();
                for sql in case.fill {
                    rt.exec(sql);
                }
                rt.checkpoint().unwrap();
                if restart_first {
                    drop(rt);
                    rt = open();
                }
                rt.cold_empty(&[case.name]);
                rt.exec(case.in_memory);
                for (sql, col) in case.reads {
                    assert!(rows_found(&rt, sql, col) > 0);
                }
                rt.exec(case.truncate);
                all_find(&rt, 0);
                drop(rt);
                let rt = open();
                all_find(&rt, 0);
                rt.exec(case.again);
                all_find(&rt, 1);
                rt.checkpoint().unwrap();
                drop(rt);
                all_find(&open(), 1);
            }
        }
    }
    #[test]
    fn drop_denied_without_iam_policy() {
        let rt = RedDBRuntime::mem();
        rt.exec("CREATE TABLE foo (id INT)");
        let p = make_allow_policy("select-only", "select", None);
        let err = with_iam_user(&rt, "alice", p, false, || rt.exec_err("DROP TABLE foo"));
        assert!(format!("{err}").contains("denied by IAM policy"));
    }
    #[test]
    fn drop_allowed_with_explicit_iam_policy() {
        let rt = RedDBRuntime::mem();
        rt.exec("CREATE TABLE bar (id INT)");
        let p = make_allow_policy("allow-drop-bar", "drop", Some("bar"));
        with_iam_user(&rt, "bob", p, false, || {
            rt.exec("DROP TABLE bar");
        });
    }
    #[test]
    fn drop_allowed_with_wildcard_iam_policy() {
        let rt = RedDBRuntime::mem();
        rt.exec("CREATE TABLE baz (id INT)");
        let p = make_allow_policy("allow-drop-all", "drop", None);
        with_iam_user(&rt, "carl", p, false, || {
            rt.exec("DROP TABLE baz");
        });
    }
    #[test]
    fn truncate_denied_without_iam_policy() {
        let rt = RedDBRuntime::mem();
        rt.exec("CREATE TABLE qux (id INT)");
        let p = make_allow_policy("select-only-2", "select", None);
        let err = with_iam_user(&rt, "dana", p, true, || rt.exec_err("TRUNCATE TABLE qux"));
        assert!(format!("{err}").contains("denied by IAM policy"));
    }
    #[test]
    fn truncate_table_clears_rows_and_preserves_schema_and_indexes() {
        let rt = RedDBRuntime::mem();
        rt.exec("CREATE TABLE users (id INT, name TEXT)");
        rt.exec("INSERT INTO users (id, name) VALUES (1, 'ana'), (2, 'bob')");
        rt.exec("CREATE INDEX idx_users_id ON users (id) USING HASH");
        let truncated = rt.exec("TRUNCATE TABLE users");
        assert_eq!(truncated.statement_type, "truncate");
        assert_eq!(truncated.affected_rows, 0);
        assert_eq!(rt.n("SELECT id FROM users"), 0);
        rt.exec("INSERT INTO users (id, name) VALUES (3, 'cy')");
        assert_eq!(
            rt.val("SELECT name FROM users WHERE id = 3", "name"),
            Some(vt("cy"))
        );
        assert!(
            rt.db().collection_contract("users").is_some() && rt.has_idx("users", "idx_users_id")
        );
    }
    #[test]
    fn truncate_collection_is_polymorphic_and_typed_mismatch_fails() {
        let rt = RedDBRuntime::mem();
        rt.exec("CREATE QUEUE tasks");
        rt.exec("QUEUE PUSH tasks {'job':'a'}");
        rt.err_has(
            "TRUNCATE TABLE tasks",
            "model mismatch: expected table, got queue",
        );
        rt.exec("TRUNCATE COLLECTION tasks");
        assert_eq!(
            rt.val("QUEUE LEN tasks", "len"),
            Some(Value::UnsignedInteger(0))
        );
    }
    #[test]
    fn truncate_system_schema_is_read_only() {
        RedDBRuntime::mem().err_has(
            "TRUNCATE COLLECTION red.collections",
            "system schema is read-only",
        );
    }
    #[test]
    fn truncate_event_enabled_table_emits_single_truncate_event() {
        let rt = RedDBRuntime::mem();
        rt.exec("CREATE TABLE users (id INT, name TEXT) WITH EVENTS TO users_events");
        rt.exec("INSERT INTO users (id, name) VALUES (1, 'alice'), (2, 'bob'), (3, 'carol')");
        rt.exec("QUEUE POP users_events COUNT 10");
        rt.exec("TRUNCATE TABLE users");
        assert_collection_event(
            &rt,
            "users_events",
            "truncate",
            "users",
            "entities_count",
            3,
        );
    }
    #[test]
    fn truncate_no_events_collection_emits_nothing() {
        let rt = RedDBRuntime::mem();
        rt.exec("CREATE TABLE plain (id INT, val TEXT)");
        rt.exec("INSERT INTO plain (id, val) VALUES (1, 'a'), (2, 'b')");
        rt.exec("TRUNCATE TABLE plain");
        assert_eq!(rt.n("SELECT id FROM plain"), 0);
    }
    #[test]
    fn drop_event_enabled_table_emits_single_collection_dropped_event() {
        let rt = RedDBRuntime::mem();
        rt.exec("CREATE TABLE users (id INT, name TEXT) WITH EVENTS TO users_events");
        rt.exec("INSERT INTO users (id, name) VALUES (1, 'alice'), (2, 'bob')");
        rt.exec("QUEUE POP users_events COUNT 10");
        rt.exec("DROP TABLE users");
        assert_collection_event(
            &rt,
            "users_events",
            "collection_dropped",
            "users",
            "final_entities_count",
            2,
        );
        rt.err_has("SELECT id FROM users", "users");
    }
    #[test]
    fn drop_no_events_collection_emits_nothing() {
        let rt = RedDBRuntime::mem();
        rt.exec("CREATE TABLE plain (id INT, val TEXT)");
        rt.exec("INSERT INTO plain (id, val) VALUES (1, 'a')");
        rt.exec("DROP TABLE plain");
        rt.err_has("SELECT id FROM plain", "plain");
    }
    #[test]
    fn ops_filter_insert_only_ignores_update_and_delete() {
        let rt = RedDBRuntime::mem();
        rt.exec("CREATE TABLE items (id INT, val TEXT) WITH EVENTS (INSERT) TO items_events");
        rt.exec("INSERT INTO items (id, val) VALUES (1, 'a')");
        rt.exec("UPDATE items SET val = 'b' WHERE id = 1");
        rt.exec("DELETE FROM items WHERE id = 1");
        assert_single_event_op(&rt, "items_events", "insert");
    }
    #[test]
    fn where_filter_skips_rows_that_do_not_match() {
        let rt = RedDBRuntime::mem();
        rt.exec("CREATE TABLE users (id INT, status TEXT) WITH EVENTS WHERE status = 'active' TO users_events");
        rt.exec("INSERT INTO users (id, status) VALUES (1, 'active')");
        rt.exec("INSERT INTO users (id, status) VALUES (2, 'inactive')");
        let ev = assert_single_event_op(&rt, "users_events", "insert");
        let after = ev
            .as_object()
            .unwrap()
            .get("after")
            .unwrap()
            .as_object()
            .unwrap();
        assert_eq!(
            after.get("status").and_then(crate::json::Value::as_str),
            Some("active")
        );
    }
    #[test]
    fn ops_filter_and_where_filter_combined() {
        let rt = RedDBRuntime::mem();
        rt.exec("CREATE TABLE items (id INT, status TEXT) WITH EVENTS (INSERT, UPDATE) WHERE status = 'active' TO items_events");
        rt.exec("INSERT INTO items (id, status) VALUES (1, 'active')");
        rt.exec("INSERT INTO items (id, status) VALUES (2, 'inactive')");
        rt.exec("UPDATE items SET status = 'inactive' WHERE id = 1");
        rt.exec("DELETE FROM items WHERE id = 2");
        assert_single_event_op(&rt, "items_events", "insert");
    }
    #[test]
    fn where_filter_on_delete_checks_before_state() {
        let rt = RedDBRuntime::mem();
        rt.exec("CREATE TABLE users (id INT, status TEXT) WITH EVENTS (DELETE) WHERE status = 'active' TO users_events");
        rt.exec("INSERT INTO users (id, status) VALUES (1, 'active'), (2, 'inactive')");
        rt.exec("DELETE FROM users WHERE id = 1");
        rt.exec("DELETE FROM users WHERE id = 2");
        assert_single_event_op(&rt, "users_events", "delete");
    }
    #[test]
    fn b512_text_and_binary_documents_send_the_same_events() {
        for (cond, updated) in [
            ("", 3),
            ("WHERE org = 'x'", 1),
            ("WHERE org <> 'x'", 1),
            ("WHERE org IS NULL", 1),
            ("WHERE n > 6", 3),
        ] {
            let mut answers = Vec::new();
            for binary in [false, true] {
                let rt = RedDBRuntime::mem();
                rt.exec("CREATE DOCUMENT docs");
                rt.exec(&format!(
                    "SET CONFIG storage.binary_document_body = {binary}"
                ));
                rt.exec(&format!(
                    "ALTER TABLE docs ENABLE EVENTS {cond} TO docs_events"
                ));
                rt.exec(r#"INSERT INTO docs DOCUMENT VALUES ({"code":1,"org":"x","n":5}), ({"code":2,"org":"y","n":7}), ({"code":3,"n":6})"#);
                rt.exec("UPDATE docs SET n = n + 10");
                rt.exec("DELETE FROM docs WHERE code = 1");
                let events: Vec<_> = queue_payloads(&rt, "docs_events")
                    .into_iter()
                    .map(|ev| {
                        let part = |k: &str| {
                            let row = ev.get(k)?;
                            row.get("body").or(Some(row)).cloned()
                        };
                        (
                            part("op").and_then(|o| o.as_str().map(String::from)),
                            part("before"),
                            part("after"),
                        )
                    })
                    .collect();
                assert_eq!(
                    events
                        .iter()
                        .filter(|e| e.0.as_deref() == Some("update"))
                        .count(),
                    updated
                );
                answers.push(events);
            }
            assert_eq!(answers[0], answers[1]);
        }
    }
    #[test]
    fn alter_add_column_on_event_enabled_table_succeeds() {
        let rt = RedDBRuntime::mem();
        rt.exec("CREATE TABLE users (id INT, name TEXT) WITH EVENTS TO users_events");
        rt.exec("ALTER TABLE users ADD COLUMN phone TEXT");
        let c = rt.coll("users");
        assert!(c.declared_columns.iter().any(|col| col.name == "phone"));
        assert!(c.subscriptions.iter().any(|s| s.enabled));
    }
    #[test]
    fn rows_inserted_together_after_add_column_keep_its_values() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("alter.rdb");
        let opt_text =
            |r: &crate::storage::query::unified::UnifiedRecord, col: &str| match r.get(col) {
                Some(Value::Text(t)) => Some(t.to_string()),
                Some(Value::Null) | None => None,
                other => panic!("{col}: {other:?}"),
            };
        let values = |rt: &RedDBRuntime| {
            rt.rows("SELECT id, e FROM t ORDER BY id")
                .iter()
                .map(|r| (opt_text(r, "id").unwrap(), opt_text(r, "e")))
                .collect::<Vec<_>>()
        };
        let groups = |rt: &RedDBRuntime, sql: &str| {
            let mut g: Vec<_> = rt
                .rows(sql)
                .iter()
                .map(|r| {
                    let n = match r.get("n").or_else(|| r.get("COUNT(*)")) {
                        Some(Value::Integer(n) | Value::BigInt(n)) => *n as u64,
                        Some(Value::UnsignedInteger(n)) => *n,
                        other => panic!("n: {other:?}"),
                    };
                    (opt_text(r, "e"), n)
                })
                .collect();
            g.sort();
            g
        };
        let exp = vec![
            ("1".into(), None),
            ("2".into(), Some("v2".into())),
            ("3".into(), None),
            ("4".into(), Some("v4".into())),
        ];
        let exp_g = vec![(None, 2), (Some("v2".into()), 1), (Some("v4".into()), 1)];
        {
            let rt = open_replica(&path);
            rt.exec("CREATE TABLE t (id TEXT PRIMARY KEY, g TEXT)");
            rt.exec("INSERT INTO t (id, g) VALUES ('0', 'x'), ('1', 'x')");
            rt.exec("DELETE FROM t WHERE id = '0'");
            rt.exec("ALTER TABLE t ADD COLUMN e TEXT");
            rt.exec("INSERT INTO t (id, g, e) VALUES ('2', 'x', 'v2'), ('3', 'x', NULL), ('4', 'x', 'v4')");
            assert_eq!(values(&rt), exp);
            assert_eq!(
                groups(&rt, "SELECT e, COUNT(*) AS n FROM t GROUP BY e"),
                exp_g
            );
            assert_eq!(
                groups(&rt, "SELECT g, e, COUNT(*) AS n FROM t GROUP BY g, e"),
                exp_g
            );
            rt.checkpoint().unwrap();
        }
        let rt = open_replica(&path);
        assert_eq!(values(&rt), exp);
        assert_eq!(
            groups(&rt, "SELECT g, e, COUNT(*) AS n FROM t GROUP BY g, e"),
            exp_g
        );
    }
    #[test]
    fn alter_drop_column_and_rls_on_event_enabled_table_succeeds() {
        let rt = RedDBRuntime::mem();
        rt.exec(
            "CREATE TABLE items (id INT, secret TEXT, status TEXT) WITH EVENTS TO items_events",
        );
        rt.exec("ALTER TABLE items DROP COLUMN secret");
        let c = rt.coll("items");
        assert!(!c.declared_columns.iter().any(|col| col.name == "secret"));
        rt.exec("ALTER TABLE items ENABLE ROW LEVEL SECURITY");
        assert!(c.subscriptions.iter().any(|s| s.enabled));
    }
    #[test]
    fn create_vector_marks_collection_as_turbo_baseline() {
        let rt = RedDBRuntime::mem();
        rt.exec("CREATE VECTOR embeddings DIM 4");
        assert_turbo_collection(&rt, "embeddings", true);
    }
    #[test]
    fn create_table_does_not_mark_turbo() {
        let rt = RedDBRuntime::mem();
        rt.exec("CREATE TABLE plain (id INT)");
        assert_turbo_collection(&rt, "plain", false);
    }
    #[test]
    fn create_collection_kind_vector_turbo_still_marked() {
        let rt = RedDBRuntime::mem();
        rt.exec("CREATE COLLECTION turbo_v KIND vector.turbo DIM 4");
        assert_turbo_collection(&rt, "turbo_v", true);
    }
    #[test]
    fn create_collection_kind_ledger_and_stream_persist_on_contract() {
        let rt = RedDBRuntime::mem();
        rt.exec("CREATE COLLECTION audit_chain KIND blockchain");
        rt.exec("CREATE COLLECTION event_log KIND stream");
        let db = rt.db();
        let ledger = db.collection_contract("audit_chain").unwrap();
        assert!(ledger.is_ledger() && ledger.append_only);
        assert!(crate::runtime::blockchain_kind::is_chain_for_db(
            &db,
            "audit_chain"
        ));
        assert!(!crate::runtime::blockchain_kind::is_chain(
            &db.store(),
            "audit_chain"
        ));
        let stream = db.collection_contract("event_log").unwrap();
        assert_eq!(stream.declared_model, CollectionModel::Stream);
        assert!(stream.append_only);
        let sql = "SELECT name, model, profile, traits FROM red.collections WHERE name IN ('audit_chain', 'event_log') ORDER BY name";
        let rows = rt.rows(sql);
        assert_eq!(rows.len(), 2);
        for (row, (model, profile)) in rows
            .iter()
            .zip([("table", "ledger"), ("stream", "standard")])
        {
            assert_eq!(row.get("model"), Some(&vt(model)));
            assert_eq!(row.get("profile"), Some(&vt(profile)));
        }
    }
    #[test]
    fn create_table_persists_and_introspects_ai_policy() {
        use crate::catalog::{ModerateDegradedMode, ModerateRejectAction};
        let rt = RedDBRuntime::mem();
        rt.exec(
            "CREATE TABLE posts (id INT, title TEXT, body TEXT, photo TEXT) WITH ( \
               EMBED (fields = ('title', 'body'), provider = 'openai', model = 'text-embedding-3-small'), \
               MODERATE (fields = ('body'), provider = 'openai', model = 'omni-moderation-latest', sync = true, degraded = closed, on_reject = flag), \
               VISION (image_field = 'photo', outputs = ('caption'), provider = 'openai', model = 'gpt-4o') \
             )",
        );
        let contracts = rt.db().collection_contracts();
        let policy = contracts
            .iter()
            .find(|c| c.name == "posts")
            .unwrap()
            .ai_policy
            .as_ref()
            .unwrap();
        let embed = policy.embed.as_ref().unwrap();
        assert_eq!(embed.fields, vec!["title".to_string(), "body".to_string()]);
        assert_eq!(embed.model, "text-embedding-3-small");
        let moderate = policy.moderate.as_ref().unwrap();
        assert!(moderate.sync_gate);
        assert_eq!(moderate.degraded_mode, ModerateDegradedMode::Closed);
        assert_eq!(moderate.reject_action, ModerateRejectAction::Flag);
        let vision = policy.vision.as_ref().unwrap();
        assert_eq!(
            (vision.image_field.as_str(), vision.model.as_str()),
            ("photo", "gpt-4o")
        );
    }
    #[test]
    fn create_table_rejects_ai_policy_incapable_provider() {
        let rt = RedDBRuntime::mem();
        let sql = "CREATE TABLE bad (id INT, body TEXT) WITH (EMBED (fields = ('body'), provider = 'anthropic', model = 'claude-3-5-sonnet'))";
        rt.err_has(sql, "cannot serve the 'embed' modality");
        assert!(rt.db().store().get_collection("bad").is_none());
    }
    #[test]
    fn descriptions_cover_collection_models_and_survive_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("descriptions.rdb");
        {
            let rt = open_replica(&path);
            assert!(!rt.config_bool("ai.collection_descriptions.auto_enrich", false));
            rt.exec("CREATE TABLE contacts (email EMAIL DESCRIPTION 'Contact address', balance MONEY) WITH (DESCRIPTION = 'Contact records')");
            rt.exec("CREATE COLLECTION articles KIND document DESCRIPTION 'Published articles'");
            rt.exec("ALTER COLLECTION articles SET DESCRIPTION 'Editorial articles'");
            rt.exec(
                "ALTER COLLECTION contacts ALTER COLUMN balance SET DESCRIPTION 'Account balance'",
            );
            let c = rt.coll("contacts");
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
            let Some(Value::Text(ddl)) = rt.val("SHOW CREATE TABLE contacts", "ddl") else {
                panic!()
            };
            assert!(
                ddl.contains("DESCRIPTION 'Account balance'")
                    && ddl.contains("WITH (DESCRIPTION = 'Contact records')")
            );
            let q1 = "SELECT description FROM red.collections WHERE name = 'contacts'";
            assert_eq!(rt.val(q1, "description"), Some(vt("Contact records")));
            let q2 = "SELECT description FROM red.columns WHERE collection = 'contacts' AND name = 'email'";
            assert_eq!(rt.val(q2, "description"), Some(vt("Contact address")));
            assert!(
                rt.is_err("ALTER COLLECTION contacts ALTER COLUMN missing SET DESCRIPTION 'Nope'")
            );
            rt.checkpoint().unwrap();
        }
        let re = open_replica(&path);
        assert_eq!(
            re.coll("articles").description.as_deref(),
            Some("Editorial articles")
        );
        assert_eq!(
            re.coll("contacts").declared_columns[1]
                .description
                .as_deref(),
            Some("Account balance")
        );
    }
    #[test]
    fn generated_descriptions_preserve_manual_edits_and_reject_stale_versions() {
        let rt = RedDBRuntime::mem();
        rt.exec("CREATE TABLE readings (email EMAIL DESCRIPTION 'Manual', amount MONEY)");
        let c = rt.coll("readings");
        let sugg = std::collections::HashMap::from([
            ("email".into(), "Generated email".into()),
            ("amount".into(), "Generated amount".into()),
        ]);
        let save = |ver, ts, desc: &str| {
            rt.db()
                .save_generated_descriptions_if_version(
                    "readings",
                    ver,
                    ts,
                    Some(desc.into()),
                    &sugg,
                )
                .unwrap()
        };
        assert!(save(
            c.version,
            c.created_at_unix_ms,
            "Generated collection"
        ));
        let g = rt.coll("readings");
        assert_eq!(g.declared_columns[0].description.as_deref(), Some("Manual"));
        assert!(!g.declared_columns[0].description_generated);
        assert_eq!(
            g.declared_columns[1].description.as_deref(),
            Some("Generated amount")
        );
        assert!(g.declared_columns[1].description_generated);
        rt.exec("ALTER COLLECTION readings ALTER COLUMN amount SET DESCRIPTION 'Manual amount'");
        assert!(!save(g.version, g.created_at_unix_ms, "Stale"));
        let u = rt.coll("readings");
        assert_eq!(
            u.declared_columns[1].description.as_deref(),
            Some("Manual amount")
        );
        assert!(!u.declared_columns[1].description_generated);
    }
    #[test]
    fn alter_collection_description_works_across_models() {
        let rt = RedDBRuntime::mem();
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
            rt.exec(create);
            rt.exec(&format!(
                "ALTER COLLECTION {name} SET DESCRIPTION 'User description'"
            ));
            let c = rt.coll(name);
            assert_eq!(c.description.as_deref(), Some("User description"));
            assert!(!c.description_generated);
        }
    }
    #[test]
    fn m05_strict_table_enforces_declared_columns_on_dml_index_and_show_create() {
        let rt = RedDBRuntime::mem();
        rt.exec("CREATE TABLE orders (id INT PRIMARY KEY, sku TEXT NOT NULL, amount INT CHECK (amount > 0)) STRICT");
        assert_show_create_mode(&rt, "orders", SchemaMode::Strict, |s| {
            s.ends_with(" STRICT")
        });
        let q = "SELECT schema_mode FROM red.collections WHERE name = 'orders'";
        assert_eq!(rt.val(q, "schema_mode"), Some(vt("strict")));
        rt.err_has(
            "INSERT INTO orders (id, sku, amount, extra) VALUES (1, 'A', 10, 'nope')",
            "strict",
        );
        rt.exec("INSERT INTO orders (id, sku, amount) VALUES (1, 'A', 10)");
        rt.exec("INSERT INTO orders (id, sku, amount) VALUES (2, 'B', 20), (3, 'C', 30)");
        rt.err_has("UPDATE orders SET extra = 'nope' WHERE id = 1", "strict");
        rt.err_has("CREATE INDEX idx_orders_extra ON orders (extra)", "strict");
        rt.exec("CREATE INDEX idx_orders_sku ON orders (sku)");
        rt.err_has(
            "SELECT id FROM orders WHERE missing + 1 > 1",
            "unknown column",
        );
        rt.exec("ALTER TABLE orders SET FLEXIBLE = true");
        assert_eq!(rt.coll("orders").schema_mode, SchemaMode::SemiStructured);
        rt.exec("INSERT INTO orders (id, sku, amount, urgency) VALUES (4, 'D', 40, 'rush')");
        rt.exec("UPDATE orders SET urgency = 'standard' WHERE id = 1");
        rt.exec("CREATE INDEX idx_orders_urgency ON orders (urgency)");
        let rush = rt.rows("SELECT id FROM orders WHERE urgency = 'rush'");
        assert_eq!(rush.len(), 1);
        assert_eq!(rush[0].get("id"), Some(&vi(4)));
        rt.exec("ALTER TABLE orders SET STRICT = true");
        assert_eq!(rt.coll("orders").schema_mode, SchemaMode::Strict);
        assert!(
            rt.is_err("INSERT INTO orders (id, sku, amount, urgency) VALUES (5, 'E', 50, 'low')")
        );
        assert!(rt.is_err("UPDATE orders SET urgency = 'vip' WHERE id = 4"));
        assert_eq!(
            rt.val("SELECT id, urgency FROM orders WHERE id = 4", "urgency"),
            Some(vt("rush"))
        );
    }
    #[test]
    fn m05_flexible_table_custom_fields_generated_columns_indexes_and_paged_cold_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("flexible.rdb");
        let chk = |rt: &RedDBRuntime, pred: &str, exp: &[i64]| {
            let sql = format!("SELECT id FROM products WHERE {pred} ORDER BY id");
            let ids: Vec<i64> = rt
                .rows(&sql)
                .iter()
                .map(|r| match r.get("id") {
                    Some(Value::Integer(v)) => *v,
                    o => panic!("{sql} {o:?}"),
                })
                .collect();
            assert_eq!(ids, exp);
        };
        let assert_prod2 = |rt: &RedDBRuntime, total: i64, dbl: i64| {
            let rows = rt.rows("SELECT * FROM products WHERE id = 2");
            assert_eq!(rows.len(), 1);
            for (k, v) in [
                ("color", vt("warm-white")),
                ("wattage", vi(12)),
                ("total", vi(total)),
                ("double_total", vi(dbl)),
            ] {
                assert_eq!(rows[0].get(k), Some(&v));
            }
        };
        {
            let rt = open_replica(&path);
            rt.exec("CREATE TABLE products (id INT PRIMARY KEY, sku TEXT NOT NULL, price INT NOT NULL CHECK (price > 0), qty INT NOT NULL, total INT GENERATED ALWAYS AS (price * qty) STORED, double_total INT GENERATED ALWAYS AS (total * 2) VIRTUAL) FLEXIBLE");
            assert_eq!(rt.coll("products").schema_mode, SchemaMode::SemiStructured);
            assert!(rt.is_err("INSERT INTO products (id, price, qty) VALUES (99, 10, 1)"));
            assert!(rt.is_err(
                "INSERT INTO products (id, sku, price, qty, color) VALUES (99, 'BAD', 0, 1, 'red')"
            ));
            rt.exec("INSERT INTO products (id, sku, price, qty) VALUES (1, 'BULB-BASE', 10, 2)");
            assert!(rt.is_err(
                "INSERT INTO products (id, sku, price, qty, color) VALUES (1, 'DUP', 10, 2, 'red')"
            ));
            rt.exec("INSERT INTO products (id, sku, price, qty, color, wattage) VALUES (2, 'BULB-LED', 25, 4, 'warm-white', 12)");
            rt.exec("INSERT INTO products (id, sku, price, qty, color, wattage) VALUES (3, 'BULB-PRO', 30, 3, 'daylight', 18), (4, 'BULB-MINI', 5, 6, 'warm-white', 5)");
            assert_prod2(&rt, 100, 200);
            chk(&rt, "wattage + 2 > 12", &[2, 3]);
            rt.err_has(
                "SELECT id FROM products WHERE nonexistent_typo + 1 > 1",
                "unknown column",
            );
            rt.exec("UPDATE products SET warranty_years = 3 WHERE id = 1");
            rt.exec("UPDATE products SET qty = 5 WHERE id = 2");
            assert_prod2(&rt, 125, 250);
            rt.exec("CREATE INDEX idx_products_color ON products (color) USING HASH");
            rt.exec("CREATE INDEX idx_products_wattage ON products (wattage) USING BTREE");
            rt.exec("CREATE INDEX idx_products_total ON products (total) USING BTREE");
            chk(&rt, "color = 'warm-white'", &[2, 4]);
            chk(&rt, "wattage >= 12", &[2, 3]);
            chk(&rt, "total >= 90", &[2, 3]);
            let univ = rt.rows("SELECT * WHERE warranty_years = 3");
            assert_eq!(univ.len(), 1);
            assert_eq!(univ[0].get("id"), Some(&vi(1)));
            rt.checkpoint().unwrap();
        }
        let re = open_replica(&path);
        assert_eq!(re.coll("products").schema_mode, SchemaMode::SemiStructured);
        chk(&re, "wattage + 2 > 12", &[2, 3]);
        chk(&re, "warranty_years + 1 = 4", &[1]);
        re.err_has(
            "SELECT id FROM products WHERE nonexistent_typo + 1 > 1",
            "unknown column",
        );
        chk(&re, "color = 'warm-white'", &[2, 4]);
        chk(&re, "total >= 90", &[2, 3]);
        assert_prod2(&re, 125, 250);
    }
    #[test]
    fn b40_flexible_table_select_star_preserves_custom_fields_live_and_after_cold_reopen() {
        let assert_led = |r: &crate::storage::query::unified::UnifiedRecord| {
            assert_eq!(r.get("color"), Some(&vt("warm-white")));
            assert_eq!(r.get("wattage"), Some(&vi(12)));
        };
        let has_custom = |res: &RuntimeQueryResult| {
            res.result.columns.iter().any(|c| c == "color")
                && res.result.columns.iter().any(|c| c == "wattage")
        };
        let assert_queries = |rt: &RedDBRuntime, full_suite: bool| {
            let lit = rt.exec("SELECT * FROM flex_products WHERE id = 2");
            assert_eq!(lit.result.records.len(), 1);
            assert_eq!(lit.result.records[0].get("total"), Some(&vi(100)));
            assert_led(&lit.result.records[0]);
            assert!(has_custom(&lit));
            assert_led(&rt.rows("SELECT color, wattage, total FROM flex_products WHERE id = 2")[0]);
            let full = rt.exec("SELECT * FROM flex_products ORDER BY id");
            assert_eq!(full.result.records.len(), 2);
            assert_led(&full.result.records[1]);
            assert!(has_custom(&full));
            if full_suite {
                let p = rt
                    .execute_query_with_params(
                        "SELECT * FROM flex_products WHERE id = $1",
                        &[vi(2)],
                    )
                    .unwrap();
                assert_eq!(p.result.records.len(), 1);
                assert_led(&p.result.records[0]);
                let in_rows = rt.rows("SELECT * FROM flex_products WHERE id IN (1, 2)");
                assert_eq!(in_rows.len(), 2);
                assert_led(
                    in_rows
                        .iter()
                        .find(|r| r.get("id") == Some(&vi(2)))
                        .unwrap(),
                );
                let q = "SELECT * FROM flex_products WHERE sku = $1 AND id BETWEEN $2 AND $3 ORDER BY id LIMIT 5";
                let rng = rt
                    .execute_query_with_params(q, &[vt("LED"), vi(1), vi(10)])
                    .unwrap();
                assert_eq!(rng.result.records.len(), 1);
                assert_eq!(rng.result.records[0].get("color"), Some(&vt("warm-white")));
            }
        };
        for paged in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("b40_flex.rdb");
            let opts = if paged {
                RedDBOptions::persistent(&path)
                    .with_memory_budget(64 * 1024 * 1024)
                    .with_bounded_disk_residency(true)
            } else {
                RedDBOptions::embedded_single_file(&path).unwrap()
            };
            {
                let rt = RedDBRuntime::with_options(opts.clone()).unwrap();
                rt.exec("CREATE TABLE flex_products (id INT PRIMARY KEY, sku TEXT NOT NULL, price INT NOT NULL CHECK (price > 0), qty INT NOT NULL, total INT GENERATED ALWAYS AS (price * qty) STORED) FLEXIBLE");
                rt.exec(
                    "INSERT INTO flex_products (id, sku, price, qty) VALUES (1, 'BASE', 10, 2)",
                );
                rt.exec("INSERT INTO flex_products (id, sku, price, qty, color, wattage) VALUES (2, 'LED', 25, 4, 'warm-white', 12)");
                rt.exec("CREATE INDEX idx_flex_sku ON flex_products (sku) USING HASH");
                rt.exec("CREATE INDEX idx_flex_id ON flex_products (id) USING BTREE");
                assert_queries(&rt, true);
                rt.checkpoint().unwrap();
                assert_queries(&rt, true);
            }
            assert_queries(&RedDBRuntime::with_options(opts).unwrap(), false);
        }
    }
    #[test]
    fn m05_dynamic_table_treats_absent_fields_as_null_and_persists_mode() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("dynamic.rdb");
        {
            let rt = open_replica(&path);
            rt.exec("CREATE TABLE events (id INT PRIMARY KEY) WITH (schema_mode = 'dynamic')");
            assert_show_create_mode(&rt, "events", SchemaMode::Dynamic, |s| {
                s.contains("SCHEMA_MODE = 'dynamic'")
            });
            rt.exec("INSERT INTO events (id, kind, score) VALUES (1, 'click', 10)");
            rt.exec("INSERT INTO events (id) VALUES (2)");
            assert_eq!(rt.n("SELECT id FROM events WHERE never_written + 1 > 0"), 0);
            rt.exec("ALTER TABLE events SET SCHEMA_MODE = 'strict'");
            rt.checkpoint().unwrap();
        }
        let re = open_replica(&path);
        assert_eq!(re.coll("events").schema_mode, SchemaMode::Strict);
        assert!(re.is_err("INSERT INTO events (id, rogue) VALUES (3, 'x')"));
    }
    #[test]
    fn create_bitmap_index_after_checkpoint_backfills_cold_disk_rows_and_replicated_index() {
        let dir = tempfile::tempdir().unwrap();
        let rt = open_bounded(&dir.path().join("bitmap_cold_backfill.rdb"), 64);
        for table in ["orders", "rep_orders"] {
            rt.exec(&format!(
                "CREATE TABLE {table} (id INT PRIMARY KEY, status TEXT)"
            ));
            for i in 1..=30i64 {
                let status = if i % 2 == 0 { "open" } else { "closed" };
                rt.exec(&format!(
                    "INSERT INTO {table} (id, status) VALUES ({i}, '{status}')"
                ));
            }
        }
        rt.db().store().persist().unwrap();
        rt.cold_empty(&["orders", "rep_orders"]);
        rt.exec("CREATE INDEX idx_orders_status ON orders (status) USING BITMAP");
        rt.exec("INSERT INTO orders (id, status) VALUES (31, 'open'), (32, 'closed')");
        assert_eq!(rt.n("SELECT id FROM orders WHERE status = 'open'"), 16);
        assert_eq!(rt.n("SELECT id FROM orders WHERE status = 'closed'"), 16);
        let spec = ReplicatedIndexSpec {
            name: "idx_rep_orders_status".into(),
            table: "rep_orders".into(),
            columns: vec!["status".into()],
            method: "bitmap".into(),
            ..Default::default()
        };
        rt.apply_replicated_create_index(&spec).unwrap();
        assert_eq!(rt.n("SELECT id FROM rep_orders WHERE status = 'open'"), 15);
    }
    #[test]
    fn b41_document_collection_post_checkpoint_create_index_serves_select_range_update_and_reopen()
    {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("b41_docs.rdb");
        let verify_indexes = |rt: &RedDBRuntime| {
            let store = rt.db().store();
            for name in ["idx_docs_doc_id", "idx_docs_score", "idx_docs_tier"] {
                assert_eq!(
                    store
                        .verify_persisted_secondary_index("docs", name, usize::MAX)
                        .unwrap(),
                    None
                );
            }
        };
        let assert_doc420 = |rt: &RedDBRuntime, exp: i64| {
            let rows = rt.rows("SELECT * FROM docs WHERE doc_id = 'doc-000420'");
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].get("score"), Some(&vi(exp)));
        };
        {
            let rt = open_bounded(&path, 64);
            rt.exec("CREATE COLLECTION docs KIND document");
            for batch in 0..20 {
                let items: Vec<String> = (0..100)
                    .map(|j| {
                        let i = batch * 100 + j;
                        format!("({{\"doc_id\":\"doc-{i:06}\",\"score\":{},\"meta\":{{\"tier\":\"tier-{}\"}}}})", i % 1000, i % 200)
                    })
                    .collect();
                rt.exec(&format!(
                    "INSERT INTO docs DOCUMENT VALUES {}",
                    items.join(", ")
                ));
            }
            rt.exec(r#"INSERT INTO docs DOCUMENT VALUES ({"doc_id":"doc-float-10","score":10.0,"meta":{"tier":"tier-float"}})"#);
            rt.checkpoint().unwrap();
            let mgr = rt.db().store().get_collection("docs").unwrap();
            assert!(mgr.has_backing() && mgr.backing_root_page().unwrap_or(0) > 0);
            rt.exec("CREATE INDEX idx_docs_doc_id ON docs (doc_id) USING HASH");
            rt.exec("CREATE INDEX idx_docs_score ON docs (score) USING BTREE");
            rt.exec("CREATE INDEX idx_docs_tier ON docs (meta.tier) USING HASH");
            verify_indexes(&rt);
            assert_doc420(&rt, 420);
            let idx = rt.index_store_ref();
            assert_eq!(
                idx.hash_lookup("docs", "idx_docs_doc_id", b"doc-000420")
                    .unwrap()
                    .len(),
                1
            );
            let flt = reddb_rql::ast::Filter::Compare {
                field: reddb_rql::ast::FieldRef::column("docs", "score"),
                op: reddb_rql::ast::CompareOp::Lt,
                value: vi(10),
            };
            assert_eq!(
                idx.paged_btree_lookup("docs", &flt).unwrap().unwrap().len(),
                20
            );
            assert_eq!(rt.n("SELECT * FROM docs WHERE score < 10"), 20);
            assert_eq!(rt.n("SELECT * FROM docs WHERE meta.tier = 'tier-7'"), 10);
            let (lookups, scans) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
            let (il_c, fs_c) = (Arc::clone(&lookups), Arc::clone(&scans));
            idx.set_mutation_test_hook(Some(Arc::new(move |col, phase| {
                if col == "docs" {
                    match phase {
                        MutationTestPhase::DmlIndexLookupStarted => {
                            il_c.fetch_add(1, Ordering::Relaxed);
                        }
                        MutationTestPhase::DmlTargetScanCandidate => {
                            fs_c.fetch_add(1, Ordering::Relaxed);
                        }
                        _ => {}
                    }
                }
            })));
            for (i, (sql, aff)) in [
                ("UPDATE docs SET score = 777 WHERE doc_id = 'doc-000420'", 1),
                (
                    "UPDATE docs SET score = 777 WHERE doc_id = 'doc-missing'",
                    0,
                ),
                ("UPDATE docs SET score = 1001 WHERE score = 10", 3),
            ]
            .into_iter()
            .enumerate()
            {
                assert_eq!(rt.exec(sql).affected_rows, aff);
                assert_eq!(lookups.load(Ordering::Relaxed), i + 1);
                assert_eq!(scans.load(Ordering::Relaxed), 0);
            }
            idx.set_mutation_test_hook(None);
            assert_doc420(&rt, 777);
            assert_eq!(rt.n("SELECT * FROM docs WHERE score = 777"), 3);
        }
        let re = open_bounded(&path, 64);
        verify_indexes(&re);
        assert_doc420(&re, 777);
        assert_eq!(re.n("SELECT * FROM docs WHERE score < 10"), 20);
        assert_eq!(
            re.exec("UPDATE docs SET score = 888 WHERE doc_id = 'doc-000420'")
                .affected_rows,
            1
        );
        assert_doc420(&re, 888);
    }
    struct PrPair {
        p: RedDBRuntime,
        r: RedDBRuntime,
        p_path: PathBuf,
        r_path: PathBuf,
        lsn: u64,
        _dir: tempfile::TempDir,
    }
    impl PrPair {
        fn new(prefix: &str) -> Self {
            let dir = tempfile::tempdir().unwrap();
            let p_path = dir.path().join(format!("{prefix}_primary.rdb"));
            let r_path = dir.path().join(format!("{prefix}_replica.rdb"));
            let (p, r) = (open_primary(&p_path), open_replica(&r_path));
            Self {
                p,
                r,
                p_path,
                r_path,
                lsn: 0,
                _dir: dir,
            }
        }
        fn head_lsn(&self) -> u64 {
            self.p.primary_logical_head_lsn()
        }
        fn sync(&mut self) {
            self.p
                .primary_replication()
                .unwrap()
                .sync_durable_projections()
                .unwrap();
            let wal = self
                .p
                .primary_replica_file_plan()
                .unwrap()
                .wal_segment_path(1);
            if !wal.exists() {
                return;
            }
            let recs = reddb_file::PrimaryReplicaWalSegment::read_from_path(wal)
                .unwrap()
                .records;
            let applier = crate::replication::logical::LogicalChangeApplier::new(self.lsn);
            for rec in recs {
                if rec.lsn <= self.lsn {
                    continue;
                }
                let chg = crate::replication::cdc::ChangeRecord::decode(&rec.payload).unwrap();
                applier
                    .apply(
                        self.r.db().as_ref(),
                        &chg,
                        crate::replication::logical::ApplyMode::Replica,
                    )
                    .unwrap();
                self.lsn = rec.lsn;
            }
        }
        fn reopen(self) -> (tempfile::TempDir, [RedDBRuntime; 2]) {
            self.p.checkpoint().unwrap();
            self.r.checkpoint().unwrap();
            let Self {
                p,
                r,
                p_path,
                r_path,
                _dir,
                ..
            } = self;
            drop((p, r));
            (_dir, [open_primary(&p_path), open_replica(&r_path)])
        }
    }
    #[test]
    fn b93_1p1r_drop_index_replicates_and_persists_across_reopen_for_table_and_document() {
        let mut pair = PrPair::new("b93");
        pair.p
            .exec("CREATE TABLE b93_tbl (id INT PRIMARY KEY, amount INT, tag TEXT)");
        pair.p
            .exec("INSERT INTO b93_tbl (id, amount, tag) VALUES (1, 100, 'a')");
        pair.p.exec("CREATE DOCUMENT b93_doc");
        pair.r.exec("CREATE DOCUMENT b93_doc");
        pair.p
            .exec(r#"INSERT INTO b93_doc DOCUMENT VALUES ({"doc_id": 1, "amount": 50})"#);
        pair.sync();
        let idxs = [
            ("b93_tbl", "idx_tbl_hash", "HASH", "amount"),
            ("b93_tbl", "idx_tbl_btree", "BTREE", "tag"),
            ("b93_doc", "idx_doc_hash", "HASH", "amount"),
            ("b93_doc", "idx_doc_btree", "BTREE", "doc_id"),
        ];
        for (coll, name, method, col) in idxs {
            let before = pair.head_lsn();
            pair.p.exec(&format!(
                "CREATE INDEX {name} ON {coll} USING {method} ({col})"
            ));
            assert!(pair.head_lsn() > before);
            pair.sync();
            assert!(pair.r.has_idx(coll, name));
            let before_tx = pair.head_lsn();
            let tx_drop = pair.p.in_tx_rb(93_001, || {
                pair.p
                    .execute_query(&format!("DROP INDEX {name} ON {coll}"))
            });
            assert!(tx_drop.is_err());
            assert_eq!(pair.head_lsn(), before_tx);
            assert!(pair.p.has_idx(coll, name));
            let before_drop = pair.head_lsn();
            pair.p.exec(&format!("DROP INDEX {name} ON {coll}"));
            assert!(pair.head_lsn() > before_drop);
            pair.sync();
            assert!(!pair.r.has_idx(coll, name));
        }
        let (_dir, rts) = pair.reopen();
        for rt in &rts {
            for (coll, name, _, _) in idxs {
                assert!(!rt.has_idx(coll, name));
            }
        }
    }
    #[test]
    fn b93_1p1r_same_name_index_recreate_with_new_definition_replaces_stale_replica_index() {
        let assert_idx = |rt: &RedDBRuntime, method: IndexMethodKind, col: &str| {
            let idx = rt.find_idx("b93_rec", "idx_x").unwrap();
            assert_eq!(
                (idx.method, idx.columns.as_slice()),
                (method, &[col.to_string()][..])
            );
        };
        let mut pair = PrPair::new("b93_recreate");
        pair.p.exec("CREATE DOCUMENT b93_rec");
        pair.r.exec("CREATE DOCUMENT b93_rec");
        pair.p
            .exec(r#"INSERT INTO b93_rec DOCUMENT VALUES ({"doc_id": 10, "amount": 500})"#);
        pair.p
            .exec(r#"INSERT INTO b93_rec DOCUMENT VALUES ({"doc_id": 20, "amount": 900})"#);
        pair.sync();
        pair.p
            .exec("CREATE INDEX idx_x ON b93_rec USING HASH (amount)");
        pair.sync();
        pair.p.exec("DROP INDEX idx_x ON b93_rec");
        pair.p
            .exec("CREATE INDEX idx_x ON b93_rec USING BTREE (doc_id)");
        pair.sync();
        assert_idx(&pair.p, IndexMethodKind::BTree, "doc_id");
        assert_idx(&pair.r, IndexMethodKind::BTree, "doc_id");
        for (col, method, kind) in [
            ("amount", "hash", IndexMethodKind::Hash),
            ("doc_id", "btree", IndexMethodKind::BTree),
        ] {
            let spec = ReplicatedIndexSpec {
                name: "idx_x".into(),
                table: "b93_rec".into(),
                columns: vec![col.into()],
                method: method.into(),
                ..Default::default()
            };
            pair.r.apply_replicated_create_index(&spec).unwrap();
            if kind == IndexMethodKind::Hash {
                assert_idx(&pair.r, kind, col);
            }
        }
        let (_dir, rts) = pair.reopen();
        for rt in rts {
            assert_idx(&rt, IndexMethodKind::BTree, "doc_id");
            assert_eq!(rt.n("SELECT doc_id FROM b93_rec WHERE doc_id >= 15"), 1);
        }
    }
    #[test]
    fn b93b_create_index_fails_closed_in_explicit_tx_and_savepoint_preserving_duplicate_writes() {
        let mut pair = PrPair::new("b93b");
        pair.p
            .exec("CREATE TABLE b93b_tbl (id INT PRIMARY KEY, amount INT, status TEXT)");
        pair.p
            .exec("INSERT INTO b93b_tbl (id, amount, status) VALUES (1, 10, 'open')");
        pair.p.exec("CREATE DOCUMENT b93b_doc");
        pair.r.exec("CREATE DOCUMENT b93b_doc");
        pair.p.exec(
            r#"INSERT INTO b93b_doc DOCUMENT VALUES ({"doc_id": 1, "amount": 10, "tag": "a"})"#,
        );
        pair.sync();
        let head_before = pair.head_lsn();
        for (i, sql) in [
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
            let (out, during) = pair.p.in_tx_rb(93_200 + i as u64, || {
                (pair.p.execute_query(sql), pair.head_lsn())
            });
            assert!(matches!(out, Err(RedDBError::InvalidOperation(_))));
            assert_eq!((during, pair.head_lsn()), (head_before, head_before));
        }
        set_current_connection_id(93_250);
        pair.p.exec("BEGIN");
        pair.p.exec("SAVEPOINT sp1");
        for sql in [
            "CREATE UNIQUE INDEX idx_sp_tbl_uniq ON b93b_tbl USING HASH (amount)",
            "CREATE UNIQUE INDEX idx_sp_doc_uniq ON b93b_doc USING BTREE (amount)",
        ] {
            assert!(matches!(
                pair.p.execute_query(sql),
                Err(RedDBError::InvalidOperation(_))
            ));
        }
        pair.p.exec("ROLLBACK TO SAVEPOINT sp1");
        pair.p.exec("COMMIT");
        clear_current_connection_id();
        assert_eq!(pair.head_lsn(), head_before);
        pair.p
            .exec("INSERT INTO b93b_tbl (id, amount, status) VALUES (37, 10, 'dup')");
        pair.p.exec(
            r#"INSERT INTO b93b_doc DOCUMENT VALUES ({"doc_id": 37, "amount": 10, "tag": "dup"})"#,
        );
        pair.sync();
        pair.p
            .exec("CREATE INDEX idx_t_live ON b93b_tbl USING HASH (amount)");
        pair.p
            .exec("CREATE INDEX idx_d_live ON b93b_doc USING BTREE (amount)");
        pair.sync();
        let after_live = pair.head_lsn();
        let ine = pair.p.in_tx_rb(93_260, || {
            pair.p.execute_query(
                "CREATE INDEX IF NOT EXISTS idx_t_live ON b93b_tbl USING HASH (amount)",
            )
        });
        assert!(matches!(ine, Err(RedDBError::InvalidOperation(_))));
        assert_eq!(pair.head_lsn(), after_live);
        let (_dir, rts) = pair.reopen();
        for rt in rts {
            assert_eq!(rt.n("SELECT id FROM b93b_tbl WHERE amount = 10"), 2);
            assert_eq!(rt.n("SELECT doc_id FROM b93b_doc WHERE amount = 10"), 2);
            for (coll, live, aborted) in [
                (
                    "b93b_tbl",
                    "idx_t_live",
                    &[
                        "idx_t_hash",
                        "idx_t_uniq_hash",
                        "idx_t_btree",
                        "idx_t_bitmap",
                        "idx_t_ine_new",
                        "idx_sp_tbl_uniq",
                    ][..],
                ),
                (
                    "b93b_doc",
                    "idx_d_live",
                    &[
                        "idx_d_hash",
                        "idx_d_uniq_btree",
                        "idx_d_ine_new",
                        "idx_sp_doc_uniq",
                    ],
                ),
            ] {
                assert!(rt.has_idx(coll, live));
                for idx in aborted {
                    assert!(!rt.has_idx(coll, idx));
                }
            }
        }
    }
    #[test]
    fn create_vector_partition_by_persists_across_crash_restart_and_clears_on_drop() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("vector_partition_by.rdb");
        let exp = vec!["org_id".to_string(), "space_id".to_string()];
        {
            let rt = open_replica(&path);
            rt.exec(
                "CREATE VECTOR agent_memories DIM 4 METRIC cosine PARTITION BY (org_id, space_id)",
            );
            rt.exec("CREATE VECTOR plain_vecs DIM 4 METRIC l2");
            assert_eq!(rt.vector_partition_by("agent_memories").unwrap(), exp);
            assert!(rt.vector_partition_by("plain_vecs").unwrap().is_empty());
            assert!(rt.is_err("CREATE VECTOR bad_empty DIM 4 METRIC cosine PARTITION BY ()"));
            assert!(rt
                .is_err("CREATE VECTOR bad_dup DIM 4 METRIC cosine PARTITION BY (org_id, ORG_ID)"));
        }
        {
            let rt = open_replica(&path);
            assert_eq!(rt.vector_partition_by("agent_memories").unwrap(), exp);
            assert!(rt.vector_partition_by("plain_vecs").unwrap().is_empty());
            rt.checkpoint().unwrap();
        }
        {
            let rt = open_replica(&path);
            assert_eq!(rt.vector_partition_by("agent_memories").unwrap(), exp);
            rt.exec("DROP VECTOR agent_memories");
            assert!(rt.vector_partition_by("agent_memories").unwrap().is_empty());
            rt.checkpoint().unwrap();
        }
        let rt = open_replica(&path);
        assert!(rt.vector_partition_by("agent_memories").unwrap().is_empty());
        assert!(rt.vector_partition_by("plain_vecs").unwrap().is_empty());
    }
    #[test]
    fn create_and_alter_table_declarative_placement_ddl_validates_end_to_end() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("geo_placement_ddl.rdb");
        let rt = open_replica(&path);
        rt.exec(
            "CREATE TABLE geo_orders (id INT PRIMARY KEY, region TEXT, amount INT) \
             PARTITION BY LIST (region) ( \
               PARTITION us VALUES ('us-east', 'us-west') WITH (PRIMARY_REGION = 'us-east'), \
               PARTITION eu VALUES ('eu-west', 'eu-central') WITH (PRIMARY_REGION = 'eu-west'), \
               PARTITION rest DEFAULT \
             ) \
             WITH (REGIONS = ('us-east', 'us-west', 'eu-west', 'eu-central'), SURVIVE = 'region', MIN_REPLICAS = 3)",
        );
        rt.exec(
            "ALTER TABLE geo_orders \
             SET PLACEMENT (PRIMARY_REGION = 'us-east', REGIONS = ('us-east', 'eu-west'), SURVIVE = 'region', MIN_REPLICAS = 3)",
        );
        rt.exec(
            "ALTER TABLE geo_orders PARTITION eu \
             SET PLACEMENT (PRIMARY_REGION = 'eu-west', OWNER_REGIONS = ('eu-west'))",
        );
        rt.exec(
            "CREATE TABLE geo_shards (id INT PRIMARY KEY) PARTITION BY HASH (id) PARTITIONS 8 \
             WITH (LOCALITY = 'GLOBAL', REGIONS = ('us-east', 'eu-west'))",
        );
        for invalid in [
            "CREATE TABLE bad_survive (id INT PRIMARY KEY) WITH (SURVIVE = 'datacenter')",
            "CREATE TABLE bad_dup (id INT PRIMARY KEY, r TEXT) \
             PARTITION BY LIST (r) (PARTITION a VALUES ('us'), PARTITION b VALUES ('us'))",
            "CREATE TABLE bad_self (id INT PRIMARY KEY) WITH (COLOCATE_WITH = 'bad_self')",
            "CREATE TABLE bad_widen (id INT PRIMARY KEY, r TEXT) \
             WITH (REGIONS = ('us-east')) \
             PARTITION BY LIST (r) (PARTITION eu VALUES ('eu-west') WITH (PRIMARY_REGION = 'eu-west'))",
            "ALTER TABLE geo_orders SET PLACEMENT (SURVIVE = 'unknown')",
            "ALTER TABLE geo_orders SET PLACEMENT (COLOCATE_WITH = 'geo_orders')",
            "ALTER TABLE geo_orders PARTITION eu SET PLACEMENT (COLOCATE_WITH = 'geo_shards')",
        ] {
            assert!(rt.is_err(invalid), "expected error for {invalid}");
        }
    }
}
