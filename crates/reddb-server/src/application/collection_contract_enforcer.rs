pub(crate) use reddb_engine::catalog::enforcement::contract_enforces_model;
use reddb_engine::catalog::enforcement::{
    build_row_update_contract_plan_for_contract, collection_model_allows, collection_model_name,
    find_row_uniqueness_conflict_for_contract, normalize_row_fields_for_contract_with_default_time,
    resolved_uniqueness_rules, row_uniqueness_error, uniqueness_columns_match, value_signature,
    CollectionContractEnforcer, ContractRow, DefaultTtlPlan, InsertNormalizer, NormalizeMode,
    UniquenessConflict,
};
pub(crate) use reddb_engine::catalog::schema::has_contract_expressions;

pub(crate) fn validate_contract_expressions(contract: &CollectionContract) -> RedDBResult<()> {
    Ok(reddb_engine::catalog::schema::validate_contract_expressions(contract)?)
}

use crate::application::entity::{RowUpdateColumnRule, RowUpdateContractPlan};
use crate::physical::CollectionContract;
use crate::storage::unified::MetadataValue;
use crate::RedDBResult;
use reddb_types::Value;

/// Enforces a declared collection model on a read without creating a contract.
pub(crate) fn ensure_collection_model_read(
    db: &crate::storage::unified::devx::RedDB,
    collection: &str,
    requested_model: crate::catalog::CollectionModel,
) -> RedDBResult<()> {
    let Some(contract) = db.collection_contract_arc(collection) else {
        return Ok(());
    };
    if !contract_enforces_model(&contract)
        || collection_model_allows(contract.declared_model, requested_model)
    {
        return Ok(());
    }
    Err(crate::RedDBError::InvalidOperation(format!(
        "collection '{}' is declared as '{}' and does not allow '{}' reads",
        collection,
        collection_model_name(contract.declared_model),
        collection_model_name(requested_model)
    )))
}

fn ensure_collection_model_contract(
    db: &crate::storage::unified::devx::RedDB,
    collection: &str,
    requested_model: crate::catalog::CollectionModel,
) -> RedDBResult<()> {
    if let Some(contract) = db.collection_contract_arc(collection) {
        return Ok(CollectionContractEnforcer::new(&contract).ensure_model(requested_model)?);
    }
    let store = db.store();
    // Two first rows at once: the later one uses the contract of the other. A
    // second one would have another time than the record of the creator.
    let _publication = store.vault_publication_lock.lock();
    if let Some(contract) = db.collection_contract_arc(collection) {
        return Ok(CollectionContractEnforcer::new(&contract).ensure_model(requested_model)?);
    }

    let now = implicit_contract_unix_ms();
    db.save_collection_contract(crate::physical::CollectionContract {
        graph_contract: None,
        name: collection.to_string(),
        description: None,
        description_generated: false,
        declared_model: requested_model,
        schema_mode: crate::catalog::SchemaMode::Dynamic,
        origin: crate::physical::ContractOrigin::Implicit,
        version: 1,
        created_at_unix_ms: now,
        updated_at_unix_ms: now,
        default_ttl_ms: db.collection_default_ttl_ms(collection),
        vector_dimension: None,
        vector_metric: None,
        vector_index_strategy: crate::catalog::VectorIndexStrategy::Standard,
        context_index_fields: Vec::new(),
        declared_columns: Vec::new(),
        table_def: matches!(requested_model, crate::catalog::CollectionModel::TABLE)
            .then(|| reddb_types::TableDef::new(collection.to_string())),
        timestamps_enabled: false,
        context_index_enabled: false,
        metrics_raw_retention_ms: None,
        pg_publications: Vec::new(),
        metrics_rollup_policies: Vec::new(),
        metrics_tenant_identity: None,
        metrics_namespace: None,
        // Implicit contracts are created on first write — mutability
        // is the default until the operator runs explicit DDL.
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
    })
    .map(|_| ())
    .map_err(|err| crate::RedDBError::Internal(err.to_string()))
}

fn implicit_contract_unix_ms() -> u128 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
}

fn ensure_vector_dimension_contract(
    db: &crate::storage::unified::devx::RedDB,
    collection: &str,
    actual_dimension: usize,
) -> RedDBResult<()> {
    let Some(contract) = db.collection_contract_arc(collection) else {
        return Ok(());
    };
    Ok(CollectionContractEnforcer::new(&contract).ensure_vector_dimension(actual_dimension)?)
}

mod write_adapter {
    use super::*;

    pub(crate) struct CollectionContractWriteEnforcer<'a> {
        runtime: &'a crate::RedDBRuntime,
        db: &'a crate::storage::unified::devx::RedDB,
        collection: &'a str,
    }

    impl<'a> CollectionContractWriteEnforcer<'a> {
        pub(crate) fn new(
            runtime: &'a crate::RedDBRuntime,
            db: &'a crate::storage::unified::devx::RedDB,
            collection: &'a str,
        ) -> Self {
            Self {
                runtime,
                db,
                collection,
            }
        }

        pub(crate) fn ensure_model(
            &self,
            requested_model: crate::catalog::CollectionModel,
        ) -> RedDBResult<()> {
            self.runtime.refuse_write_to_a_view(self.collection)?;
            ensure_collection_model_contract(self.db, self.collection, requested_model)
        }

        pub(crate) fn apply_default_ttl(&self, metadata: &mut Vec<(String, MetadataValue)>) {
            self.default_ttl_plan().apply(metadata);
        }

        pub(crate) fn default_ttl_plan(&self) -> DefaultTtlPlan {
            DefaultTtlPlan {
                ttl_ms: self
                    .db
                    .collection_default_ttl_ms(self.collection)
                    .filter(|_| !self.runtime.importing_own_expiry(self.collection)),
            }
        }

        pub(crate) fn ensure_vector_dimension(&self, actual_dimension: usize) -> RedDBResult<()> {
            ensure_vector_dimension_contract(self.db, self.collection, actual_dimension)
        }

        pub(crate) fn managed_timestamp_value(&self) -> Value {
            Value::UnsignedInteger(current_unix_ms_u64())
        }

        pub(crate) fn normalize_insert_fields(
            &self,
            fields: Vec<(String, Value)>,
        ) -> RedDBResult<Vec<(String, Value)>> {
            normalize_row_fields_for_contract_with_mode(
                self.db,
                self.collection,
                fields,
                NormalizeMode::Insert,
            )
        }

        pub(crate) fn normalize_update_fields(
            &self,
            fields: Vec<(String, Value)>,
        ) -> RedDBResult<Vec<(String, Value)>> {
            normalize_row_fields_for_contract_with_mode(
                self.db,
                self.collection,
                fields,
                NormalizeMode::Update,
            )
        }

        pub(crate) fn enforce_row_uniqueness(
            &self,
            fields: &[(String, Value)],
            exclude_id: Option<crate::storage::EntityId>,
        ) -> RedDBResult<()> {
            enforce_row_uniqueness(self.runtime, self.db, self.collection, fields, exclude_id)
        }

        /// Admit the post-image of an UPDATE whose pre-image is `previous`.
        ///
        /// A rule whose columns the update left as they were cannot be newly
        /// violated by it, so it is not checked. A row keeps its key; refusing
        /// the statement because some other row already shares that key (one
        /// admitted by an engine that did not check rows on disk) would make
        /// the row impossible to update at all, including to repair it.
        pub(crate) fn enforce_updated_row_uniqueness(
            &self,
            fields: &[(String, Value)],
            previous: Option<&[(String, Value)]>,
            exclude_id: Option<crate::storage::EntityId>,
        ) -> RedDBResult<()> {
            let Some(previous) = previous else {
                return self.enforce_row_uniqueness(fields, exclude_id);
            };
            let Some(contract) = self.db.collection_contract_arc(self.collection) else {
                return Ok(());
            };
            fn field_value<'r>(row: &'r [(String, Value)], column: &str) -> Option<&'r Value> {
                row.iter()
                    .find(|(name, _)| name == column)
                    .map(|(_, value)| value)
            }
            for rule in resolved_uniqueness_rules(&contract) {
                if rule
                    .columns
                    .iter()
                    .all(|column| field_value(fields, column) == field_value(previous, column))
                {
                    continue;
                }
                if let Some(conflict) = find_row_uniqueness_conflict(
                    self.runtime,
                    self.db,
                    self.collection,
                    fields,
                    Some(&rule.columns),
                    exclude_id,
                )? {
                    return Err(row_uniqueness_error(&conflict.rule, self.collection).into());
                }
            }
            Ok(())
        }

        /// Refuse an UPDATE that gives two of its own rows the same key. Each
        /// item is a new row and the fields that it replaces. The rows are not
        /// stored yet, so [`Self::enforce_updated_row_uniqueness`] can't see it.
        pub(crate) fn enforce_updated_rows_differ<'r>(
            &self,
            rows: impl Iterator<Item = (&'r crate::storage::UnifiedEntity, &'r [(String, Value)])>,
        ) -> RedDBResult<()> {
            let Some(contract) = self.db.collection_contract_arc(self.collection) else {
                return Ok(());
            };
            if contract.declared_model != crate::catalog::CollectionModel::TABLE {
                return Ok(());
            }
            let mut rules: Vec<_> = resolved_uniqueness_rules(&contract)
                .into_iter()
                .map(|rule| (rule, std::collections::HashSet::new()))
                .collect();
            for (entity, previous) in rows {
                let Some(row) = entity.data.as_row() else {
                    continue;
                };
                for (rule, keys) in &mut rules {
                    // A row that keeps its key takes no key of another row.
                    let mut kept = true;
                    let mut key = Vec::with_capacity(rule.columns.len());
                    for column in &rule.columns {
                        let value = row.get_field(column);
                        let previous = previous.iter().find(|(name, _)| name == column);
                        kept &= value == previous.map(|(_, value)| value);
                        if let Some(value) = value.filter(|value| **value != Value::Null) {
                            key.push(value_signature(value));
                        }
                    }
                    let complete = key.len() == rule.columns.len();
                    if complete && !kept && !keys.insert(key) {
                        return Err(row_uniqueness_error(rule, self.collection).into());
                    }
                }
            }
            Ok(())
        }

        pub(crate) fn has_row_uniqueness_target(&self, target: &[String]) -> bool {
            self.runtime.has_unique_target(self.collection, target)
                || self
                    .db
                    .collection_contract_arc(self.collection)
                    .is_some_and(|contract| {
                        resolved_uniqueness_rules(&contract)
                            .iter()
                            .any(|rule| uniqueness_columns_match(&rule.columns, target))
                    })
        }

        pub(crate) fn row_uniqueness_conflict_id(
            &self,
            fields: &[(String, Value)],
            target: Option<&[String]>,
        ) -> RedDBResult<Option<crate::storage::EntityId>> {
            let conflict = find_row_uniqueness_conflict(
                self.runtime,
                self.db,
                self.collection,
                fields,
                target,
                None,
            )?;
            if let Some(conflict) = conflict {
                return Ok(Some(conflict.entity_id));
            }
            self.runtime
                .unique_conflict_id(self.collection, fields, target)
        }

        pub(crate) fn has_row_uniqueness_conflict_with_rows(
            &self,
            fields: &[(String, Value)],
            existing_fields: &[Vec<(String, Value)>],
            target: Option<&[String]>,
        ) -> RedDBResult<bool> {
            if self.runtime.has_unique_batch_conflict(
                self.collection,
                fields,
                existing_fields,
                target,
            ) {
                return Ok(true);
            }
            let Some(contract) = self.db.collection_contract_arc(self.collection) else {
                return Ok(false);
            };
            if target.is_some_and(|target| {
                self.runtime.has_unique_target(self.collection, target)
                    && !resolved_uniqueness_rules(&contract)
                        .iter()
                        .any(|rule| uniqueness_columns_match(&rule.columns, target))
            }) {
                return Ok(false);
            }
            let existing_rows = existing_fields
                .iter()
                .enumerate()
                .map(|(index, fields)| ContractRow {
                    id: crate::storage::EntityId::new(index as u64 + 1),
                    fields: fields.iter().cloned().collect(),
                })
                .collect::<Vec<_>>();
            find_row_uniqueness_conflict_for_contract(
                &contract,
                self.collection,
                fields,
                &existing_rows,
                target,
                None,
            )
            .map(|conflict| conflict.is_some())
            .map_err(Into::into)
        }

        pub(crate) fn enforce_batch_uniqueness(
            &self,
            rows: &[Vec<(String, Value)>],
        ) -> RedDBResult<()> {
            enforce_row_batch_uniqueness(self.db, self.collection, rows)
        }

        /// Hoisted per-batch INSERT normalization, default TTL application,
        /// existing-row uniqueness checks, and within-batch uniqueness checks.
        ///
        /// Resolves `CollectionContract`, schema columns, uniqueness rules,
        /// timestamps, and MVCC snapshot state ONCE per batch instead of per row,
        /// eliminating per-row contract clones, `BTreeMap` allocations, and
        /// duplicate `uniqueness_rows` copies.
        pub(crate) fn normalize_and_check_insert_batch(
            &self,
            rows: &mut [crate::runtime::mutation::MutationRow],
        ) -> RedDBResult<()> {
            let default_ttl = self.default_ttl_plan();
            for row in rows.iter_mut() {
                default_ttl.apply(&mut row.metadata);
            }

            let Some(contract) = self.db.collection_contract_arc(self.collection) else {
                return Ok(());
            };

            let now_ms = current_unix_ms_u64();
            let default_time_ms = crate::runtime::sql_transaction_timestamp_ms();
            if let Some(mut normalizer) =
                InsertNormalizer::new(&contract, self.collection, now_ms, default_time_ms)?
            {
                if self.runtime.importing_dump(self.collection) {
                    normalizer = normalizer.keep_vector_lengths();
                }
                let keep_times =
                    contract.timestamps_enabled && self.runtime.importing_dump(self.collection);
                for row in rows.iter_mut() {
                    let mut fields = std::mem::take(&mut row.fields);
                    let mut times = Vec::new();
                    if keep_times {
                        (times, fields) = fields.into_iter().partition(|(name, _)| {
                            matches!(name.as_str(), "created_at" | "updated_at")
                        });
                    }
                    row.fields = normalizer.normalize(fields)?;
                    for (name, value) in times {
                        if let Some(slot) = row.fields.iter_mut().find(|(field, _)| *field == name)
                        {
                            slot.1 = value;
                        }
                    }
                }
            }

            if contract.declared_model != crate::catalog::CollectionModel::TABLE {
                return Ok(());
            }
            let rules = resolved_uniqueness_rules(&contract);
            if rules.is_empty() {
                return Ok(());
            }

            // VCS-versioned tables take the full snapshot-based conflict check.
            if self.runtime.vcs_is_versioned(self.collection)? {
                for row in rows.iter() {
                    enforce_row_uniqueness(
                        self.runtime,
                        self.db,
                        self.collection,
                        &row.fields,
                        None,
                    )?;
                }
                let borrowed: Vec<Vec<(String, Value)>> =
                    rows.iter().map(|r| r.fields.clone()).collect();
                return Ok(
                    reddb_engine::catalog::enforcement::enforce_row_batch_uniqueness_for_contract(
                        &contract,
                        self.collection,
                        &borrowed,
                    )?,
                );
            }

            let manager = self.db.store().get_collection(self.collection);
            let columns: Vec<Vec<String>> = rules.iter().map(|r| r.columns.clone()).collect();
            let snapshot_manager = self.runtime.snapshot_manager();
            let own_xids = self.runtime.own_transaction_xids();
            let reserves_key = |entity: &crate::storage::UnifiedEntity| {
                snapshot_manager.row_reserves_unique_key(entity.xmin, entity.xmax, &own_xids)
            };
            let has_backing = manager.as_ref().is_some_and(|m| m.has_backing());
            let has_existing_rows = manager
                .as_ref()
                .is_some_and(|m| m.count() > 0 || m.has_backing());
            let has_unique_target: Vec<bool> = rules
                .iter()
                .map(|r| self.runtime.has_unique_target(self.collection, &r.columns))
                .collect();
            let cold_rules: Vec<bool> = has_unique_target
                .iter()
                .map(|&covered| has_backing && !covered)
                .collect();

            let check_intra_batch = rows.len() > 1;
            let mut batch_seen: Vec<std::collections::HashMap<String, usize>> = if check_intra_batch
            {
                rules
                    .iter()
                    .map(|_| std::collections::HashMap::with_capacity(rows.len()))
                    .collect()
            } else {
                Vec::new()
            };
            let mut signatures: Vec<String> = Vec::with_capacity(rules.len().max(1));
            let mut batch_sig_buf = String::new();

            for (row_index, row) in rows.iter().enumerate() {
                for (key_index, rule) in rules.iter().enumerate() {
                    signatures.clear();
                    if check_intra_batch {
                        batch_sig_buf.clear();
                    }
                    let need_signatures = check_intra_batch || !has_unique_target[key_index];
                    let mut skip_rule = false;
                    for (ci, column) in rule.columns.iter().enumerate() {
                        match row
                            .fields
                            .iter()
                            .rev()
                            .find(|(name, _)| name == column)
                            .map(|(_, value)| value)
                        {
                            Some(Value::Null) | None if rule.primary_key => {
                                return Err(crate::RedDBError::Query(format!(
                                    "primary key '{}' in collection '{}' requires non-null column '{}'",
                                    rule.name, self.collection, column
                                )));
                            }
                            Some(Value::Null) | None => {
                                skip_rule = true;
                                break;
                            }
                            Some(value) => {
                                if need_signatures {
                                    let sig = value_signature(value);
                                    if check_intra_batch {
                                        if ci > 0 {
                                            batch_sig_buf.push('|');
                                        }
                                        batch_sig_buf.push_str(column);
                                        batch_sig_buf.push('=');
                                        batch_sig_buf.push_str(&sig);
                                    }
                                    signatures.push(sig);
                                }
                            }
                        }
                    }
                    if skip_rule {
                        continue;
                    }
                    if has_existing_rows {
                        if has_unique_target[key_index] {
                            if self
                                .runtime
                                .unique_conflict_id_excluding(
                                    self.collection,
                                    &row.fields,
                                    Some(&rule.columns),
                                    None,
                                )?
                                .is_some()
                            {
                                return Err(row_uniqueness_error(rule, self.collection).into());
                            }
                        } else if let Some(ref mgr) = manager {
                            if mgr
                                .find_unique_key_conflict(
                                    &columns,
                                    key_index,
                                    &signatures,
                                    None,
                                    &reserves_key,
                                )
                                .is_some()
                            {
                                return Err(row_uniqueness_error(rule, self.collection).into());
                            }
                        }
                    }
                    if cold_rules[key_index]
                        && self
                            .runtime
                            .cold_constraint_conflict(
                                self.collection,
                                &rule.columns,
                                &row.fields,
                                &signatures,
                                None,
                            )?
                            .is_some()
                    {
                        return Err(row_uniqueness_error(rule, self.collection).into());
                    }
                    if check_intra_batch {
                        if let Some(previous_index) =
                            batch_seen[key_index].insert(batch_sig_buf.clone(), row_index)
                        {
                            return Err(crate::RedDBError::Query(format!(
                                "batch insert violates uniqueness rule '{}' in collection '{}' between rows {} and {}",
                                rule.name,
                                self.collection,
                                previous_index + 1,
                                row_index + 1
                            )));
                        }
                    }
                }
            }
            Ok(())
        }

        /// Normalize a single columnar row in place against the table contract
        /// without touching storage or uniqueness indexes. Returns `Ok(true)`
        /// when normalization succeeded in place, or `Ok(false)` when features
        /// like default TTL, managed timestamps, generated columns, or `CHECK`
        /// expressions require the named-row fallback.
        pub(crate) fn normalize_columnar_single_row_in_place(
            &self,
            schema: &[String],
            row: &mut Vec<Value>,
        ) -> RedDBResult<bool> {
            self.normalize_columnar_rows_in_place(schema, std::slice::from_mut(row))
        }

        /// Bring rows that name only some columns, or name them in another
        /// order, to the order of the table, with the defaults. Returns the
        /// columns they have then. `None` when the rows are complete or when the
        /// named-row path has to decide; then they are unchanged.
        pub(crate) fn complete_columnar_rows(
            &self,
            names: &[String],
            rows: &mut [Vec<Value>],
        ) -> RedDBResult<Option<Vec<String>>> {
            let Some(contract) = self.db.collection_contract_arc(self.collection) else {
                return Ok(None);
            };
            let declared = &contract.declared_columns;
            if declared.len() == names.len()
                && declared
                    .iter()
                    .zip(names)
                    .all(|(column, name)| column.name == *name)
            {
                return Ok(None);
            }
            let default_time_ms = crate::runtime::sql_transaction_timestamp_ms();
            let now_ms = current_unix_ms_u64();
            match InsertNormalizer::new(&contract, self.collection, now_ms, default_time_ms)? {
                Some(normalizer) => Ok(normalizer.complete_columnar_rows(names, rows)?),
                None => Ok(None),
            }
        }

        /// Normalize a batch of columnar rows in place against the table
        /// contract without touching storage or uniqueness indexes, enabling
        /// lock-free parallel normalization across cores (`M-14`).
        pub(crate) fn normalize_columnar_rows_in_place(
            &self,
            schema: &[String],
            rows: &mut [Vec<Value>],
        ) -> RedDBResult<bool> {
            if self.default_ttl_plan().ttl_ms.is_some() {
                return Ok(false);
            }
            let Some(contract) = self.db.collection_contract_arc(self.collection) else {
                return Ok(true);
            };
            let now_ms = current_unix_ms_u64();
            let default_time_ms = crate::runtime::sql_transaction_timestamp_ms();
            if let Some(normalizer) =
                InsertNormalizer::new(&contract, self.collection, now_ms, default_time_ms)?
            {
                return Ok(normalizer.normalize_columnar_batch(schema, rows)?);
            }
            Ok(true)
        }

        /// Direct columnar normalization & uniqueness admission for uniform
        /// table batches (e.g. PGWire `COPY ... FROM STDIN`). Returns
        /// `Ok(true)` when handled completely in place, or `Ok(false)` when
        /// features such as default TTL, VCS, managed timestamps, generated
        /// columns, or `CHECK` expressions require the named-row fallback.
        pub(crate) fn normalize_and_check_columnar_batch(
            &self,
            schema: &[String],
            rows: &mut [Vec<Value>],
        ) -> RedDBResult<bool> {
            if self.default_ttl_plan().ttl_ms.is_some() {
                return Ok(false);
            }
            let Some(contract) = self.db.collection_contract_arc(self.collection) else {
                return Ok(true);
            };
            let now_ms = current_unix_ms_u64();
            let default_time_ms = crate::runtime::sql_transaction_timestamp_ms();
            if let Some(normalizer) =
                InsertNormalizer::new(&contract, self.collection, now_ms, default_time_ms)?
            {
                if !normalizer.normalize_columnar_batch(schema, rows)? {
                    return Ok(false);
                }
            }
            if contract.declared_model != crate::catalog::CollectionModel::TABLE {
                return Ok(true);
            }
            let rules = resolved_uniqueness_rules(&contract);
            if rules.is_empty() {
                return Ok(true);
            }
            if self.runtime.vcs_is_versioned(self.collection)? {
                return Ok(false);
            }

            let manager = self.db.store().get_collection(self.collection);
            let has_backing = manager.as_ref().is_some_and(|m| m.has_backing());
            let has_existing_rows = manager
                .as_ref()
                .is_some_and(|m| m.count() > 0 || m.has_backing());
            // When the table already has rows, fall back only for cold-backed
            // rules that lack a unique index; existing resident rows use the
            // exact same `find_unique_key_conflict` check below.
            let rule_slots: Vec<Vec<Option<usize>>> = rules
                .iter()
                .map(|r| {
                    r.columns
                        .iter()
                        .map(|col| schema.iter().rposition(|s| s == col))
                        .collect()
                })
                .collect();
            let columns: Vec<Vec<String>> = if has_existing_rows {
                rules.iter().map(|r| r.columns.clone()).collect()
            } else {
                Vec::new()
            };
            let has_unique_target: Vec<bool> = rules
                .iter()
                .map(|r| self.runtime.has_unique_target(self.collection, &r.columns))
                .collect();
            let cold_rules: Vec<bool> = has_unique_target
                .iter()
                .map(|&covered| has_backing && !covered)
                .collect();
            if cold_rules.iter().any(|&c| c) {
                return Ok(false);
            }

            let snapshot_manager = has_existing_rows.then(|| self.runtime.snapshot_manager());
            let own_xids = has_existing_rows.then(|| self.runtime.own_transaction_xids());
            let check_intra_batch = rows.len() > 1;

            for (key_index, rule) in rules.iter().enumerate() {
                let slots = &rule_slots[key_index];
                let single_slot = if slots.len() == 1 { slots[0] } else { None };
                // Hoist the existing-row check for single-column unique-indexed rules
                // out of the per-row loop (1 read lock instead of N x 6 locks).
                if let Some(slot) = single_slot {
                    if has_existing_rows
                        && has_unique_target[key_index]
                        && self
                            .runtime
                            .unique_conflict_for_columnar_column(
                                self.collection,
                                &rule.columns[0],
                                slot,
                                rows,
                            )?
                            .is_some()
                    {
                        return Err(row_uniqueness_error(rule, self.collection).into());
                    }
                }
                // Monotonic i64 fast path: zero allocation & zero SipHash while
                // integer/bigint keys strictly increase; lazily materializes
                // HashMap<i64, usize> (or byte map) only on out-of-order / non-int rows.
                enum SingleIntraBatch {
                    Disabled,
                    MonotonicI64(Option<(i64, usize)>),
                    MapI64(std::collections::HashMap<i64, usize>),
                    MapBytes(std::collections::HashMap<Vec<u8>, usize>),
                }
                let mut single_intra = if check_intra_batch && single_slot.is_some() {
                    SingleIntraBatch::MonotonicI64(None)
                } else {
                    SingleIntraBatch::Disabled
                };
                let mut seen_bytes: std::collections::HashMap<Vec<u8>, usize> =
                    if check_intra_batch && single_slot.is_none() {
                        std::collections::HashMap::with_capacity(rows.len())
                    } else {
                        std::collections::HashMap::new()
                    };
                let mut signatures: Vec<String> = Vec::with_capacity(slots.len());
                let mut key_buf: Vec<u8> = Vec::new();
                let mut stack = [0u8; 16];

                for (row_index, row) in rows.iter().enumerate() {
                    if let Some(slot) = single_slot {
                        let value = row.get(slot);
                        match value {
                            Some(Value::Null) | None if rule.primary_key => {
                                return Err(crate::RedDBError::Query(format!(
                                    "primary key '{}' in collection '{}' requires non-null column '{}'",
                                    rule.name, self.collection, rule.columns[0]
                                )));
                            }
                            Some(Value::Null) | None => continue,
                            Some(val) => {
                                if has_existing_rows && !has_unique_target[key_index] {
                                    signatures.clear();
                                    signatures.push(value_signature(val));
                                    if let (Some(ref mgr), Some(ref snaps), Some(ref own)) =
                                        (&manager, &snapshot_manager, &own_xids)
                                    {
                                        if mgr
                                            .find_unique_key_conflict(
                                                &columns,
                                                key_index,
                                                &signatures,
                                                None,
                                                &|entity| {
                                                    snaps.row_reserves_unique_key(
                                                        entity.xmin,
                                                        entity.xmax,
                                                        own,
                                                    )
                                                },
                                            )
                                            .is_some()
                                        {
                                            return Err(row_uniqueness_error(
                                                rule,
                                                self.collection,
                                            )
                                            .into());
                                        }
                                    }
                                }
                                match &mut single_intra {
                                    SingleIntraBatch::Disabled => {}
                                    SingleIntraBatch::MonotonicI64(max_seen) => match *val {
                                        Value::BigInt(n) | Value::Integer(n) => {
                                            if let Some((prev_n, prev_idx)) = *max_seen {
                                                if n > prev_n {
                                                    *max_seen = Some((n, row_index));
                                                } else if n == prev_n {
                                                    return Err(crate::RedDBError::Query(format!(
                                                        "batch insert violates uniqueness rule '{}' in collection '{}' between rows {} and {}",
                                                        rule.name,
                                                        self.collection,
                                                        prev_idx + 1,
                                                        row_index + 1
                                                    )));
                                                } else {
                                                    let mut map =
                                                        std::collections::HashMap::with_capacity(
                                                            rows.len(),
                                                        );
                                                    for (p_idx, prior) in
                                                        rows[..row_index].iter().enumerate()
                                                    {
                                                        if let Some(
                                                            Value::BigInt(p) | Value::Integer(p),
                                                        ) = prior.get(slot)
                                                        {
                                                            map.insert(*p, p_idx);
                                                        }
                                                    }
                                                    if let Some(prev) = map.insert(n, row_index) {
                                                        return Err(crate::RedDBError::Query(
                                                            format!(
                                                                "batch insert violates uniqueness rule '{}' in collection '{}' between rows {} and {}",
                                                                rule.name,
                                                                self.collection,
                                                                prev + 1,
                                                                row_index + 1
                                                            ),
                                                        ));
                                                    }
                                                    single_intra = SingleIntraBatch::MapI64(map);
                                                }
                                            } else {
                                                *max_seen = Some((n, row_index));
                                            }
                                        }
                                        _ => {
                                            let mut map = std::collections::HashMap::with_capacity(
                                                rows.len(),
                                            );
                                            for (p_idx, prior) in
                                                rows[..row_index].iter().enumerate()
                                            {
                                                if let Some(p) = prior.get(slot) {
                                                    if !matches!(p, Value::Null) {
                                                        let mut b = Vec::with_capacity(17);
                                                        b.push(value_type_tag(p));
                                                        let enc =
                                                            crate::runtime::value_to_bytes_cow(
                                                                p, &mut stack,
                                                            );
                                                        b.extend_from_slice(&enc);
                                                        map.insert(b, p_idx);
                                                    }
                                                }
                                            }
                                            key_buf.clear();
                                            key_buf.push(value_type_tag(val));
                                            let enc =
                                                crate::runtime::value_to_bytes_cow(val, &mut stack);
                                            key_buf.extend_from_slice(&enc);
                                            if let Some(prev) =
                                                map.insert(key_buf.clone(), row_index)
                                            {
                                                return Err(crate::RedDBError::Query(format!(
                                                    "batch insert violates uniqueness rule '{}' in collection '{}' between rows {} and {}",
                                                    rule.name,
                                                    self.collection,
                                                    prev + 1,
                                                    row_index + 1
                                                )));
                                            }
                                            single_intra = SingleIntraBatch::MapBytes(map);
                                        }
                                    },
                                    SingleIntraBatch::MapI64(map_i64) => match *val {
                                        Value::BigInt(n) | Value::Integer(n) => {
                                            if let Some(prev) = map_i64.insert(n, row_index) {
                                                return Err(crate::RedDBError::Query(format!(
                                                    "batch insert violates uniqueness rule '{}' in collection '{}' between rows {} and {}",
                                                    rule.name,
                                                    self.collection,
                                                    prev + 1,
                                                    row_index + 1
                                                )));
                                            }
                                        }
                                        _ => {
                                            let mut map = std::collections::HashMap::with_capacity(
                                                map_i64.len() + rows.len() - row_index,
                                            );
                                            for (&k, &idx) in map_i64.iter() {
                                                let mut b = Vec::with_capacity(9);
                                                b.push(1);
                                                b.extend_from_slice(&k.to_le_bytes());
                                                map.insert(b, idx);
                                            }
                                            key_buf.clear();
                                            key_buf.push(value_type_tag(val));
                                            let enc =
                                                crate::runtime::value_to_bytes_cow(val, &mut stack);
                                            key_buf.extend_from_slice(&enc);
                                            if let Some(prev) =
                                                map.insert(key_buf.clone(), row_index)
                                            {
                                                return Err(crate::RedDBError::Query(format!(
                                                    "batch insert violates uniqueness rule '{}' in collection '{}' between rows {} and {}",
                                                    rule.name,
                                                    self.collection,
                                                    prev + 1,
                                                    row_index + 1
                                                )));
                                            }
                                            single_intra = SingleIntraBatch::MapBytes(map);
                                        }
                                    },
                                    SingleIntraBatch::MapBytes(map_bytes) => {
                                        key_buf.clear();
                                        key_buf.push(value_type_tag(val));
                                        let enc =
                                            crate::runtime::value_to_bytes_cow(val, &mut stack);
                                        key_buf.extend_from_slice(&enc);
                                        if let Some(prev) =
                                            map_bytes.insert(key_buf.clone(), row_index)
                                        {
                                            return Err(crate::RedDBError::Query(format!(
                                                "batch insert violates uniqueness rule '{}' in collection '{}' between rows {} and {}",
                                                rule.name,
                                                self.collection,
                                                prev + 1,
                                                row_index + 1
                                            )));
                                        }
                                    }
                                }
                            }
                        }
                        continue;
                    }

                    // Composite uniqueness rule.
                    signatures.clear();
                    key_buf.clear();
                    let mut skip_rule = false;
                    for (ci, slot_opt) in slots.iter().enumerate() {
                        let val = slot_opt.and_then(|s| row.get(s));
                        match val {
                            Some(Value::Null) | None if rule.primary_key => {
                                return Err(crate::RedDBError::Query(format!(
                                    "primary key '{}' in collection '{}' requires non-null column '{}'",
                                    rule.name, self.collection, rule.columns[ci]
                                )));
                            }
                            Some(Value::Null) | None => {
                                skip_rule = true;
                                break;
                            }
                            Some(v) => {
                                if has_existing_rows {
                                    signatures.push(value_signature(v));
                                }
                                if check_intra_batch {
                                    key_buf.push(value_type_tag(v));
                                    let encoded = crate::runtime::value_to_bytes_cow(v, &mut stack);
                                    key_buf
                                        .extend_from_slice(&(encoded.len() as u32).to_le_bytes());
                                    key_buf.extend_from_slice(&encoded);
                                }
                            }
                        }
                    }
                    if skip_rule {
                        continue;
                    }
                    if has_existing_rows {
                        if let (Some(ref mgr), Some(ref snaps), Some(ref own)) =
                            (&manager, &snapshot_manager, &own_xids)
                        {
                            if mgr
                                .find_unique_key_conflict(
                                    &columns,
                                    key_index,
                                    &signatures,
                                    None,
                                    &|entity| {
                                        snaps.row_reserves_unique_key(entity.xmin, entity.xmax, own)
                                    },
                                )
                                .is_some()
                            {
                                return Err(row_uniqueness_error(rule, self.collection).into());
                            }
                        }
                    }
                    if check_intra_batch {
                        if let Some(prev) = seen_bytes.insert(key_buf.clone(), row_index) {
                            return Err(crate::RedDBError::Query(format!(
                                "batch insert violates uniqueness rule '{}' in collection '{}' between rows {} and {}",
                                rule.name,
                                self.collection,
                                prev + 1,
                                row_index + 1
                            )));
                        }
                    }
                }
            }
            Ok(true)
        }

        pub(crate) fn requires_uniqueness_check(&self, modified_columns: &[String]) -> bool {
            row_update_requires_uniqueness_check(self.db, self.collection, modified_columns)
        }
    }
}

fn value_type_tag(value: &Value) -> u8 {
    match value {
        Value::Null => 0,
        Value::Boolean(_) => 1,
        Value::Integer(_) | Value::BigInt(_) => 2,
        Value::UnsignedInteger(_) => 3,
        Value::Float(_) => 4,
        Value::Text(_) => 5,
        Value::Uuid(_) => 6,
        Value::Timestamp(_) => 7,
        Value::Json(_) => 8,
        _ => 9,
    }
}

pub(crate) use write_adapter::CollectionContractWriteEnforcer;

fn normalize_row_fields_for_contract_with_mode(
    db: &crate::storage::unified::devx::RedDB,
    collection: &str,
    fields: Vec<(String, Value)>,
    mode: NormalizeMode,
) -> RedDBResult<Vec<(String, Value)>> {
    let Some(contract) = db.collection_contract(collection) else {
        return Ok(fields);
    };
    Ok(normalize_row_fields_for_contract_with_default_time(
        &contract,
        collection,
        fields,
        mode,
        current_unix_ms_u64(),
        crate::runtime::sql_transaction_timestamp_ms(),
    )?)
}

fn current_unix_ms_u64() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// Hold across validation and installation, not for the transaction lifetime.
/// Unconstrained collections do not acquire this gate. Pending rows themselves
/// reserve keys until their creator/deleter's outcome is known.
///
/// Lock hierarchy (strictly ascending, cycle-free):
///   `serial` -> `stripe_gate` -> `stripes[i]` -> `updates`, all before the
///   topology of the collection. `runtime::lock_order` has the whole order.
///
/// Exclusive collection-wide callers (`lock()`) take `serial` -> `stripe_gate.write()` -> `updates.write()`.
/// Single-PK striped inserts (`lock_pk_stripe(h)`) take `stripe_gate.read()` -> `stripes[h & 63].lock()` -> `updates.read()`,
/// and a batch (`lock_pk_stripes`) takes several stripes in ascending order,
/// allowing concurrent inserts on distinct primary keys to execute in parallel while
/// strictly serializing duplicate-PK races and fencing against batch/composite/DDL operations.
pub(crate) struct RowConstraintLock {
    serial: std::sync::Arc<parking_lot::ReentrantMutex<()>>,
    stripe_gate: std::sync::Arc<parking_lot::RwLock<()>>,
    stripes: std::sync::Arc<
        [reddb_engine::storage::manager::CachePaddedMutex;
            reddb_engine::storage::manager::ROW_CONSTRAINT_STRIPES],
    >,
    updates: std::sync::Arc<parking_lot::RwLock<()>>,
}

pub(crate) struct RowConstraintGuard<'a> {
    // Dropped top-to-bottom (LIFO inverse of acquisition order).
    _updates: Option<parking_lot::RwLockWriteGuard<'a, ()>>,
    _stripe_gate: Option<parking_lot::RwLockWriteGuard<'a, ()>>,
    _serial: parking_lot::ReentrantMutexGuard<'a, ()>,
}

pub(crate) struct RowConstraintStripeGuard<'a> {
    // Dropped top-to-bottom (LIFO inverse of acquisition order).
    _updates: parking_lot::RwLockReadGuard<'a, ()>,
    _stripe: parking_lot::MutexGuard<'a, ()>,
    _stripe_gate: parking_lot::RwLockReadGuard<'a, ()>,
}

/// The locks of several keys, see [`RowConstraintLock::lock_pk_stripes`].
pub(crate) struct RowConstraintStripesGuard<'a> {
    // Dropped top-to-bottom (LIFO inverse of acquisition order).
    _updates: parking_lot::RwLockReadGuard<'a, ()>,
    _stripes: Vec<parking_lot::MutexGuard<'a, ()>>,
    _stripe_gate: parking_lot::RwLockReadGuard<'a, ()>,
}

/// Hash a normalized primary-key value into one of `ROW_CONSTRAINT_STRIPES`
/// buckets using the exact canonical byte encoding of the hash index so any
/// two colliding keys map to the same stripe.
pub(crate) fn pk_value_stripe(value: &Value) -> usize {
    let mut stack = [0u8; 16];
    let bytes = crate::runtime::value_to_bytes_cow(value, &mut stack);
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for &b in bytes.as_ref() {
        h ^= u64::from(b);
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    }
    // Murmur3 avalanche finalizer so sequential integer PKs spread evenly.
    h ^= h >> 33;
    h = h.wrapping_mul(0xff51_afd7_ed55_8ccd);
    h ^= h >> 33;
    (h as usize) & (reddb_engine::storage::manager::ROW_CONSTRAINT_STRIPES - 1)
}

impl RowConstraintLock {
    /// Whether both lock the same rows.
    pub(crate) fn is_same(&self, other: &Self) -> bool {
        std::sync::Arc::ptr_eq(&self.serial, &other.serial)
    }

    pub(crate) fn lock(&self) -> RowConstraintGuard<'_> {
        // The outer constraint holder already fences concurrent point
        // updates and PK-striped inserts. INSERT ... ON CONFLICT can enter
        // this lock recursively.
        let outer = !self.serial.is_owned_by_current_thread();
        if outer {
            crate::runtime::lock_order::check_first("the row constraint lock");
            crate::runtime::insert_table_lock::note();
        }
        let serial = self.serial.lock();
        let stripe_gate = outer.then(|| self.stripe_gate.write());
        let updates = outer.then(|| self.updates.write());
        RowConstraintGuard {
            _updates: updates,
            _stripe_gate: stripe_gate,
            _serial: serial,
        }
    }

    pub(crate) fn lock_pk_stripe(&self, stripe: usize) -> Option<RowConstraintStripeGuard<'_>> {
        if self.serial.is_owned_by_current_thread() {
            return None;
        }
        crate::runtime::lock_order::check_first("the row constraint lock");
        let stripe_gate = self.stripe_gate.read();
        let idx = stripe & (reddb_engine::storage::manager::ROW_CONSTRAINT_STRIPES - 1);
        let stripe_guard = self.stripes[idx].lock();
        let updates = self.updates.read();
        Some(RowConstraintStripeGuard {
            _updates: updates,
            _stripe: stripe_guard,
            _stripe_gate: stripe_gate,
        })
    }

    /// [`Self::lock_pk_stripe`] for all keys of a batch: bit `i` of `stripes`
    /// stands for stripe `i`. They are taken in ascending order, so two batches
    /// never wait for each other.
    pub(crate) fn lock_pk_stripes(&self, stripes: u64) -> Option<RowConstraintStripesGuard<'_>> {
        const { assert!(reddb_engine::storage::manager::ROW_CONSTRAINT_STRIPES == 64) };
        if self.serial.is_owned_by_current_thread() {
            return None;
        }
        crate::runtime::lock_order::check_first("the row constraint lock");
        let stripe_gate = self.stripe_gate.read();
        let stripe_guards = (0..64)
            .filter(|stripe| stripes & (1 << stripe) != 0)
            .map(|stripe| self.stripes[stripe].lock())
            .collect();
        let updates = self.updates.read();
        Some(RowConstraintStripesGuard {
            _updates: updates,
            _stripes: stripe_guards,
            _stripe_gate: stripe_gate,
        })
    }

    pub(crate) fn lock_for_point_update(&self) -> Option<parking_lot::RwLockReadGuard<'_, ()>> {
        (!self.serial.is_owned_by_current_thread()).then(|| self.updates.read())
    }

    /// Then no other thread writes a row of the table until it is given back.
    pub(crate) fn held_by_this_thread(&self) -> bool {
        self.serial.is_owned_by_current_thread()
    }

    pub(crate) fn protects(&self, gate: &std::sync::Arc<parking_lot::RwLock<()>>) -> bool {
        std::sync::Arc::ptr_eq(&self.updates, gate)
    }
}

pub(crate) fn row_constraint_lock(
    runtime: &crate::RedDBRuntime,
    collection: &str,
) -> Option<RowConstraintLock> {
    let db = runtime.db();
    let constrained = db
        .collection_contract_arc(collection)
        .is_some_and(|contract| {
            contract.declared_model == crate::catalog::CollectionModel::TABLE
                && !resolved_uniqueness_rules(&contract).is_empty()
        });
    if !constrained && !runtime.index_store_ref().has_unique_index(collection) {
        return None;
    }
    db.store()
        .get_collection(collection)
        .map(|manager| RowConstraintLock {
            serial: manager.row_constraint_lock(),
            stripe_gate: manager.row_constraint_stripe_gate(),
            stripes: manager.row_constraint_stripes(),
            updates: manager.row_update_gate(),
        })
}

/// Fast-path lock constructor when the caller already resolved the table's
/// `SegmentManager` and knows it carries a constraint.
pub(crate) fn row_constraint_lock_for_manager(
    manager: &reddb_engine::storage::manager::SegmentManager,
) -> RowConstraintLock {
    RowConstraintLock {
        serial: manager.row_constraint_lock(),
        stripe_gate: manager.row_constraint_stripe_gate(),
        stripes: manager.row_constraint_stripes(),
        updates: manager.row_update_gate(),
    }
}

fn enforce_row_uniqueness(
    runtime: &crate::RedDBRuntime,
    db: &crate::storage::unified::devx::RedDB,
    collection: &str,
    fields: &[(String, Value)],
    exclude_id: Option<crate::storage::EntityId>,
) -> RedDBResult<()> {
    if let Some(conflict) =
        find_row_uniqueness_conflict(runtime, db, collection, fields, None, exclude_id)?
    {
        return Err(row_uniqueness_error(&conflict.rule, collection).into());
    }
    Ok(())
}

fn find_row_uniqueness_conflict(
    runtime: &crate::RedDBRuntime,
    db: &crate::storage::unified::devx::RedDB,
    collection: &str,
    fields: &[(String, Value)],
    target: Option<&[String]>,
    exclude_id: Option<crate::storage::EntityId>,
) -> RedDBResult<Option<UniquenessConflict>> {
    let Some(contract) = db.collection_contract_arc(collection) else {
        return Ok(None);
    };
    if contract.declared_model != crate::catalog::CollectionModel::TABLE
        || resolved_uniqueness_rules(&contract).is_empty()
    {
        return Ok(None);
    }
    let Some(manager) = db.store().get_collection(collection) else {
        return Ok(None);
    };
    if runtime.vcs_is_versioned(collection)? {
        let (snapshot, _retention) = runtime.native_read_snapshot()?;
        let mut rows = Vec::new();
        manager.try_for_each_entity(usize::MAX, |entity| {
            if reddb_engine::transaction::read::entity_reserves_unique_key(&snapshot, entity) {
                if let Some(row) = entity.data.as_row() {
                    rows.push(ContractRow {
                        id: entity.id,
                        fields: row
                            .iter_fields()
                            .map(|(name, value)| (name.to_string(), value.clone()))
                            .collect(),
                    });
                }
            }
            true
        })?;
        return Ok(find_row_uniqueness_conflict_for_contract(
            &contract, collection, fields, &rows, target, exclude_id,
        )?);
    }
    let rules = resolved_uniqueness_rules(&contract);
    let columns: Vec<Vec<String>> = rules.iter().map(|rule| rule.columns.clone()).collect();
    if let Some(target) = target {
        if !rules
            .iter()
            .any(|rule| uniqueness_columns_match(&rule.columns, target))
            && !runtime.has_unique_target(collection, target)
        {
            return Err(crate::RedDBError::Query(format!(
                "no unique or primary-key constraint on collection '{}' matches ON CONFLICT ({})",
                collection,
                target.join(", ")
            )));
        }
    }
    let input_fields: std::collections::BTreeMap<&str, &Value> = fields
        .iter()
        .map(|(name, value)| (name.as_str(), value))
        .collect();
    let snapshot_manager = runtime.snapshot_manager();
    let own_xids = runtime.own_transaction_xids();
    let reserves_key = |entity: &crate::storage::UnifiedEntity| {
        snapshot_manager.row_reserves_unique_key(entity.xmin, entity.xmax, &own_xids)
    };
    for (key_index, rule) in rules.into_iter().enumerate() {
        if target.is_some_and(|target| !uniqueness_columns_match(&rule.columns, target)) {
            continue;
        }
        let mut signatures = Vec::new();
        let mut skip_rule = false;
        for column in &rule.columns {
            match input_fields.get(column.as_str()).copied() {
                Some(Value::Null) | None if rule.primary_key => {
                    return Err(crate::RedDBError::Query(format!(
                        "primary key '{}' in collection '{}' requires non-null column '{}'",
                        rule.name, collection, column
                    )));
                }
                Some(Value::Null) | None => {
                    skip_rule = true;
                    break;
                }
                Some(value) => signatures.push(value_signature(value)),
            }
        }
        if skip_rule {
            continue;
        }
        if runtime.has_unique_target(collection, &rule.columns) {
            if let Some(entity_id) = runtime.unique_conflict_id_excluding(
                collection,
                fields,
                Some(&rule.columns),
                exclude_id,
            )? {
                return Ok(Some(UniquenessConflict { rule, entity_id }));
            }
            continue;
        }
        if let Some(entity_id) = manager.find_unique_key_conflict(
            &columns,
            key_index,
            &signatures,
            exclude_id,
            &reserves_key,
        ) {
            return Ok(Some(UniquenessConflict { rule, entity_id }));
        }
        // The probe above only sees rows still in memory. A unique index over
        // these columns admits rows on disk itself; without one, look there.
        if manager.has_backing() {
            if let Some(entity_id) = runtime.cold_constraint_conflict(
                collection,
                &rule.columns,
                fields,
                &signatures,
                exclude_id,
            )? {
                return Ok(Some(UniquenessConflict { rule, entity_id }));
            }
        }
    }
    Ok(None)
}

fn enforce_row_batch_uniqueness(
    db: &crate::storage::unified::devx::RedDB,
    collection: &str,
    rows: &[Vec<(String, Value)>],
) -> RedDBResult<()> {
    let Some(contract) = db.collection_contract_arc(collection) else {
        return Ok(());
    };
    Ok(
        reddb_engine::catalog::enforcement::enforce_row_batch_uniqueness_for_contract(
            &contract, collection, rows,
        )?,
    )
}

fn row_update_requires_uniqueness_check(
    db: &crate::storage::unified::devx::RedDB,
    collection: &str,
    modified_columns: &[String],
) -> bool {
    if modified_columns.is_empty() {
        return false;
    }

    let Some(contract) = db.collection_contract(collection) else {
        return false;
    };
    if contract.declared_model != crate::catalog::CollectionModel::TABLE {
        return false;
    }

    let rules = resolved_uniqueness_rules(&contract);
    if rules.is_empty() {
        return false;
    }

    rules.iter().any(|rule| {
        rule.columns.iter().any(|column| {
            modified_columns
                .iter()
                .any(|modified| modified.eq_ignore_ascii_case(column))
        })
    })
}

pub(crate) fn build_row_update_contract_plan(
    db: &crate::storage::unified::devx::RedDB,
    collection: &str,
) -> RedDBResult<Option<RowUpdateContractPlan>> {
    let Some(contract) = db.collection_contract_arc(collection) else {
        return Ok(None);
    };

    Ok(Some(build_row_update_contract_plan_for_contract(
        &contract,
    )?))
}

pub(crate) fn normalize_declared_value(
    context: &str,
    name: &str,
    sql_type: &reddb_types::SqlTypeName,
    value: Value,
) -> RedDBResult<Value> {
    Ok(
        reddb_engine::catalog::enforcement::normalize_declared_value(
            context, name, sql_type, value,
        )?,
    )
}
pub(crate) fn normalize_row_update_assignment_with_plan(
    collection: &str,
    column: &str,
    value: Value,
    plan: Option<&RowUpdateContractPlan>,
) -> RedDBResult<Value> {
    Ok(
        reddb_engine::catalog::enforcement::normalize_row_update_assignment_with_plan(
            collection, column, value, plan,
        )?,
    )
}
pub(crate) fn normalize_row_update_value_for_rule(
    collection: &str,
    value: Value,
    rule: Option<&RowUpdateColumnRule>,
) -> RedDBResult<Value> {
    Ok(
        reddb_engine::catalog::enforcement::normalize_row_update_value_for_rule(
            collection, value, rule,
        )?,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::{CollectionModel, SchemaMode};
    use crate::physical::ContractOrigin;
    use reddb_types::{ColumnDef, Constraint, ConstraintType, DataType, TableDef};

    fn table_contract(schema_mode: SchemaMode) -> CollectionContract {
        let mut table_def = TableDef::new("people");
        table_def
            .columns
            .push(ColumnDef::new("name", DataType::Text));
        CollectionContract {
            graph_contract: None,
            name: "people".to_string(),
            description: None,
            description_generated: false,
            declared_model: CollectionModel::TABLE,
            schema_mode,
            origin: ContractOrigin::Explicit,
            version: 1,
            created_at_unix_ms: 0,
            updated_at_unix_ms: 0,
            default_ttl_ms: None,
            vector_dimension: None,
            vector_metric: None,
            vector_index_strategy: crate::catalog::VectorIndexStrategy::Standard,
            context_index_fields: Vec::new(),
            declared_columns: Vec::new(),
            table_def: Some(table_def),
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

    #[test]
    fn schema_modes_decide_whether_undeclared_row_fields_are_allowed() {
        let cases = [
            (SchemaMode::Strict, false),
            (SchemaMode::SemiStructured, true),
            (SchemaMode::Dynamic, true),
        ];

        for (mode, allowed) in cases {
            let contract = table_contract(mode);
            let result = CollectionContractEnforcer::new(&contract)
                .normalize_insert_at(vec![("nickname".to_string(), Value::Text("Al".into()))], 7);

            assert_eq!(result.is_ok(), allowed, "schema mode: {mode:?}");
        }
    }

    #[test]
    fn default_ttl_plan_respects_existing_metadata_and_integer_bounds() {
        let cases = [
            (None, Vec::new(), None),
            (
                Some(50),
                vec![("_ttl_ms".to_string(), MetadataValue::Int(10))],
                None,
            ),
            (
                Some(i64::MAX as u64),
                Vec::new(),
                Some(MetadataValue::Int(i64::MAX)),
            ),
            (
                Some(i64::MAX as u64 + 1),
                Vec::new(),
                Some(MetadataValue::Timestamp(i64::MAX as u64 + 1)),
            ),
        ];

        for (default_ttl_ms, metadata, expected) in cases {
            let mut contract = table_contract(SchemaMode::Strict);
            contract.default_ttl_ms = default_ttl_ms;
            let plan = CollectionContractEnforcer::new(&contract).default_ttl_metadata(&metadata);
            assert_eq!(plan.map(|(_, value)| value), expected);
        }
    }

    #[test]
    fn uniqueness_rules_cover_primary_unique_and_null_edges() {
        let mut contract = table_contract(SchemaMode::Strict);
        let table = contract.table_def.as_mut().expect("table contract");
        table.columns.push(ColumnDef::new("id", DataType::Integer));
        table.columns.push(ColumnDef::new("email", DataType::Text));
        table.primary_key = vec!["id".to_string()];
        table.constraints.push(
            Constraint::new("unique_email", ConstraintType::Unique)
                .on_columns(vec!["email".to_string()]),
        );
        let cases = [
            (
                vec![
                    vec![("id".to_string(), Value::Integer(1))],
                    vec![("id".to_string(), Value::Integer(1))],
                ],
                false,
            ),
            (
                vec![
                    vec![
                        ("id".to_string(), Value::Integer(1)),
                        ("email".to_string(), Value::Text("a@example.com".into())),
                    ],
                    vec![
                        ("id".to_string(), Value::Integer(2)),
                        ("email".to_string(), Value::Text("a@example.com".into())),
                    ],
                ],
                false,
            ),
            (
                vec![
                    vec![
                        ("id".to_string(), Value::Integer(1)),
                        ("email".to_string(), Value::Null),
                    ],
                    vec![
                        ("id".to_string(), Value::Integer(2)),
                        ("email".to_string(), Value::Null),
                    ],
                ],
                true,
            ),
            (vec![vec![("id".to_string(), Value::Null)]], false),
        ];

        let enforcer = CollectionContractEnforcer::new(&contract);
        for (rows, allowed) in cases {
            assert_eq!(enforcer.enforce_batch_uniqueness(&rows).is_ok(), allowed);
        }
    }

    #[test]
    fn uniqueness_verdict_compares_rows_and_excludes_the_updated_entity() {
        let mut contract = table_contract(SchemaMode::Strict);
        let table = contract.table_def.as_mut().expect("table contract");
        table.columns.push(ColumnDef::new("id", DataType::Integer));
        table.primary_key = vec!["id".to_string()];
        let existing = ContractRow {
            id: crate::storage::EntityId::new(9),
            fields: [("id".to_string(), Value::Integer(1))]
                .into_iter()
                .collect(),
        };
        let candidate = vec![("id".to_string(), Value::Integer(1))];
        let enforcer = CollectionContractEnforcer::new(&contract);

        assert!(enforcer
            .enforce_uniqueness(&candidate, &[existing], None)
            .is_err());

        let existing = ContractRow {
            id: crate::storage::EntityId::new(9),
            fields: [("id".to_string(), Value::Integer(1))]
                .into_iter()
                .collect(),
        };
        assert!(enforcer
            .enforce_uniqueness(
                &candidate,
                &[existing],
                Some(crate::storage::EntityId::new(9)),
            )
            .is_ok());
    }

    #[test]
    fn insert_and_update_normalization_apply_defaults_and_managed_timestamps() {
        let mut contract = table_contract(SchemaMode::Strict);
        contract.timestamps_enabled = true;
        contract.table_def.as_mut().expect("table contract").columns = vec![
            ColumnDef::new("count", DataType::Integer)
                .not_null()
                .with_default(b"5".to_vec()),
            ColumnDef::new("created_at", DataType::UnsignedInteger).not_null(),
            ColumnDef::new("updated_at", DataType::UnsignedInteger).not_null(),
        ];
        let enforcer = CollectionContractEnforcer::new(&contract);

        let inserted = enforcer.normalize_insert_at(Vec::new(), 100).unwrap();
        assert_eq!(
            inserted,
            vec![
                ("count".to_string(), Value::Integer(5)),
                ("created_at".to_string(), Value::UnsignedInteger(100)),
                ("updated_at".to_string(), Value::UnsignedInteger(100)),
            ]
        );

        let updated = enforcer
            .normalize_update_at(
                vec![
                    ("count".to_string(), Value::Text("7".into())),
                    ("created_at".to_string(), Value::UnsignedInteger(100)),
                    ("updated_at".to_string(), Value::UnsignedInteger(100)),
                ],
                200,
            )
            .unwrap();
        assert_eq!(
            updated,
            vec![
                ("count".to_string(), Value::Integer(7)),
                ("created_at".to_string(), Value::UnsignedInteger(100)),
                ("updated_at".to_string(), Value::UnsignedInteger(200)),
            ]
        );
    }

    #[test]
    fn literal_coercion_edges_return_values_or_verdicts() {
        let cases = [
            (DataType::Integer, Value::Text("42".into()), true),
            (DataType::Integer, Value::Text("forty-two".into()), false),
            (DataType::Integer, Value::Null, false),
            (DataType::Json, Value::Text("{\"ok\":true}".into()), false),
            (
                DataType::Json,
                Value::Json(br#"{\"ok\":true}"#.to_vec()),
                true,
            ),
        ];

        for (data_type, value, allowed) in cases {
            let mut contract = table_contract(SchemaMode::Strict);
            contract.table_def.as_mut().expect("table contract").columns =
                vec![ColumnDef::new("value", data_type).not_null()];
            let result = CollectionContractEnforcer::new(&contract)
                .normalize_insert_at(vec![("value".to_string(), value)], 1);
            assert_eq!(result.is_ok(), allowed, "data type: {data_type:?}");
        }
    }
}
