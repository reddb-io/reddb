//! Canonical contract admission. Hosts retain locking, MVCC and durable publication.
use super::schema::{has_contract_expressions, resolved_contract_columns, ResolvedColumnRule};
use super::CollectionContract;
use crate::storage::metadata::MetadataValue;
use reddb_types::coerce::coerce as coerce_schema_value;
use reddb_types::{DataType, Value};
use std::collections::HashMap;

mod expressions;

#[derive(Debug)]
pub enum ContractError {
    Query(String),
    InvalidOperation(String),
}
impl std::fmt::Display for ContractError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Query(message) => write!(formatter, "query error: {message}"),
            Self::InvalidOperation(message) => write!(formatter, "INVALID_OPERATION: {message}"),
        }
    }
}
impl std::error::Error for ContractError {}
impl From<super::schema::ContractExpressionError> for ContractError {
    fn from(error: super::schema::ContractExpressionError) -> Self {
        Self::Query(error.message)
    }
}
type ContractResult<T> = Result<T, ContractError>;

pub const INTERNAL_TTL_SECONDS_KEY: &str = "_ttl";
pub const INTERNAL_TTL_MILLIS_KEY: &str = "_ttl_ms";
pub const INTERNAL_EXPIRES_AT_KEY: &str = "_expires_at";
pub const INTERNAL_TTL_METADATA_KEYS: [&str; 3] = [
    INTERNAL_TTL_SECONDS_KEY,
    INTERNAL_TTL_MILLIS_KEY,
    INTERNAL_EXPIRES_AT_KEY,
];

pub fn has_internal_ttl_metadata(metadata: &[(String, MetadataValue)]) -> bool {
    metadata.iter().any(|(key, _)| {
        INTERNAL_TTL_METADATA_KEYS
            .iter()
            .any(|reserved| reserved == &key.as_str())
    })
}

#[derive(Debug, Clone)]
pub struct RowUpdateColumnRule {
    pub name: String,
    pub data_type: DataType,
    pub data_type_name: String,
    pub not_null: bool,
    pub enum_variants: Vec<String>,
}

#[derive(Debug, Clone)]
pub struct RowUpdateContractPlan {
    pub has_expressions: bool,
    pub timestamps_enabled: bool,
    pub strict_schema: bool,
    pub declared_rules: HashMap<String, RowUpdateColumnRule>,
    pub unique_columns: HashMap<String, ()>,
}

/// Pure value/schema admission. The host supplies authoritative uniqueness
/// candidates under its MVCC reservation policy and retains the constraint lock
/// through staging and publication. This evaluator owns no lock or transaction.
pub struct CollectionContractEnforcer<'a> {
    contract: &'a CollectionContract,
}

#[derive(Clone, Copy)]
pub struct DefaultTtlPlan {
    pub ttl_ms: Option<u64>,
}

pub struct ContractRow {
    pub id: crate::storage::entity::EntityId,
    pub fields: std::collections::BTreeMap<String, Value>,
}

impl DefaultTtlPlan {
    pub fn apply(self, metadata: &mut Vec<(String, MetadataValue)>) {
        if let Some(entry) = default_ttl_metadata(self.ttl_ms, metadata) {
            metadata.push(entry);
        }
    }
}

impl<'a> CollectionContractEnforcer<'a> {
    pub fn new(contract: &'a CollectionContract) -> Self {
        Self { contract }
    }

    pub fn normalize_insert_at(
        &self,
        fields: Vec<(String, Value)>,
        now_ms: u64,
    ) -> ContractResult<Vec<(String, Value)>> {
        normalize_row_fields_for_contract_at(
            self.contract,
            &self.contract.name,
            fields,
            NormalizeMode::Insert,
            now_ms,
        )
    }

    pub fn ensure_model(
        &self,
        requested_model: crate::catalog::CollectionModel,
    ) -> ContractResult<()> {
        if !contract_enforces_model(self.contract)
            || collection_model_allows(self.contract.declared_model, requested_model)
        {
            return Ok(());
        }
        if requested_model == crate::catalog::CollectionModel::Vector
            && self
                .contract
                .ai_policy
                .as_ref()
                .is_some_and(|policy| policy.embed.is_some() || policy.vision.is_some())
        {
            return Ok(());
        }
        Err(ContractError::InvalidOperation(format!(
            "collection '{}' is declared as '{}' and does not allow '{}' writes",
            self.contract.name,
            collection_model_name(self.contract.declared_model),
            collection_model_name(requested_model)
        )))
    }

    pub fn ensure_vector_dimension(&self, actual_dimension: usize) -> ContractResult<()> {
        let Some(expected_dimension) = self.contract.vector_dimension else {
            return Ok(());
        };
        if expected_dimension == actual_dimension {
            return Ok(());
        }
        Err(ContractError::Query(format!(
            "vector dimension mismatch for collection '{}': expected {expected_dimension}, got {actual_dimension}",
            self.contract.name
        )))
    }

    pub fn normalize_update_at(
        &self,
        fields: Vec<(String, Value)>,
        now_ms: u64,
    ) -> ContractResult<Vec<(String, Value)>> {
        normalize_row_fields_for_contract_at(
            self.contract,
            &self.contract.name,
            fields,
            NormalizeMode::Update,
            now_ms,
        )
    }

    pub fn default_ttl_metadata(
        &self,
        metadata: &[(String, MetadataValue)],
    ) -> Option<(String, MetadataValue)> {
        default_ttl_metadata(self.contract.default_ttl_ms, metadata)
    }

    pub fn default_ttl_plan(&self) -> DefaultTtlPlan {
        DefaultTtlPlan {
            ttl_ms: self.contract.default_ttl_ms,
        }
    }

    pub fn enforce_batch_uniqueness(&self, rows: &[Vec<(String, Value)>]) -> ContractResult<()> {
        enforce_row_batch_uniqueness_for_contract(self.contract, &self.contract.name, rows)
    }

    pub fn enforce_uniqueness(
        &self,
        fields: &[(String, Value)],
        existing_rows: &[ContractRow],
        exclude_id: Option<crate::storage::entity::EntityId>,
    ) -> ContractResult<()> {
        enforce_row_uniqueness_for_contract(
            self.contract,
            &self.contract.name,
            fields,
            existing_rows,
            exclude_id,
        )
    }

    pub fn row_update_plan(&self) -> ContractResult<RowUpdateContractPlan> {
        build_row_update_contract_plan_for_contract(self.contract)
    }
}

fn default_ttl_metadata(
    default_ttl_ms: Option<u64>,
    metadata: &[(String, MetadataValue)],
) -> Option<(String, MetadataValue)> {
    if has_internal_ttl_metadata(metadata) {
        return None;
    }

    default_ttl_ms.map(|ttl| {
        (
            "_ttl_ms".to_string(),
            if ttl <= i64::MAX as u64 {
                MetadataValue::Int(ttl as i64)
            } else {
                MetadataValue::Timestamp(ttl)
            },
        )
    })
}

#[derive(Clone)]
pub struct UniquenessRule {
    pub name: String,
    pub columns: Vec<String>,
    pub primary_key: bool,
}

pub struct UniquenessConflict {
    pub rule: UniquenessRule,
    pub entity_id: crate::storage::entity::EntityId,
}

#[derive(Copy, Clone, PartialEq, Eq)]
pub enum NormalizeMode {
    /// First write for this row. Timestamps auto-filled from now on
    /// both `created_at` and `updated_at`; user attempts to set
    /// either column are rejected.
    Insert,
    /// Update/patch path. `created_at` is preserved from the existing
    /// row (immutable after insert); `updated_at` is bumped to now.
    /// User attempts to set either via the patch are rejected.
    Update,
}

pub fn contract_enforces_model(contract: &CollectionContract) -> bool {
    !matches!(
        (&contract.origin, &contract.schema_mode),
        (
            super::ContractOrigin::Implicit,
            crate::catalog::SchemaMode::Dynamic,
        )
    )
}

pub fn collection_model_allows(
    declared_model: crate::catalog::CollectionModel,
    requested_model: crate::catalog::CollectionModel,
) -> bool {
    declared_model == requested_model || declared_model == crate::catalog::CollectionModel::Mixed
}

pub fn collection_model_name(model: crate::catalog::CollectionModel) -> &'static str {
    match model {
        crate::catalog::CollectionModel::Table => "table",
        crate::catalog::CollectionModel::Document => "document",
        crate::catalog::CollectionModel::Graph => "graph",
        crate::catalog::CollectionModel::Vector => "vector",
        crate::catalog::CollectionModel::Hll => "hll",
        crate::catalog::CollectionModel::Sketch => "sketch",
        crate::catalog::CollectionModel::Filter => "filter",
        crate::catalog::CollectionModel::Kv => "kv",
        crate::catalog::CollectionModel::Config => "config",
        crate::catalog::CollectionModel::Vault => "vault",
        crate::catalog::CollectionModel::Mixed => "mixed",
        crate::catalog::CollectionModel::TimeSeries => "timeseries",
        crate::catalog::CollectionModel::Queue => "queue",
        crate::catalog::CollectionModel::Metrics => "metrics",
    }
}

pub fn normalize_row_fields_for_contract_at(
    contract: &CollectionContract,
    collection: &str,
    fields: Vec<(String, Value)>,
    mode: NormalizeMode,
    now_ms: u64,
) -> ContractResult<Vec<(String, Value)>> {
    normalize_row_fields_for_contract_with_default_time(
        contract,
        collection,
        fields,
        mode,
        now_ms,
        now_ms as i64,
    )
}

/// Precomputed per-batch INSERT normalizer that hoists schema resolution,
/// declared/generated column lookup sets, and timestamps out of the per-row loop.
pub struct InsertNormalizer<'a> {
    contract: &'a CollectionContract,
    collection: &'a str,
    resolved_columns: Vec<ResolvedColumnRule>,
    declared_names: std::collections::HashSet<String>,
    generated_names: std::collections::HashSet<String>,
    now_ms: u64,
    default_time_ms: i64,
}

fn has_declared_table_columns(contract: &CollectionContract) -> bool {
    contract.declared_model == crate::catalog::CollectionModel::Table
        && !(contract.declared_columns.is_empty()
            && contract
                .table_def
                .as_ref()
                .is_none_or(|table| table.columns.is_empty()))
}

fn is_table_or_mixed(contract: &CollectionContract) -> bool {
    matches!(
        contract.declared_model,
        crate::catalog::CollectionModel::Table | crate::catalog::CollectionModel::Mixed
    )
}

fn is_managed_timestamp(name: &str) -> bool {
    matches!(name, "created_at" | "updated_at")
}

fn reject_managed_timestamps_on_insert(
    contract: &CollectionContract,
    collection: &str,
    fields: &[(String, Value)],
) -> ContractResult<()> {
    if contract.timestamps_enabled {
        for (name, _) in fields {
            if is_managed_timestamp(name) {
                return Err(ContractError::Query(format!(
                    "collection '{}' manages '{}' automatically — do not set it in INSERT",
                    collection, name
                )));
            }
        }
    }
    Ok(())
}

fn reject_strict_unknown_fields(
    contract: &CollectionContract,
    collection: &str,
    fields: &[(String, Value)],
    is_declared: impl Fn(&str) -> bool,
) -> ContractResult<()> {
    if matches!(contract.schema_mode, crate::catalog::SchemaMode::Strict) {
        let unknown_fields: Vec<&str> = fields
            .iter()
            .filter(|(name, _)| !is_declared(name.as_str()))
            .map(|(name, _)| name.as_str())
            .collect();
        if !unknown_fields.is_empty() {
            return Err(ContractError::Query(format!(
                "collection '{}' is strict and does not allow undeclared fields: {}",
                collection,
                unknown_fields.join(", ")
            )));
        }
    }
    Ok(())
}

fn resolve_missing_column(
    contract: &CollectionContract,
    collection: &str,
    column: &ResolvedColumnRule,
    now_ms: u64,
    default_time_ms: i64,
) -> ContractResult<Option<Value>> {
    if contract.timestamps_enabled && is_managed_timestamp(&column.name) {
        return Ok(Some(Value::UnsignedInteger(now_ms)));
    }
    if let Some(value) = column_default_value(contract, collection, column, default_time_ms)? {
        return Ok(Some(value));
    }
    if column.not_null {
        return Err(ContractError::Query(format!(
            "missing required column '{}' for collection '{}'",
            column.name, collection
        )));
    }
    Ok(is_managed_timestamp(&column.name).then_some(Value::Null))
}

fn missing_primary_key_error(
    rule: &UniquenessRule,
    collection: &str,
    column: &str,
) -> ContractError {
    ContractError::Query(format!(
        "primary key '{}' in collection '{}' requires non-null column '{}'",
        rule.name, collection, column
    ))
}

impl<'a> InsertNormalizer<'a> {
    pub fn new(
        contract: &'a CollectionContract,
        collection: &'a str,
        now_ms: u64,
        default_time_ms: i64,
    ) -> ContractResult<Option<Self>> {
        if !has_declared_table_columns(contract) {
            return Ok(None);
        }
        let resolved_columns = resolved_contract_columns(contract)?;
        let declared_names = resolved_columns.iter().map(|c| c.name.clone()).collect();
        let generated_names = contract
            .declared_columns
            .iter()
            .filter(|c| c.generated.is_some())
            .map(|c| c.name.clone())
            .collect();
        Ok(Some(Self {
            contract,
            collection,
            resolved_columns,
            declared_names,
            generated_names,
            now_ms,
            default_time_ms,
        }))
    }

    /// Fast columnar in-place normalization for uniform batches (e.g. PGWire
    /// `COPY ... FROM STDIN`). Returns `Ok(true)` when the schema matches
    /// declared columns 1:1 with no managed timestamps, generated columns, or
    /// contract expressions, normalizing every `Value` in place with zero
    /// `HashMap`/`Vec`/`String` allocations. Returns `Ok(false)` to signal the
    /// caller to fall back to the named-field path.
    pub fn normalize_columnar_batch(
        &self,
        schema: &[String],
        rows: &mut [Vec<Value>],
    ) -> ContractResult<bool> {
        if self.contract.timestamps_enabled
            || !self.generated_names.is_empty()
            || has_contract_expressions(self.contract)
            || schema.len() != self.resolved_columns.len()
            || !schema
                .iter()
                .zip(&self.resolved_columns)
                .all(|(name, col)| name == &col.name)
        {
            return Ok(false);
        }
        for row in rows.iter_mut() {
            if row.len() != self.resolved_columns.len() {
                return Ok(false);
            }
            for (slot, column) in row.iter_mut().zip(&self.resolved_columns) {
                let raw = std::mem::replace(slot, Value::Null);
                *slot = normalize_contract_value(self.collection, column, raw)?;
            }
        }
        Ok(true)
    }

    pub fn normalize(
        &self,
        mut fields: Vec<(String, Value)>,
    ) -> ContractResult<Vec<(String, Value)>> {
        reject_managed_timestamps_on_insert(self.contract, self.collection, &fields)?;

        // Fast path: incoming row columns already match declared order 1:1 with
        // no managed timestamps or generated columns — normalize in place with
        // zero BTreeMap/Vec/String allocations.
        if !self.contract.timestamps_enabled
            && self.generated_names.is_empty()
            && fields.len() == self.resolved_columns.len()
            && fields
                .iter()
                .zip(&self.resolved_columns)
                .all(|((name, _), col)| name == &col.name)
        {
            for ((_, slot), column) in fields.iter_mut().zip(&self.resolved_columns) {
                let raw = std::mem::replace(slot, Value::Null);
                *slot = normalize_contract_value(self.collection, column, raw)?;
            }
            expressions::apply_contract_expressions(
                self.contract,
                &self.resolved_columns,
                &mut fields,
            )?;
            return Ok(fields);
        }

        reject_strict_unknown_fields(self.contract, self.collection, &fields, |name| {
            self.declared_names.contains(name)
        })?;

        let mut provided: std::collections::HashMap<String, Value> =
            std::collections::HashMap::with_capacity(fields.len());
        let mut extras: Vec<(String, Value)> = Vec::new();
        for (name, value) in fields {
            if self.declared_names.contains(name.as_str()) {
                provided.insert(name, value);
            } else {
                extras.push((name, value));
            }
        }

        let mut normalized = Vec::with_capacity(self.resolved_columns.len() + extras.len());
        for column in &self.resolved_columns {
            if self.generated_names.contains(column.name.as_str()) {
                provided.remove(&column.name);
                continue;
            }
            let resolved = match provided.remove(&column.name) {
                Some(value) => Some(normalize_contract_value(self.collection, column, value)?),
                None => resolve_missing_column(
                    self.contract,
                    self.collection,
                    column,
                    self.now_ms,
                    self.default_time_ms,
                )?,
            };
            if let Some(value) = resolved {
                normalized.push((column.name.clone(), value));
            }
        }
        normalized.extend(extras);
        expressions::apply_contract_expressions(
            self.contract,
            &self.resolved_columns,
            &mut normalized,
        )?;
        Ok(normalized)
    }
}

pub fn normalize_row_fields_for_contract_with_default_time(
    contract: &CollectionContract,
    collection: &str,
    fields: Vec<(String, Value)>,
    mode: NormalizeMode,
    now_ms: u64,
    default_time_ms: i64,
) -> ContractResult<Vec<(String, Value)>> {
    if !has_declared_table_columns(contract) {
        return Ok(fields);
    }

    // Capture the pre-normalize value of created_at (if present) so Update
    // mode can preserve it. On Insert we reject any user-supplied timestamp.
    let existing_created_at = (contract.timestamps_enabled && mode == NormalizeMode::Update)
        .then(|| {
            fields
                .iter()
                .find(|(n, _)| n == "created_at")
                .map(|(_, v)| v.clone())
        })
        .flatten();
    if mode == NormalizeMode::Insert {
        reject_managed_timestamps_on_insert(contract, collection, &fields)?;
    }

    let mut provided: std::collections::BTreeMap<String, Value> =
        fields.iter().cloned().collect();
    let resolved_columns = resolved_contract_columns(contract)?;
    let declared_names: std::collections::BTreeSet<&str> = resolved_columns
        .iter()
        .map(|column| column.name.as_str())
        .collect();
    reject_strict_unknown_fields(contract, collection, &fields, |name| {
        declared_names.contains(name)
    })?;

    let generated_names: std::collections::BTreeSet<&str> = contract
        .declared_columns
        .iter()
        .filter(|column| column.generated.is_some())
        .map(|column| column.name.as_str())
        .collect();

    let mut normalized = Vec::new();
    for column in &resolved_columns {
        if generated_names.contains(column.name.as_str()) {
            // A derived value is never trusted, including one carried forward by UPDATE.
            provided.remove(&column.name);
            continue;
        }
        let resolved = match provided.remove(&column.name) {
            Some(value) => {
                // Runtime-managed columns on Update: overwrite with preserved
                // created_at or fresh updated_at.
                if contract.timestamps_enabled && mode == NormalizeMode::Update {
                    match column.name.as_str() {
                        "created_at" => Some(
                            existing_created_at
                                .clone()
                                .unwrap_or(Value::UnsignedInteger(now_ms)),
                        ),
                        "updated_at" => Some(Value::UnsignedInteger(now_ms)),
                        _ => Some(normalize_contract_value(collection, column, value)?),
                    }
                } else {
                    Some(normalize_contract_value(collection, column, value)?)
                }
            }
            None => resolve_missing_column(contract, collection, column, now_ms, default_time_ms)?,
        };
        if let Some(value) = resolved {
            normalized.push((column.name.clone(), value));
        }
    }

    for (name, value) in fields {
        if !declared_names.contains(name.as_str()) {
            normalized.push((name, value));
        }
    }

    expressions::apply_contract_expressions(contract, &resolved_columns, &mut normalized)?;
    Ok(normalized)
}

fn enforce_row_uniqueness_for_contract(
    contract: &CollectionContract,
    collection: &str,
    fields: &[(String, Value)],
    existing_rows: &[ContractRow],
    exclude_id: Option<crate::storage::entity::EntityId>,
) -> ContractResult<()> {
    if let Some(conflict) = find_row_uniqueness_conflict_for_contract(
        contract,
        collection,
        fields,
        existing_rows,
        None,
        exclude_id,
    )? {
        return Err(row_uniqueness_error(&conflict.rule, collection));
    }
    Ok(())
}

pub fn find_row_uniqueness_conflict_for_contract(
    contract: &CollectionContract,
    collection: &str,
    fields: &[(String, Value)],
    existing_rows: &[ContractRow],
    target: Option<&[String]>,
    exclude_id: Option<crate::storage::entity::EntityId>,
) -> ContractResult<Option<UniquenessConflict>> {
    if !is_table_or_mixed(contract) {
        return Ok(None);
    }

    let mut rules = resolved_uniqueness_rules(contract);
    if rules.is_empty() {
        return Ok(None);
    }
    if let Some(target) = target {
        rules.retain(|rule| uniqueness_columns_match(&rule.columns, target));
        if rules.is_empty() {
            return Err(ContractError::Query(format!(
                "no unique or primary-key constraint on collection '{}' matches ON CONFLICT ({})",
                collection,
                target.join(", ")
            )));
        }
    }

    let input_fields: std::collections::BTreeMap<String, Value> = fields.iter().cloned().collect();

    for rule in &rules {
        let mut expected_signatures = Vec::new();
        let mut skip_rule = false;

        for column in &rule.columns {
            match input_fields.get(column) {
                Some(Value::Null) | None if rule.primary_key => {
                    return Err(missing_primary_key_error(rule, collection, column));
                }
                Some(Value::Null) | None => {
                    skip_rule = true;
                    break;
                }
                Some(value) => {
                    expected_signatures.push((column.clone(), value_signature(value)));
                }
            }
        }

        if skip_rule {
            continue;
        }

        for existing in existing_rows {
            if exclude_id.is_some_and(|id| id == existing.id) {
                continue;
            }

            let duplicate = expected_signatures.iter().all(|(column, expected)| {
                existing
                    .fields
                    .get(column)
                    .map(|value| value_signature(value) == *expected)
                    .unwrap_or(false)
            });

            if duplicate {
                return Ok(Some(UniquenessConflict {
                    rule: rule.clone(),
                    entity_id: existing.id,
                }));
            }
        }
    }

    Ok(None)
}

pub fn uniqueness_columns_match(rule_columns: &[String], target_columns: &[String]) -> bool {
    rule_columns.len() == target_columns.len()
        && rule_columns.iter().all(|rule_column| {
            target_columns
                .iter()
                .any(|target_column| target_column.eq_ignore_ascii_case(rule_column))
        })
}

pub fn row_uniqueness_error(rule: &UniquenessRule, collection: &str) -> ContractError {
    let qualifier = if rule.primary_key {
        "primary key"
    } else {
        "unique constraint"
    };
    ContractError::Query(format!(
        "{} '{}' violated on collection '{}' for columns [{}]",
        qualifier,
        rule.name,
        collection,
        rule.columns.join(", ")
    ))
}

pub fn enforce_row_batch_uniqueness_for_contract(
    contract: &CollectionContract,
    collection: &str,
    rows: &[Vec<(String, Value)>],
) -> ContractResult<()> {
    if !is_table_or_mixed(contract) {
        return Ok(());
    }

    let rules = resolved_uniqueness_rules(contract);
    if rules.is_empty() {
        return Ok(());
    }

    for rule in &rules {
        let mut seen = std::collections::HashMap::<String, usize>::new();
        for (row_index, fields) in rows.iter().enumerate() {
            let mut signatures = Vec::with_capacity(rule.columns.len());
            let mut skip_rule = false;

            for column in &rule.columns {
                match fields
                    .iter()
                    .rev()
                    .find(|(name, _)| name == column)
                    .map(|(_, value)| value)
                {
                    Some(Value::Null) | None if rule.primary_key => {
                        return Err(missing_primary_key_error(rule, collection, column));
                    }
                    Some(Value::Null) | None => {
                        skip_rule = true;
                        break;
                    }
                    Some(value) => signatures.push(format!("{column}={}", value_signature(value))),
                }
            }

            if skip_rule {
                continue;
            }

            let signature = signatures.join("|");
            if let Some(previous_index) = seen.insert(signature, row_index) {
                return Err(ContractError::Query(format!(
                    "batch insert violates uniqueness rule '{}' in collection '{}' between rows {} and {}",
                    rule.name,
                    collection,
                    previous_index + 1,
                    row_index + 1
                )));
            }
        }
    }

    Ok(())
}

pub fn build_row_update_contract_plan_for_contract(
    contract: &CollectionContract,
) -> ContractResult<RowUpdateContractPlan> {
    let declared_rules = if has_declared_table_columns(contract) {
        resolved_contract_columns(contract)?
            .into_iter()
            .map(|rule| {
                (
                    rule.name.clone(),
                    RowUpdateColumnRule {
                        name: rule.name,
                        data_type: rule.data_type,
                        data_type_name: rule.data_type_name,
                        not_null: rule.not_null,
                        enum_variants: rule.enum_variants,
                    },
                )
            })
            .collect()
    } else {
        HashMap::new()
    };

    let unique_columns = if is_table_or_mixed(contract) {
        resolved_uniqueness_rules(contract)
            .into_iter()
            .flat_map(|rule| rule.columns.into_iter())
            .map(|column| (column, ()))
            .collect()
    } else {
        HashMap::new()
    };

    Ok(RowUpdateContractPlan {
        has_expressions: has_contract_expressions(contract),
        timestamps_enabled: contract.timestamps_enabled,
        strict_schema: matches!(contract.schema_mode, crate::catalog::SchemaMode::Strict),
        declared_rules,
        unique_columns,
    })
}

pub fn normalize_row_update_assignment_with_plan(
    collection: &str,
    column: &str,
    value: Value,
    row_contract_plan: Option<&RowUpdateContractPlan>,
) -> ContractResult<Value> {
    let Some(plan) = row_contract_plan else {
        return Ok(value);
    };

    if plan.timestamps_enabled && is_managed_timestamp(column) {
        return Err(ContractError::Query(format!(
            "collection '{}' manages '{}' automatically — do not set it in UPDATE",
            collection, column
        )));
    }

    if let Some(rule) = plan.declared_rules.get(column) {
        normalize_row_update_value_for_rule(collection, value, Some(rule))
    } else if plan.strict_schema {
        Err(ContractError::Query(format!(
            "collection '{}' is strict and does not allow undeclared fields: {}",
            collection, column
        )))
    } else {
        Ok(value)
    }
}

pub fn normalize_row_update_value_for_rule(
    collection: &str,
    value: Value,
    row_rule: Option<&RowUpdateColumnRule>,
) -> ContractResult<Value> {
    let Some(rule) = row_rule else {
        return Ok(value);
    };

    let rule = ResolvedColumnRule {
        name: rule.name.clone(),
        data_type: rule.data_type,
        data_type_name: rule.data_type_name.clone(),
        not_null: rule.not_null,
        default: None,
        enum_variants: rule.enum_variants.clone(),
    };
    normalize_contract_value(collection, &rule, value)
}

pub fn resolved_uniqueness_rules(contract: &CollectionContract) -> Vec<UniquenessRule> {
    let mut rules = Vec::new();

    if let Some(table_def) = &contract.table_def {
        if !table_def.primary_key.is_empty() {
            rules.push(UniquenessRule {
                name: "primary_key".to_string(),
                columns: table_def.primary_key.clone(),
                primary_key: true,
            });
        }
        for constraint in &table_def.constraints {
            if constraint.columns.is_empty() {
                continue;
            }
            let primary_key = match constraint.constraint_type {
                reddb_types::ConstraintType::PrimaryKey => true,
                reddb_types::ConstraintType::Unique => false,
                _ => continue,
            };
            rules.push(UniquenessRule {
                name: constraint.name.clone(),
                columns: constraint.columns.clone(),
                primary_key,
            });
        }
    } else {
        for column in &contract.declared_columns {
            if column.primary_key || column.unique {
                let prefix = if column.primary_key { "pk" } else { "uniq" };
                rules.push(UniquenessRule {
                    name: format!("{prefix}_{}", column.name),
                    columns: vec![column.name.clone()],
                    primary_key: column.primary_key,
                });
            }
        }
    }

    let mut dedup = std::collections::BTreeSet::new();
    rules
        .into_iter()
        .filter(|rule| dedup.insert((rule.primary_key, rule.columns.clone())))
        .collect()
}

pub fn value_signature(value: &Value) -> String {
    format!("{value:?}")
}

pub fn normalize_declared_value(
    context: &str,
    name: &str,
    sql_type: &reddb_types::SqlTypeName,
    value: Value,
) -> ContractResult<Value> {
    let data_type = DataType::from_sql_type_name(sql_type)
        .ok_or_else(|| ContractError::Query(format!("unknown declared type '{sql_type}'")))?;
    let rule = ResolvedColumnRule {
        name: name.to_string(),
        data_type,
        data_type_name: sql_type.to_string(),
        not_null: false,
        default: None,
        enum_variants: sql_type.enum_variants().unwrap_or_default(),
    };
    normalize_contract_value(context, &rule, value)
}

fn normalize_contract_value(
    collection: &str,
    column: &ResolvedColumnRule,
    value: Value,
) -> ContractResult<Value> {
    if matches!(value, Value::Null) {
        if column.not_null {
            return Err(ContractError::Query(format!(
                "column '{}' in collection '{}' cannot be null",
                column.name, collection
            )));
        }
        return Ok(Value::Null);
    }

    let target = column.data_type;
    if value_matches_declared_type(&value, target) {
        return Ok(value);
    }
    // Preserve epoch unit conversions directly so TIMESTAMP(0) WITHOUT TIME ZONE
    // (seconds) and TIMESTAMPTZ (milliseconds) never suffer 1000x drift.
    match (target, &value) {
        (DataType::Timestamp, Value::TimestampMs(ms)) => {
            return Ok(Value::Timestamp(ms.div_euclid(1000)));
        }
        (DataType::TimestampMs, Value::Timestamp(secs)) => {
            return secs
                .checked_mul(1000)
                .map(Value::TimestampMs)
                .ok_or_else(|| {
                    ContractError::Query(format!(
                        "timestamp overflow coercing column '{}' in collection '{}' to '{}'",
                        column.name, collection, column.data_type_name
                    ))
                });
        }
        _ => {}
    }

    let Some(raw) = value_to_coercion_input(&value) else {
        return Err(ContractError::Query(format!(
            "column '{}' in collection '{}' requires type '{}' but value cannot be coerced",
            column.name, collection, column.data_type_name
        )));
    };

    coerce_contract_literal(collection, &column.name, column, &raw)
}

pub fn sql_added_column_defaults(
    contract: &CollectionContract,
    names: &[&str],
    default_time_ms: i64,
) -> ContractResult<Vec<(String, Value)>> {
    let mut defaults = Vec::new();
    for column in resolved_contract_columns(contract)? {
        if names.contains(&column.name.as_str()) {
            if let Some(value) =
                column_default_value(contract, &contract.name, &column, default_time_ms)?
            {
                defaults.push((column.name, value));
            }
        }
    }
    Ok(defaults)
}

fn column_default_value(
    contract: &CollectionContract,
    collection: &str,
    column: &ResolvedColumnRule,
    default_time_ms: i64,
) -> ContractResult<Option<Value>> {
    let Some(default) = &column.default else {
        return Ok(None);
    };
    if default == "CURRENT_TIMESTAMP"
        && contract
            .table_def
            .as_ref()
            .and_then(|table| table.get_column(&column.name))
            .and_then(|definition| definition.metadata.get("default_expression"))
            .is_some_and(|expression| expression == "CURRENT_TIMESTAMP")
    {
        return Ok(Some(if column.data_type == DataType::Timestamp {
            Value::Timestamp(default_time_ms.div_euclid(1000))
        } else {
            Value::TimestampMs(default_time_ms)
        }));
    }
    if column.data_type == DataType::Json {
        // DDL defaults such as `DEFAULT '[]'::jsonb` or `DEFAULT '{}'` are stored
        // as JSON text strings on the column definition; validate strict JSON and
        // materialize as `Value::Json` without relaxing ADR 0067 for runtime inserts.
        reddb_types::serde_json::from_slice::<reddb_types::serde_json::Value>(default.as_bytes())
            .map_err(|err| {
            ContractError::Query(format!(
                "invalid JSON default for column '{}' in collection '{}': {}",
                column.name, collection, err
            ))
        })?;
        return Ok(Some(Value::Json(default.as_bytes().to_vec())));
    }
    coerce_contract_literal(collection, &column.name, column, default).map(Some)
}

fn coerce_contract_literal(
    collection: &str,
    column_name: &str,
    column: &ResolvedColumnRule,
    raw: &str,
) -> ContractResult<Value> {
    let coerce_err = |err: &dyn std::fmt::Display| {
        ContractError::Query(format!(
            "failed to coerce column '{}' in collection '{}' to '{}': {}",
            column_name, collection, column.data_type_name, err
        ))
    };
    let target = column.data_type;
    match target {
        DataType::Blob => Ok(Value::Blob(raw.as_bytes().to_vec())),
        // ADR 0067 (#1721): a JSON value is written as an inline strict-JSON
        // literal — a bare string is not silently wrapped as JSON. Wrap a
        // runtime string with `JSON_PARSE(<expr>)`. (An inline literal already
        // arrives as `Value::Json` and never reaches this coercion.)
        DataType::Json => Err(ContractError::Query(format!(
            "column '{column_name}' in collection '{collection}' requires an inline strict-JSON \
             literal (e.g. `{{\"k\": \"v\"}}`) or `JSON_PARSE(<expr>)`; a bare string is not \
             coerced to JSON (ADR 0067)"
        ))),
        DataType::Timestamp => match raw.parse::<i64>() {
            Ok(secs) => Ok(Value::Timestamp(secs)),
            Err(_) => match coerce_schema_value(raw, DataType::TimestampMs, None) {
                Ok(Value::TimestampMs(ms)) => Ok(Value::Timestamp(ms.div_euclid(1000))),
                Ok(other) => Ok(other),
                Err(err) => Err(coerce_err(&err)),
            },
        },
        DataType::Duration => raw
            .parse::<i64>()
            .map(Value::Duration)
            .map_err(|err| coerce_err(&err)),
        DataType::Cron => {
            let sql_type = reddb_types::SqlTypeName::parse_declared(&column.data_type_name);
            reddb_types::cron::column_timezone(&sql_type)
                .and_then(|timezone| reddb_types::CronSchedule::parse(raw, timezone))
                .map(|value| Value::Cron(std::sync::Arc::new(value)))
                .map_err(|error| ContractError::Query(format!(
                    "invalid CRON for column '{column_name}' in collection '{collection}': {error}"
                )))
        }
        DataType::Vector | DataType::Array => Err(ContractError::Query(format!(
            "column '{}' in collection '{}' requires '{}' and only typed values are accepted for this type",
            column_name, collection, column.data_type_name
        ))),
        _ => coerce_schema_value(raw, target, Some(column.enum_variants.as_slice()))
            .map_err(|err| coerce_err(&err)),
    }
}

pub(crate) fn value_matches_declared_type(value: &Value, target: DataType) -> bool {
    value.is_null()
        || (!matches!(value, Value::AssetCode(_) | Value::Money(_)) && value.data_type() == target)
}

fn value_to_coercion_input(value: &Value) -> Option<String> {
    match value {
        Value::Integer(v)
        | Value::Timestamp(v)
        | Value::Duration(v)
        | Value::TimestampMs(v)
        | Value::Decimal(v)
        | Value::BigInt(v) => Some(v.to_string()),
        Value::UnsignedInteger(v) | Value::Phone(v) => Some(v.to_string()),
        Value::Time(v) | Value::PageRef(v) => Some(v.to_string()),
        Value::Date(v) => Some(v.to_string()),
        Value::Port(v) => Some(v.to_string()),
        Value::Float(v) => Some(v.to_string()),
        Value::Text(v) => Some(v.to_string()),
        Value::Blob(v) => String::from_utf8(v.clone()).ok(),
        Value::Boolean(v) => Some(v.to_string()),
        Value::IpAddr(v) => Some(v.to_string()),
        Value::MacAddr(v) => Some(format!(
            "{:02x}:{:02x}:{:02x}:{:02x}:{:02x}:{:02x}",
            v[0], v[1], v[2], v[3], v[4], v[5]
        )),
        Value::Json(v) => Some(String::from_utf8_lossy(v).to_string()),
        Value::Email(v)
        | Value::Url(v)
        | Value::DecimalText(v)
        | Value::TableRef(v)
        | Value::Password(v) => Some(v.clone()),
        Value::Semver(v) => Some(format!(
            "{}.{}.{}",
            v / 1_000_000,
            (v / 1_000) % 1_000,
            v % 1_000
        )),
        Value::Ipv4(v) => Some(format!(
            "{}.{}.{}.{}",
            (v >> 24) & 0xFF,
            (v >> 16) & 0xFF,
            (v >> 8) & 0xFF,
            v & 0xFF
        )),
        Value::Latitude(v) | Value::Longitude(v) => Some((*v as f64 / 1_000_000.0).to_string()),
        Value::GeoPoint(lat, lon) => Some(format!(
            "{},{}",
            *lat as f64 / 1_000_000.0,
            *lon as f64 / 1_000_000.0
        )),
        _ => None,
    }
}
