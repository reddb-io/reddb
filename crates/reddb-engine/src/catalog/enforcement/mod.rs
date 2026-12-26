//! Canonical contract admission. Hosts retain locking, MVCC and durable publication.
use super::schema::{
    declared_vector_dimension, has_contract_expressions, resolved_contract_columns,
    ResolvedColumnRule,
};
use super::CollectionContract;
use crate::storage::metadata::MetadataValue;
use reddb_types::coerce::coerce as coerce_schema_value;
use reddb_types::{DataType, Value};
use std::collections::HashMap;

mod expressions;
mod numbers;
pub use expressions::VirtualColumns;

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
    pub vector_dimension: Option<usize>,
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

    /// Refuse a vector that an `UPDATE` assigns to a `VECTOR(n)` column of
    /// another length. [`Self::normalize_update_at`] can't do it: it doesn't
    /// know which columns the statement assigns.
    pub fn ensure_assigned_vector(&self, column: &str, value: &Value) -> ContractResult<()> {
        if !matches!(
            value,
            Value::Vector(_) | Value::Array(_) | Value::Text(_) | Value::Json(_)
        ) {
            return Ok(());
        }
        match resolved_contract_columns(self.contract)?
            .iter()
            .find(|rule| rule.name == column && rule.vector_dimension.is_some())
        {
            Some(rule) => normalize_new_value(&self.contract.name, rule, value.clone()).map(drop),
            None => Ok(()),
        }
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
    use crate::catalog::CollectionModel;
    declared_model == requested_model
        || ((declared_model.is_table() || declared_model == CollectionModel::Stream)
            && requested_model == CollectionModel::TABLE)
        || (declared_model.is_graph() && requested_model == CollectionModel::GRAPH)
}

pub fn collection_model_name(model: crate::catalog::CollectionModel) -> &'static str {
    match model {
        crate::catalog::CollectionModel::TABLE => "table",
        crate::catalog::CollectionModel::LEDGER => "ledger",
        crate::catalog::CollectionModel::Document => "document",
        crate::catalog::CollectionModel::GRAPH => "graph",
        crate::catalog::CollectionModel::TREE => "tree",
        crate::catalog::CollectionModel::Vector => "vector",
        crate::catalog::CollectionModel::KV => "kv",
        crate::catalog::CollectionModel::CONFIG => "config",
        crate::catalog::CollectionModel::VAULT => "vault",
        crate::catalog::CollectionModel::TIME_SERIES => "timeseries",
        crate::catalog::CollectionModel::Queue => "queue",
        crate::catalog::CollectionModel::Stream => "stream",
        crate::catalog::CollectionModel::METRICS => "metrics",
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

impl<'a> InsertNormalizer<'a> {
    pub fn new(
        contract: &'a CollectionContract,
        collection: &'a str,
        now_ms: u64,
        default_time_ms: i64,
    ) -> ContractResult<Option<Self>> {
        if !contract.declared_model.is_table()
            || (contract.declared_columns.is_empty()
                && contract
                    .table_def
                    .as_ref()
                    .map(|table| table.columns.is_empty())
                    .unwrap_or(true))
        {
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

    /// Accept a vector of another length than its `VECTOR(n)`. This is for a
    /// restore, which brings rows back as they were.
    pub fn keep_vector_lengths(mut self) -> Self {
        for column in &mut self.resolved_columns {
            column.vector_dimension = None;
        }
        self
    }

    /// The columns that a row with these names stores, in the order of the
    /// table: the named ones and those with a default. Each has its place in
    /// `names`, or `None` for the default. A column that is left out and has no
    /// default is not stored, as in the named-field path. Only `created_at` and
    /// `updated_at` are stored as `NULL` then: a row without them answers with
    /// the times that the server keeps for it.
    ///
    /// `None` when only that path can decide: an unknown or repeated name,
    /// managed timestamps, generated columns, `CHECK`, or a `NOT NULL` column
    /// that has neither a value nor a default.
    fn stored_columns(
        &self,
        names: &[String],
    ) -> Option<Vec<(Option<usize>, &ResolvedColumnRule)>> {
        if self.contract.timestamps_enabled
            || !self.generated_names.is_empty()
            || has_contract_expressions(self.contract)
        {
            return None;
        }
        let mut found = 0;
        let mut stored = Vec::with_capacity(self.resolved_columns.len());
        for column in &self.resolved_columns {
            let place = names.iter().position(|name| *name == column.name);
            found += usize::from(place.is_some());
            if place.is_some() || column.default.is_some() {
                stored.push((place, column));
            } else if column.not_null {
                return None;
            } else if matches!(column.name.as_str(), "created_at" | "updated_at") {
                stored.push((None, column));
            }
        }
        (found == names.len()).then_some(stored)
    }

    /// The names that [`Self::complete_columnar_rows`] returns for `names`.
    pub fn stored_column_names(&self, names: &[String]) -> Option<Vec<String>> {
        let stored = self.stored_columns(names)?;
        Some(
            stored
                .iter()
                .map(|(_, column)| column.name.clone())
                .collect(),
        )
    }

    /// Bring rows that name only some of the declared columns, or name them in
    /// another order, to the order of the table, and add the defaults. Returns
    /// the columns that the rows have then. `None`, and unchanged rows, when
    /// only the named-field path can decide.
    pub fn complete_columnar_rows(
        &self,
        names: &[String],
        rows: &mut [Vec<Value>],
    ) -> ContractResult<Option<Vec<String>>> {
        let Some(stored) = self.stored_columns(names) else {
            return Ok(None);
        };
        if rows.iter().any(|row| row.len() != names.len()) {
            return Ok(None);
        }
        let columns = stored.iter().map(|(_, column)| column.name.clone());
        let columns = columns.collect::<Vec<_>>();
        if columns == names {
            return Ok(Some(columns));
        }
        for row in rows.iter_mut() {
            let mut given = std::mem::take(row);
            row.reserve_exact(stored.len());
            for (place, column) in &stored {
                row.push(match place {
                    Some(at) => std::mem::replace(&mut given[*at], Value::Null),
                    None => column_default_value(
                        self.contract,
                        self.collection,
                        column,
                        self.default_time_ms,
                    )?
                    .unwrap_or(Value::Null),
                });
            }
        }
        Ok(Some(columns))
    }

    /// Fast columnar in-place normalization for uniform batches (e.g. PGWire
    /// `COPY ... FROM STDIN`). Returns `Ok(true)` when the schema matches
    /// declared columns 1:1 with no managed timestamps, generated columns, or
    /// contract expressions, normalizing every `Value` in place with zero
    /// `HashMap`/`Vec`/`String` allocations. The schema may also leave out
    /// columns that may be missing. Returns `Ok(false)` to signal the caller to
    /// fall back to the named-field path.
    pub fn normalize_columnar_batch(
        &self,
        schema: &[String],
        rows: &mut [Vec<Value>],
    ) -> ContractResult<bool> {
        if self.contract.timestamps_enabled
            || !self.generated_names.is_empty()
            || has_contract_expressions(self.contract)
        {
            return Ok(false);
        }
        let every_column = schema.len() == self.resolved_columns.len()
            && schema
                .iter()
                .zip(&self.resolved_columns)
                .all(|(name, col)| name == &col.name);
        let some_columns = if every_column {
            Vec::new()
        } else {
            let in_place = |stored: &Vec<(Option<usize>, &ResolvedColumnRule)>| {
                let places = stored.iter().map(|(place, _)| *place);
                places.eq((0..schema.len()).map(Some))
            };
            match self.stored_columns(schema).filter(in_place) {
                Some(stored) => stored.into_iter().map(|(_, column)| column).collect(),
                None => return Ok(false),
            }
        };
        for row in rows.iter_mut() {
            if row.len() != schema.len() {
                return Ok(false);
            }
            if !every_column {
                for (slot, column) in row.iter_mut().zip(&some_columns) {
                    let raw = std::mem::replace(slot, Value::Null);
                    *slot = normalize_new_value(self.collection, column, raw)?;
                }
                continue;
            }
            for (slot, column) in row.iter_mut().zip(&self.resolved_columns) {
                let raw = std::mem::replace(slot, Value::Null);
                *slot = normalize_new_value(self.collection, column, raw)?;
            }
        }
        Ok(true)
    }

    pub fn normalize(
        &self,
        mut fields: Vec<(String, Value)>,
    ) -> ContractResult<Vec<(String, Value)>> {
        if self.contract.timestamps_enabled {
            for (name, _) in &fields {
                if name == "created_at" || name == "updated_at" {
                    return Err(ContractError::Query(format!(
                        "collection '{}' manages '{}' automatically — do not set it in INSERT",
                        self.collection, name
                    )));
                }
            }
        }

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
                *slot = normalize_new_value(self.collection, column, raw)?;
            }
            expressions::apply_contract_expressions(
                self.contract,
                &self.resolved_columns,
                &mut fields,
            )?;
            return Ok(fields);
        }

        if matches!(
            self.contract.schema_mode,
            crate::catalog::SchemaMode::Strict
        ) {
            let unknown_fields: Vec<&str> = fields
                .iter()
                .filter(|(name, _)| !self.declared_names.contains(name.as_str()))
                .map(|(name, _)| name.as_str())
                .collect();
            if !unknown_fields.is_empty() {
                return Err(ContractError::Query(format!(
                    "collection '{}' is strict and does not allow undeclared fields: {}",
                    self.collection,
                    unknown_fields.join(", ")
                )));
            }
        }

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
            match provided.remove(&column.name) {
                Some(value) => {
                    normalized.push((
                        column.name.clone(),
                        normalize_new_value(self.collection, column, value)?,
                    ));
                }
                None => {
                    if self.contract.timestamps_enabled
                        && (column.name == "created_at" || column.name == "updated_at")
                    {
                        normalized.push((column.name.clone(), Value::UnsignedInteger(self.now_ms)));
                        continue;
                    }
                    if let Some(value) = column_default_value(
                        self.contract,
                        self.collection,
                        column,
                        self.default_time_ms,
                    )? {
                        normalized.push((column.name.clone(), value));
                    } else if column.not_null {
                        return Err(ContractError::Query(format!(
                            "missing required column '{}' for collection '{}'",
                            column.name, self.collection
                        )));
                    } else if matches!(column.name.as_str(), "created_at" | "updated_at") {
                        normalized.push((column.name.clone(), Value::Null));
                    }
                }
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
    if !contract.declared_model.is_table()
        || (contract.declared_columns.is_empty()
            && contract
                .table_def
                .as_ref()
                .map(|table| table.columns.is_empty())
                .unwrap_or(true))
    {
        return Ok(fields);
    }

    // Capture the pre-normalize value of created_at (if present) so
    // Update mode can preserve it. Also capture updated_at to detect
    // user attempts to set it via the patch payload.
    //
    // Heuristic for Update mode: if fields ALREADY contains a
    // `created_at` whose value matches the row's on-disk entity, the
    // caller is the patch pipeline carrying forward an auto-populated
    // column — not a user mutation. Allow pass-through in that case,
    // then restore the original value at the end.
    let existing_created_at = if contract.timestamps_enabled && mode == NormalizeMode::Update {
        fields
            .iter()
            .find(|(n, _)| n == "created_at")
            .map(|(_, v)| v.clone())
    } else {
        None
    };

    // Reject user attempts to set runtime-managed timestamp columns.
    // On Insert we reject any mention; on Update we only reject when
    // the patch pipeline handed us a NEW value (not the one we
    // auto-populated during the last insert).
    if contract.timestamps_enabled && mode == NormalizeMode::Insert {
        for (name, _) in &fields {
            if name == "created_at" || name == "updated_at" {
                return Err(ContractError::Query(format!(
                    "collection '{}' manages '{}' automatically — do not set it in INSERT",
                    collection, name
                )));
            }
        }
    }

    let mut provided = std::collections::BTreeMap::new();
    for (name, value) in &fields {
        provided.insert(name.clone(), value.clone());
    }

    let resolved_columns = resolved_contract_columns(contract)?;
    let declared_names: std::collections::BTreeSet<String> = resolved_columns
        .iter()
        .map(|column| column.name.clone())
        .collect();
    let unknown_fields: Vec<String> = fields
        .iter()
        .filter(|(name, _)| !declared_names.contains(name))
        .map(|(name, _)| name.clone())
        .collect();
    if matches!(contract.schema_mode, crate::catalog::SchemaMode::Strict)
        && !unknown_fields.is_empty()
    {
        return Err(ContractError::Query(format!(
            "collection '{}' is strict and does not allow undeclared fields: {}",
            collection,
            unknown_fields.join(", ")
        )));
    }
    let mut normalized = Vec::new();
    let generated_names: std::collections::BTreeSet<&str> = contract
        .declared_columns
        .iter()
        .filter(|column| column.generated.is_some())
        .map(|column| column.name.as_str())
        .collect();

    for column in &resolved_columns {
        if generated_names.contains(column.name.as_str()) {
            // A derived value is never trusted, including one carried forward by UPDATE.
            provided.remove(&column.name);
            continue;
        }
        match provided.remove(&column.name) {
            Some(value) => {
                // Runtime-managed columns on Update: always overwrite
                // with the runtime's own value (preserved created_at
                // or fresh updated_at). User mutations are silently
                // discarded because we reject them earlier.
                if contract.timestamps_enabled && mode == NormalizeMode::Update {
                    match column.name.as_str() {
                        "created_at" => {
                            normalized.push((
                                column.name.clone(),
                                existing_created_at
                                    .clone()
                                    .unwrap_or(Value::UnsignedInteger(now_ms)),
                            ));
                            continue;
                        }
                        "updated_at" => {
                            normalized.push((column.name.clone(), Value::UnsignedInteger(now_ms)));
                            continue;
                        }
                        _ => {}
                    }
                }
                let value = match mode {
                    NormalizeMode::Insert => normalize_new_value(collection, column, value)?,
                    // The whole row comes in here, also the columns that the
                    // statement leaves alone.
                    NormalizeMode::Update => normalize_contract_value(collection, column, value)?,
                };
                normalized.push((column.name.clone(), value));
            }
            None => {
                // Runtime-managed timestamp columns: auto-fill with now
                // when the contract opted in. Both get the same value on
                // first insert so callers can order by either.
                if contract.timestamps_enabled
                    && (column.name == "created_at" || column.name == "updated_at")
                {
                    normalized.push((column.name.clone(), Value::UnsignedInteger(now_ms)));
                    continue;
                }
                if let Some(value) =
                    column_default_value(contract, collection, column, default_time_ms)?
                {
                    normalized.push((column.name.clone(), value));
                } else if column.not_null {
                    return Err(ContractError::Query(format!(
                        "missing required column '{}' for collection '{}'",
                        column.name, collection
                    )));
                } else if matches!(column.name.as_str(), "created_at" | "updated_at") {
                    normalized.push((column.name.clone(), Value::Null));
                }
            }
        }
    }

    for (name, value) in fields {
        if !declared_names.contains(&name) {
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
    if !contract.declared_model.is_table() {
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
                    return Err(ContractError::Query(format!(
                        "primary key '{}' in collection '{}' requires non-null column '{}'",
                        rule.name, collection, column
                    )))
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
    if !contract.declared_model.is_table() {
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
                        return Err(ContractError::Query(format!(
                            "primary key '{}' in collection '{}' requires non-null column '{}'",
                            rule.name, collection, column
                        )))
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
    let declared_rules = if contract.declared_model.is_table()
        && !(contract.declared_columns.is_empty()
            && contract
                .table_def
                .as_ref()
                .map(|table| table.columns.is_empty())
                .unwrap_or(true))
    {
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
                        vector_dimension: rule.vector_dimension,
                    },
                )
            })
            .collect()
    } else {
        HashMap::new()
    };

    let unique_columns = if contract.declared_model.is_table() {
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

    if plan.timestamps_enabled && (column == "created_at" || column == "updated_at") {
        return Err(ContractError::Query(format!(
            "collection '{}' manages '{}' automatically — do not set it in UPDATE",
            collection, column
        )));
    }

    if let Some(rule) = plan.declared_rules.get(column) {
        let rule = ResolvedColumnRule {
            name: rule.name.clone(),
            data_type: rule.data_type,
            data_type_name: rule.data_type_name.clone(),
            not_null: rule.not_null,
            default: None,
            enum_variants: rule.enum_variants.clone(),
            vector_dimension: rule.vector_dimension,
        };
        normalize_new_value(collection, &rule, value)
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
        vector_dimension: rule.vector_dimension,
    };
    normalize_new_value(collection, &rule, value)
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
            if matches!(
                constraint.constraint_type,
                reddb_types::ConstraintType::PrimaryKey
            ) && !constraint.columns.is_empty()
            {
                rules.push(UniquenessRule {
                    name: constraint.name.clone(),
                    columns: constraint.columns.clone(),
                    primary_key: true,
                });
            } else if matches!(
                constraint.constraint_type,
                reddb_types::ConstraintType::Unique
            ) && !constraint.columns.is_empty()
            {
                rules.push(UniquenessRule {
                    name: constraint.name.clone(),
                    columns: constraint.columns.clone(),
                    primary_key: false,
                });
            }
        }
    } else {
        for column in &contract.declared_columns {
            if column.primary_key {
                rules.push(UniquenessRule {
                    name: format!("pk_{}", column.name),
                    columns: vec![column.name.clone()],
                    primary_key: true,
                });
            } else if column.unique {
                rules.push(UniquenessRule {
                    name: format!("uniq_{}", column.name),
                    columns: vec![column.name.clone()],
                    primary_key: false,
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
        vector_dimension: declared_vector_dimension(sql_type),
    };
    normalize_new_value(context, &rule, value)
}

/// [`normalize_contract_value`] for a value that a statement writes. Rows from
/// older versions can have a vector of another length than `VECTOR(n)`; they
/// stay readable, and their other columns can still be updated.
fn normalize_new_value(
    collection: &str,
    column: &ResolvedColumnRule,
    value: Value,
) -> ContractResult<Value> {
    let value = normalize_contract_value(collection, column, value)?;
    check_vector_length(collection, column, &value)?;
    Ok(value)
}

fn check_vector_length(
    collection: &str,
    column: &ResolvedColumnRule,
    value: &Value,
) -> ContractResult<()> {
    match (column.vector_dimension, value) {
        (Some(expected), Value::Vector(vector)) if vector.len() != expected => {
            Err(ContractError::Query(format!(
                "column '{}' in collection '{}' is VECTOR({expected}), but the vector has {} values",
                column.name,
                collection,
                vector.len()
            )))
        }
        _ => Ok(()),
    }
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
    if let Some(number) = numbers::whole_number(&value, target) {
        return Ok(number);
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
        (DataType::Vector, Value::Array(_)) => {
            return coerce_contract_literal(
                collection,
                &column.name,
                column,
                &value.display_string(),
            );
        }
        (DataType::Json, Value::Array(items)) => {
            if let Some(json) = reddb_types::coerce::list_to_sql_json(items) {
                return Ok(json);
            }
        }
        _ => {}
    }

    let Some(raw) = value_to_coercion_input(&value, target) else {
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
    if (default == "UUIDV7()" || default == "GEN_RANDOM_UUID()")
        && matches!(column.data_type, DataType::Uuid | DataType::Text)
        && contract
            .table_def
            .as_ref()
            .and_then(|table| table.get_column(&column.name))
            .and_then(|definition| definition.metadata.get("default_expression"))
            .is_some_and(|expression| expression == "UUIDV7" || expression == "GEN_RANDOM_UUID")
    {
        let bytes = if default == "UUIDV7()" {
            crate::query::runtime::uuid_gen::generate_uuid_v7(default_time_ms.max(0) as u64)
        } else {
            crate::query::runtime::uuid_gen::generate_uuid_v4()
        };
        return Ok(Some(if column.data_type == DataType::Uuid {
            Value::Uuid(bytes)
        } else {
            Value::Text(std::sync::Arc::from(
                crate::query::runtime::uuid_gen::format_uuid_bytes(&bytes),
            ))
        }));
    }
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
    let value = coerce_contract_literal(collection, &column.name, column, default)?;
    check_vector_length(collection, column, &value)?;
    Ok(Some(value))
}

fn coerce_contract_literal(
    collection: &str,
    column_name: &str,
    column: &ResolvedColumnRule,
    raw: &str,
) -> ContractResult<Value> {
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
                Err(err) => Err(ContractError::Query(format!(
                    "failed to coerce column '{}' in collection '{}' to '{}': {}",
                    column_name, collection, column.data_type_name, err
                ))),
            },
        },
        DataType::Duration => raw.parse::<i64>().map(Value::Duration).map_err(|err| {
            ContractError::Query(format!(
                "failed to coerce column '{}' in collection '{}' to '{}': {}",
                column_name, collection, column.data_type_name, err
            ))
        }),
        DataType::Cron => {
            let sql_type = reddb_types::SqlTypeName::parse_declared(&column.data_type_name);
            reddb_types::cron::column_timezone(&sql_type)
                .and_then(|timezone| reddb_types::CronSchedule::parse(raw, timezone))
                .map(|value| Value::Cron(std::sync::Arc::new(value)))
                .map_err(|error| ContractError::Query(format!(
                    "invalid CRON for column '{column_name}' in collection '{collection}': {error}"
                )))
        }
        DataType::Array => Err(ContractError::Query(format!(
            "column '{}' in collection '{}' requires '{}' and only typed values are accepted for this type",
            column_name, collection, column.data_type_name
        ))),
        _ => coerce_schema_value(raw, target, Some(column.enum_variants.as_slice())).map_err(
            |err| {
                ContractError::Query(format!(
                    "failed to coerce column '{}' in collection '{}' to '{}': {}",
                    column_name, collection, column.data_type_name, err
                ))
            },
        ),
    }
}

pub(crate) fn value_matches_declared_type(value: &Value, target: DataType) -> bool {
    matches!(
        (value, target),
        (Value::Null, _)
            | (Value::Integer(_), DataType::Integer)
            | (Value::UnsignedInteger(_), DataType::UnsignedInteger)
            | (Value::Float(_), DataType::Float)
            | (Value::Temperature(_), DataType::Temperature)
            | (Value::Cron(_), DataType::Cron)
            | (Value::Text(_), DataType::Text)
            | (Value::Blob(_), DataType::Blob)
            | (Value::Boolean(_), DataType::Boolean)
            | (Value::Timestamp(_), DataType::Timestamp)
            | (Value::Duration(_), DataType::Duration)
            | (Value::IpAddr(_), DataType::IpAddr)
            | (Value::MacAddr(_), DataType::MacAddr)
            | (Value::Vector(_), DataType::Vector)
            | (Value::Json(_), DataType::Json)
            | (Value::Uuid(_), DataType::Uuid)
            | (Value::NodeRef(_), DataType::NodeRef)
            | (Value::EdgeRef(_), DataType::EdgeRef)
            | (Value::VectorRef(_, _), DataType::VectorRef)
            | (Value::RowRef(_, _), DataType::RowRef)
            | (Value::Color(_), DataType::Color)
            | (Value::Email(_), DataType::Email)
            | (Value::Url(_), DataType::Url)
            | (Value::Phone(_), DataType::Phone)
            | (Value::Semver(_), DataType::Semver)
            | (Value::Cidr(_, _), DataType::Cidr)
            | (Value::Date(_), DataType::Date)
            | (Value::Time(_), DataType::Time)
            | (Value::Decimal(_), DataType::Decimal)
            | (Value::DecimalText(_), DataType::DecimalText)
            | (Value::EnumValue(_), DataType::Enum)
            | (Value::Array(_), DataType::Array)
            | (Value::TimestampMs(_), DataType::TimestampMs)
            | (Value::Ipv4(_), DataType::Ipv4)
            | (Value::Ipv6(_), DataType::Ipv6)
            | (Value::Subnet(_, _), DataType::Subnet)
            | (Value::Port(_), DataType::Port)
            | (Value::Latitude(_), DataType::Latitude)
            | (Value::Longitude(_), DataType::Longitude)
            | (Value::GeoPoint(_, _), DataType::GeoPoint)
            | (Value::Country2(_), DataType::Country2)
            | (Value::Country3(_), DataType::Country3)
            | (Value::Lang2(_), DataType::Lang2)
            | (Value::Lang5(_), DataType::Lang5)
            | (Value::Currency(_), DataType::Currency)
            | (Value::ColorAlpha(_), DataType::ColorAlpha)
            | (Value::BigInt(_), DataType::BigInt)
            | (Value::KeyRef(_), DataType::KeyRef)
            | (Value::DocRef(_, _), DataType::DocRef)
            | (Value::TableRef(_), DataType::TableRef)
            | (Value::PageRef(_), DataType::PageRef)
            | (Value::Secret(_), DataType::Secret)
            | (Value::Password(_), DataType::Password)
    )
}

fn value_to_coercion_input(value: &Value, target: DataType) -> Option<String> {
    match value {
        Value::Timestamp(_) | Value::TimestampMs(_) if target == DataType::Text => {
            reddb_types::coerce::sql_timestamp_text(value)
        }
        Value::Null => None,
        Value::Integer(value) => Some(value.to_string()),
        Value::UnsignedInteger(value) => Some(value.to_string()),
        Value::Float(value) => Some(value.to_string()),
        Value::Text(value) => Some(value.to_string()),
        Value::Blob(value) => String::from_utf8(value.clone()).ok(),
        Value::Boolean(value) => Some(value.to_string()),
        Value::Timestamp(value) => Some(value.to_string()),
        Value::Duration(value) => Some(value.to_string()),
        Value::IpAddr(value) => Some(value.to_string()),
        Value::MacAddr(value) => Some(format!(
            "{:02x}:{:02x}:{:02x}:{:02x}:{:02x}:{:02x}",
            value[0], value[1], value[2], value[3], value[4], value[5]
        )),
        Value::Json(value) => Some(String::from_utf8_lossy(value).to_string()),
        Value::Email(value) => Some(value.clone()),
        Value::Url(value) => Some(value.clone()),
        Value::Phone(value) => Some(value.to_string()),
        Value::Semver(value) => Some(format!(
            "{}.{}.{}",
            value / 1_000_000,
            (value / 1_000) % 1_000,
            value % 1_000
        )),
        Value::Date(_) | Value::Time(_) => Some(value.display_string()),
        Value::Decimal(_) => {
            // The payload is scaled. Keep the declared scale in text, but
            // let an integral decimal pass through an integer parser.
            let mut text = value.display_string();
            if target != DataType::Text && text.ends_with(".0000") {
                text.truncate(text.len() - ".0000".len());
            }
            Some(text)
        }
        Value::DecimalText(value) => Some(value.clone()),
        Value::TimestampMs(value) => Some(value.to_string()),
        Value::Ipv4(value) => Some(format!(
            "{}.{}.{}.{}",
            (value >> 24) & 0xFF,
            (value >> 16) & 0xFF,
            (value >> 8) & 0xFF,
            value & 0xFF
        )),
        Value::Port(value) => Some(value.to_string()),
        Value::Latitude(value) => Some((*value as f64 / 1_000_000.0).to_string()),
        Value::Longitude(value) => Some((*value as f64 / 1_000_000.0).to_string()),
        Value::GeoPoint(lat, lon) => Some(format!(
            "{},{}",
            *lat as f64 / 1_000_000.0,
            *lon as f64 / 1_000_000.0
        )),
        Value::BigInt(value) => Some(value.to_string()),
        Value::TableRef(value) => Some(value.clone()),
        Value::PageRef(value) => Some(value.to_string()),
        Value::Password(value) => Some(value.clone()),
        _ => None,
    }
}
