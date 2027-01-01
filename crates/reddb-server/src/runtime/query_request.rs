use super::{OwnedQueryResult, RedDBRuntime, RuntimeQueryResult};
use crate::storage::query::planner::reuse::mixes_up_values;
use crate::storage::query::planner::shape::{bind_parameterized_query, parameterize_query_expr};
use crate::storage::query::user_params;
use crate::{RedDBError, RedDBResult};
use reddb_rql::ast::QueryExpr;
use reddb_rql::modes::parse_multi;
use reddb_types::Value;
use std::collections::BTreeMap;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;

const DEFAULT_PREPARED_CAPACITY: usize = 1_024;
pub(crate) const MAX_REPLANS: usize = 3;
pub(crate) const NEEDS_REPLAN: &str = "prepared_needs_replan";

#[derive(Debug, Clone, PartialEq)]
pub enum ParamValue {
    Null,
    Bool(bool),
    Int64(i64),
    UInt64(u64),
    Float64(f64),
    DecimalText(String),
    Text(String),
    Bytes(Vec<u8>),
    Vector(Vec<f32>),
    Array(Vec<Value>),
    Json(Vec<u8>),
    Timestamp(i64),
    TimestampMs(i64),
    Uuid([u8; 16]),
}

impl From<ParamValue> for Value {
    fn from(value: ParamValue) -> Self {
        match value {
            ParamValue::Null => Self::Null,
            ParamValue::Bool(value) => Self::Boolean(value),
            ParamValue::Int64(value) => Self::Integer(value),
            ParamValue::UInt64(value) => Self::UnsignedInteger(value),
            ParamValue::Float64(value) => Self::Float(value),
            ParamValue::DecimalText(value) => Self::DecimalText(value),
            ParamValue::Text(value) => Self::text(value),
            ParamValue::Bytes(value) => Self::Blob(value),
            ParamValue::Vector(value) => Self::Vector(value),
            ParamValue::Array(value) => Self::Array(value),
            ParamValue::Json(value) => Self::Json(value),
            ParamValue::Timestamp(value) => Self::Timestamp(value),
            ParamValue::TimestampMs(value) => Self::TimestampMs(value),
            ParamValue::Uuid(value) => Self::Uuid(value),
        }
    }
}

impl ParamValue {
    pub(crate) fn from_json_bytes(input: &[u8]) -> Result<Self, String> {
        crate::json::canonicalize_v1(input).map(Self::Json)
    }
    pub fn decode_json(value: &crate::json::Value) -> Result<Self, String> {
        use crate::json::Value as JsonValue;
        match value {
            JsonValue::Null => Ok(Self::Null),
            JsonValue::Bool(value) => Ok(Self::Bool(*value)),
            JsonValue::Integer(value) => Ok(Self::Int64(*value)),
            JsonValue::Number(n) if !n.is_finite() => Err("non-finite JSON number".to_string()),
            JsonValue::Number(n) => Ok(Self::Float64(*n)),
            JsonValue::Decimal(value) => Ok(Self::DecimalText(value.clone())),
            JsonValue::String(value) => Ok(Self::Text(value.clone())),
            JsonValue::Array(items) => {
                if items.iter().all(|value| {
                    matches!(
                        value,
                        JsonValue::Integer(_) | JsonValue::Number(_) | JsonValue::Decimal(_)
                    )
                }) {
                    Ok(Self::Vector(
                        items
                            .iter()
                            .map(|value| {
                                value
                                    .as_f32()
                                    .ok_or_else(|| "invalid numeric vector coordinate".to_string())
                            })
                            .collect::<Result<Vec<_>, _>>()?,
                    ))
                } else {
                    crate::json::to_vec(value).map(Self::Json)
                }
            }
            JsonValue::Object(map) => {
                if map.len() == 1 {
                    if let Some(encoded) = map.get("$bytes") {
                        return encoded
                            .as_str()
                            .and_then(|s| reddb_types::encoding::base64::Base64::Standard.decode(s))
                            .map(Self::Bytes)
                            .ok_or_else(|| "invalid $bytes base64 envelope".to_string());
                    }
                    if let Some(value) = map.get("$ts") {
                        if let Some(timestamp) = json_i64(value) {
                            return Ok(Self::Timestamp(timestamp));
                        }
                    }
                    if let Some(JsonValue::String(value)) = map.get("$uuid") {
                        if let Ok(uuid) = crate::crypto::Uuid::parse_str(value) {
                            return Ok(Self::Uuid(*uuid.as_bytes()));
                        }
                    }
                    if let Some(JsonValue::String(encoded)) = map.get("$float") {
                        return Ok(match encoded.as_str() {
                            "NaN" => Self::Float64(f64::NAN),
                            "Infinity" | "+Infinity" | "inf" | "+inf" => {
                                Self::Float64(f64::INFINITY)
                            }
                            "-Infinity" | "-inf" => Self::Float64(f64::NEG_INFINITY),
                            _ => Self::Json(crate::json::to_vec(value).unwrap_or_default()),
                        });
                    }
                    crate::bail_if!(
                        map.contains_key("$number") || map.contains_key("$decimalText"),
                        "superseded exact-number envelope".to_string()
                    );
                    if let Some(value) = map.get("$int") {
                        return json_i64(value)
                            .map(Self::Int64)
                            .ok_or_else(|| "invalid $int exact-number envelope".to_string());
                    }
                    if let Some(value) = map.get("$uint") {
                        if let JsonValue::String(value) = value {
                            return value
                                .parse::<u64>()
                                .map(Self::UInt64)
                                .map_err(|_| "invalid $uint exact-number envelope".to_string());
                        }
                        return Err("invalid $uint exact-number envelope".to_string());
                    }
                    if let Some(JsonValue::String(value)) = map.get("$decimal") {
                        return Ok(Self::DecimalText(value.clone()));
                    }
                }
                crate::json::to_vec(value).map(Self::Json)
            }
        }
    }
    pub fn decode_json_lossy(value: &crate::json::Value) -> Self {
        if let (crate::json::Value::Number(_), Some(whole)) = (value, json_i64(value)) {
            return Self::Int64(whole);
        }
        Self::decode_json(value)
            .unwrap_or_else(|_| Self::Json(crate::json::to_vec(value).unwrap_or_default()))
    }
}

fn json_i64(value: &crate::json::Value) -> Option<i64> {
    match value {
        crate::json::Value::Integer(value) => Some(*value),
        crate::json::Value::Number(n) if n.fract() == 0.0 => value.as_i64(),
        crate::json::Value::String(value) => value.parse::<i64>().ok(),
        _ => None,
    }
}

#[derive(Debug, Clone)]
enum QuerySource {
    Sql(String),
    Prepared(PreparedId),
}

#[derive(Debug, Clone)]
pub struct QueryRequest {
    source: QuerySource,
    params: Vec<ParamValue>,
    commit_policy: Option<crate::replication::CommitPolicy>,
    pinned: bool,
}

impl QueryRequest {
    pub fn sql(sql: impl Into<String>, params: Vec<ParamValue>) -> Self {
        Self {
            source: QuerySource::Sql(sql.into()),
            params,
            commit_policy: None,
            pinned: false,
        }
    }
    pub fn prepared(prepared_id: PreparedId, params: Vec<ParamValue>) -> Self {
        Self {
            source: QuerySource::Prepared(prepared_id),
            params,
            commit_policy: None,
            pinned: false,
        }
    }
    pub(crate) fn pinned(mut self) -> Self {
        self.pinned = true;
        self
    }
    pub fn with_commit_policy(mut self, commit_policy: crate::replication::CommitPolicy) -> Self {
        self.commit_policy = Some(commit_policy);
        self
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct PreparedId(u64);

impl PreparedId {
    pub const fn from_raw(value: u64) -> Self {
        Self(value)
    }
    pub const fn into_raw(self) -> u64 {
        self.0
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PreparedQuery {
    pub id: PreparedId,
    pub parameter_count: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ParamBinding {
    UserPlaceholders,
    AutoParameterizedLiterals,
}

#[derive(Debug, Clone)]
struct PreparedStatement {
    sql: Arc<str>,
    shape: QueryExpr,
    vectors: reddb_rql::parser::VectorBindings,
    parameter_count: usize,
    binding: ParamBinding,
    ddl_epoch: u64,
    owner: Option<crate::auth::UserId>,
}

pub struct PreparedRegistry {
    statements: parking_lot::RwLock<BTreeMap<PreparedId, Arc<PreparedStatement>>>,
    next_id: AtomicU64,
    #[cfg(test)]
    parse_count: AtomicU64,
    enabled: AtomicBool,
    capacity: NonZeroUsize,
}

impl PreparedRegistry {
    pub fn new() -> Self {
        Self::with_nonzero_capacity(
            NonZeroUsize::new(DEFAULT_PREPARED_CAPACITY)
                .expect("invariant: DEFAULT_PREPARED_CAPACITY is non-zero"),
        )
    }
    pub fn with_capacity(capacity: usize) -> RedDBResult<Self> {
        let capacity = NonZeroUsize::new(capacity).ok_or_else(|| {
            RedDBError::invalid_op("prepared registry capacity must be greater than zero")
        })?;
        Ok(Self::with_nonzero_capacity(capacity))
    }
    fn with_nonzero_capacity(capacity: NonZeroUsize) -> Self {
        Self {
            statements: parking_lot::RwLock::new(BTreeMap::new()),
            next_id: AtomicU64::new(1),
            #[cfg(test)]
            parse_count: AtomicU64::new(0),
            enabled: AtomicBool::new(!prepared_disabled_from_env()),
            capacity,
        }
    }
    pub fn prepare(&self, runtime: &RedDBRuntime, sql: &str) -> RedDBResult<PreparedQuery> {
        self.ensure_enabled()?;
        #[cfg(test)]
        self.parse_count.fetch_add(1, Ordering::Relaxed);
        self.insert(runtime, sql, ParamBinding::UserPlaceholders, None)
    }
    pub fn prepare_auto_parameterized(
        &self,
        runtime: &RedDBRuntime,
        sql: &str,
    ) -> RedDBResult<PreparedQuery> {
        self.ensure_enabled()?;
        self.insert(runtime, sql, ParamBinding::AutoParameterizedLiterals, None)
    }
    pub(crate) fn prepare_for(
        &self,
        runtime: &RedDBRuntime,
        sql: &str,
        owner: Option<crate::auth::UserId>,
    ) -> RedDBResult<PreparedQuery> {
        self.ensure_enabled()?;
        self.insert(runtime, sql, ParamBinding::AutoParameterizedLiterals, owner)
    }
    pub(crate) fn check_owner(
        &self,
        id: PreparedId,
        caller: Option<&crate::auth::UserId>,
    ) -> RedDBResult<()> {
        self.ensure_enabled()?;
        if self.get(id)?.owner.as_ref() == caller {
            Ok(())
        } else {
            Err(not_found())
        }
    }
    fn plan(
        runtime: &RedDBRuntime,
        sql: &str,
        binding: ParamBinding,
    ) -> RedDBResult<PreparedStatement> {
        let ddl_epoch = runtime.ddl_epoch();
        let statement = super::within_clause::inner_statement(sql).map_err(RedDBError::Query)?;
        let (parsed, vectors) = super::impl_core::parse_for_binding(statement)?;
        let parsed = runtime.resolve_keyword_columns(parsed);
        let mut indices = match &parsed {
            QueryExpr::Explain(explain) => user_params::collect_indices(&explain.inner),
            other => user_params::collect_indices(other),
        };
        indices.extend(vectors.indices());
        if binding == ParamBinding::UserPlaceholders || !indices.is_empty() {
            let parameter_count = indices.iter().copied().max().map_or(0, |index| index + 1);
            user_params::validate(&indices, parameter_count).map_err(RedDBError::query)?;
            return Ok(PreparedStatement {
                sql: Arc::from(sql),
                shape: parsed,
                vectors,
                parameter_count,
                binding: ParamBinding::UserPlaceholders,
                ddl_epoch,
                owner: None,
            });
        }
        let (shape, parameter_count) = match parameterize_query_expr(&parsed) {
            Some(form) if !mixes_up_values(statement, &form) => (form.shape, form.parameter_count),
            _ => (parsed, 0),
        };
        Ok(PreparedStatement {
            sql: Arc::from(sql),
            shape,
            vectors,
            parameter_count,
            binding,
            ddl_epoch,
            owner: None,
        })
    }
    fn insert(
        &self,
        runtime: &RedDBRuntime,
        sql: &str,
        binding: ParamBinding,
        owner: Option<crate::auth::UserId>,
    ) -> RedDBResult<PreparedQuery> {
        let mut statement = Self::plan(runtime, sql, binding)?;
        statement.owner = owner;
        let parameter_count = statement.parameter_count;
        let statement = Arc::new(statement);
        let mut statements = self.statements.write();
        let id = PreparedId(self.next_id.fetch_add(1, Ordering::Relaxed));
        if statements.len() == self.capacity.get() {
            statements.pop_first();
        }
        statements.insert(id, statement);
        Ok(PreparedQuery {
            id,
            parameter_count,
        })
    }
    fn current(
        &self,
        runtime: &RedDBRuntime,
        id: PreparedId,
    ) -> RedDBResult<Arc<PreparedStatement>> {
        let mut statement = self.get(id)?;
        for _ in 0..MAX_REPLANS {
            if statement.ddl_epoch == runtime.ddl_epoch() {
                return Ok(statement);
            }
            #[cfg(test)]
            self.parse_count.fetch_add(1, Ordering::Relaxed);
            let replanned = Arc::new(PreparedStatement {
                owner: statement.owner.clone(),
                ..Self::plan(runtime, &statement.sql, statement.binding)?
            });
            if let Some(stored) = self.statements.write().get_mut(&id) {
                *stored = Arc::clone(&replanned);
            }
            statement = replanned;
        }
        if statement.ddl_epoch == runtime.ddl_epoch() {
            return Ok(statement);
        }
        Err(RedDBError::Query(NEEDS_REPLAN.to_string()))
    }
    pub fn disable(&self) {
        self.enabled.store(false, Ordering::Release);
    }
    pub fn is_enabled(&self) -> bool {
        self.enabled.load(Ordering::Acquire)
    }
    pub(crate) fn reads_whole_rows(&self, id: PreparedId) -> bool {
        let statements = self.statements.read();
        let shape = statements.get(&id).map(|statement| &statement.shape);
        matches!(shape, Some(QueryExpr::Table(query))
            if reddb_rql::sql_lowering::effective_table_projections(query)
                .iter()
                .any(|column| matches!(column, reddb_rql::ast::Projection::All)))
    }
    pub(crate) fn try_point_read(
        &self,
        runtime: &RedDBRuntime,
        id: PreparedId,
        params: &[ParamValue],
    ) -> Option<RedDBResult<RuntimeQueryResult>> {
        let [param] = params else {
            return None;
        };
        let statements = self.statements.read();
        let statement = statements.get(&id)?;
        if statement.binding != ParamBinding::UserPlaceholders
            || !matches!(statement.shape, QueryExpr::Table(_))
        {
            return None;
        }
        runtime.try_fast_param_indexed_lookup(&statement.sql, &[Value::from(param.clone())])
    }
    pub(crate) fn with_shape(&self, id: PreparedId, inspect: impl FnOnce(&QueryExpr)) {
        if let Some(statement) = self.statements.read().get(&id) {
            inspect(&statement.shape);
        }
    }
    pub(crate) fn insert_on_conflict_do_select(
        &self,
        id: PreparedId,
    ) -> Option<reddb_rql::ast::InsertQuery> {
        use reddb_rql::ast::OnConflictAction;
        let statements = self.statements.read();
        let QueryExpr::Insert(insert) = &statements.get(&id)?.shape else {
            return None;
        };
        insert
            .on_conflict
            .as_ref()
            .filter(|clause| matches!(clause.action, OnConflictAction::DoSelect))?;
        Some(insert.clone())
    }
    pub fn ddl_epoch(&self, id: PreparedId) -> Option<u64> {
        self.statements
            .read()
            .get(&id)
            .map(|statement| statement.ddl_epoch)
    }
    #[doc(hidden)]
    pub fn is_table_dml(&self, id: PreparedId) -> bool {
        let statements = self.statements.read();
        matches!(
            statements.get(&id).map(|statement| &statement.shape),
            Some(QueryExpr::Insert(_) | QueryExpr::Update(_) | QueryExpr::Delete(_))
        )
    }
    #[cfg(test)]
    pub(crate) fn parse_count(&self) -> u64 {
        self.parse_count.load(Ordering::Relaxed)
    }
    pub fn release(&self, id: PreparedId) {
        self.statements.write().remove(&id);
    }
    fn get(&self, id: PreparedId) -> RedDBResult<Arc<PreparedStatement>> {
        self.ensure_enabled()?;
        self.statements
            .read()
            .get(&id)
            .cloned()
            .ok_or_else(not_found)
    }
    fn ensure_enabled(&self) -> RedDBResult<()> {
        if self.enabled.load(Ordering::Acquire) {
            Ok(())
        } else {
            Err(RedDBError::query("prepared statements disabled"))
        }
    }
}

fn not_found() -> RedDBError {
    RedDBError::query("prepared statement not found or expired")
}

fn prepared_disabled_from_env() -> bool {
    static FLAG: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *FLAG.get_or_init(|| {
        std::env::var("REDDB_DISABLE_PREPARED")
            .ok()
            .is_some_and(|value| {
                matches!(
                    value.trim().to_ascii_lowercase().as_str(),
                    "1" | "true" | "on" | "yes"
                )
            })
    })
}

impl Default for PreparedRegistry {
    fn default() -> Self {
        Self::new()
    }
}

#[derive(Debug, Clone)]
enum BoundStatement {
    Sql {
        sql: String,
        params: Vec<Value>,
        preparsed_batch_insert: Option<Box<super::impl_fast_path::FastLiteralBatchInsert>>,
    },
    Prepared {
        sql: Arc<str>,
        expr: Box<QueryExpr>,
        params: Vec<Value>,
        text_says_all: bool,
    },
}

fn bind_prepared_statement(
    prepared: &PreparedStatement,
    params: &[Value],
) -> RedDBResult<QueryExpr> {
    match prepared.binding {
        ParamBinding::UserPlaceholders => match &prepared.shape {
            QueryExpr::Explain(explain) => {
                let bound_inner =
                    user_params::bind_with_vectors(&explain.inner, &prepared.vectors, params)
                        .map_err(RedDBError::query)?;
                Ok(QueryExpr::Explain(reddb_rql::ast::ExplainQuery {
                    inner: Box::new(bound_inner),
                }))
            }
            other => user_params::bind_with_vectors(other, &prepared.vectors, params)
                .map_err(RedDBError::query),
        },
        ParamBinding::AutoParameterizedLiterals if prepared.parameter_count == 0 => {
            crate::bail_if!(
                !params.is_empty(),
                Query,
                "this prepared statement takes no values, got {}; use $1 for a value",
                params.len()
            );
            Ok(prepared.shape.clone())
        }
        ParamBinding::AutoParameterizedLiterals => {
            bind_parameterized_query(&prepared.shape, params, prepared.parameter_count)
                .ok_or_else(|| RedDBError::query("prepared bind failed"))
        }
    }
}

#[cfg(test)]
thread_local! {
    static TEST_B114A_BIND_FAST_BATCH_INSERT_HITS: std::cell::Cell<usize> =
        const { std::cell::Cell::new(0) };
}

#[cfg(test)]
fn reset_b114a_bind_fast_batch_insert_hits() {
    TEST_B114A_BIND_FAST_BATCH_INSERT_HITS.with(|c| c.set(0));
}

#[cfg(test)]
fn b114a_bind_fast_batch_insert_hits() -> usize {
    TEST_B114A_BIND_FAST_BATCH_INSERT_HITS.with(|c| c.get())
}

#[derive(Debug, Clone)]
pub struct BoundRequest {
    statement: BoundStatement,
    commit_policy: Option<crate::replication::CommitPolicy>,
    statement_kind: (bool, bool),
}

impl BoundRequest {
    pub fn prepared_expr(&self) -> Option<&QueryExpr> {
        match &self.statement {
            BoundStatement::Prepared { expr, .. } => Some(expr.as_ref()),
            BoundStatement::Sql { .. } => None,
        }
    }
    pub(crate) fn names_a_scope(&self) -> bool {
        let sql: &str = match &self.statement {
            BoundStatement::Prepared { sql, .. } => sql.as_ref(),
            BoundStatement::Sql { sql, .. } => sql.as_str(),
        };
        !matches!(super::within_clause::try_strip_within_prefix(sql), Ok(None))
    }
}

pub struct QueryRequestExecutor<'a> {
    runtime: &'a RedDBRuntime,
    prepared: &'a PreparedRegistry,
}

impl<'a> QueryRequestExecutor<'a> {
    pub fn new(runtime: &'a RedDBRuntime, prepared: &'a PreparedRegistry) -> Self {
        Self { runtime, prepared }
    }
    pub fn bind(&self, request: QueryRequest) -> RedDBResult<BoundRequest> {
        let commit_policy = request.commit_policy;
        let params = request
            .params
            .into_iter()
            .map(Value::from)
            .collect::<Vec<_>>();
        let (statement, statement_kind) = match request.source {
            QuerySource::Sql(sql) => {
                check_session_read_only_sql_with_params(&sql, None, params.len())?;
                let trimmed = sql.trim();
                let preparsed = if params.is_empty()
                    && trimmed.len() >= 24
                    && trimmed.as_bytes()[..6].eq_ignore_ascii_case(b"INSERT")
                    && self.runtime.can_preparse_fast_literal_batch_insert()
                {
                    super::impl_fast_path::parse_fast_literal_batch_insert(trimmed)
                } else {
                    None
                };
                let (kind, preparsed_batch_insert) = if let Some(parsed) = preparsed {
                    #[cfg(test)]
                    TEST_B114A_BIND_FAST_BATCH_INSERT_HITS.with(|c| c.set(c.get() + 1));
                    ((true, false), Some(Box::new(parsed)))
                } else {
                    (commit_statement_kind(&sql, None, params.len())?, None)
                };
                if kind.0 {
                    self.runtime
                        .validated_request_commit_policy(commit_policy)?;
                }
                (
                    BoundStatement::Sql {
                        sql,
                        params,
                        preparsed_batch_insert,
                    },
                    kind,
                )
            }
            QuerySource::Prepared(id) => {
                let prepared = if request.pinned {
                    let prepared = self.prepared.get(id)?;
                    crate::bail_if!(
                        prepared.ddl_epoch != self.runtime.ddl_epoch(),
                        RedDBError::Query(NEEDS_REPLAN.to_string())
                    );
                    prepared
                } else {
                    self.prepared.current(self.runtime, id)?
                };
                let expr = bind_prepared_statement(&prepared, &params)?;
                let kind = commit_statement_kind(&prepared.sql, Some(&expr), params.len())?;
                check_session_read_only_sql(&prepared.sql, Some(&expr))?;
                if kind.0 {
                    self.runtime
                        .validated_request_commit_policy(commit_policy)?;
                }
                let text_says_all =
                    prepared.binding == ParamBinding::UserPlaceholders || params.is_empty();
                (
                    BoundStatement::Prepared {
                        sql: Arc::clone(&prepared.sql),
                        expr: Box::new(expr),
                        params,
                        text_says_all,
                    },
                    kind,
                )
            }
        };
        Ok(BoundRequest {
            statement,
            commit_policy,
            statement_kind,
        })
    }
    pub fn execute_bound(&self, bound: BoundRequest) -> RedDBResult<OwnedQueryResult> {
        self.run_bound(bound)
            .and_then(|result| self.runtime.own_query_result(result))
    }
    fn resolve_effective_commit_policy(
        &self,
        connection: u64,
        in_transaction: bool,
        statement_kind: (bool, bool),
        requested_policy: Option<crate::replication::CommitPolicy>,
    ) -> RedDBResult<Option<crate::replication::CommitPolicy>> {
        let (is_write, is_commit) = statement_kind;
        let is_commit = in_transaction && is_commit;
        if !(is_write || is_commit) {
            return Ok(None);
        }
        let mut policy = self
            .runtime
            .validated_request_commit_policy(requested_policy)?;
        let pinned = self.runtime.pending_commit_policy_get(connection);
        if let Some(pinned) = pinned {
            super::impl_replication_commit::reject_incomparable_commit_policies(pinned, policy)?;
            let floor = crate::replication::commit_resolution::CommitPolicyResolution {
                effective: pinned,
                source: crate::replication::commit_resolution::ResolutionSource::ClusterDefault,
                guardrail:
                    crate::replication::commit_resolution::GuardrailDisposition::NotApplicable,
            };
            match crate::replication::commit_resolution::resolve_request_commit_policy(
                floor,
                Some(policy),
            ) {
                Ok(resolution) => policy = resolution.effective,
                Err(_) if requested_policy.is_none() => policy = pinned,
                Err(error) => {
                    return Err(
                        super::impl_replication_commit::commit_policy_violation_error(error),
                    )
                }
            }
        }
        if in_transaction && is_write {
            self.runtime
                .pending_commit_policy_insert(connection, policy);
        }
        Ok(Some(policy))
    }
    fn finish_commit_policy(
        &self,
        connection: u64,
        in_transaction: bool,
        statement_kind: (bool, bool),
        requested_policy: Option<crate::replication::CommitPolicy>,
        effective: Option<crate::replication::CommitPolicy>,
        result: RedDBResult<RuntimeQueryResult>,
    ) -> RedDBResult<RuntimeQueryResult> {
        let (is_write, is_commit) = statement_kind;
        let is_commit = in_transaction && is_commit;
        let still_in_transaction = self.runtime.current_xid().is_some();
        if !still_in_transaction && (in_transaction || is_write || is_commit) {
            self.runtime.pending_commit_policy_remove(connection);
        }
        let result = result?;
        let catalog_commit = result.statement_type == "create" && result.bookmark.is_some();
        if catalog_commit
            || (!still_in_transaction
                && matches!(
                    result.statement_type,
                    "insert" | "update" | "delete" | "commit"
                ))
        {
            let lsn = result
                .bookmark
                .as_deref()
                .map(|bookmark| {
                    crate::replication::CausalBookmark::decode(bookmark)
                        .expect("runtime produced a valid commit bookmark")
                        .commit_lsn()
                })
                .unwrap_or(0);
            let policy = match effective {
                Some(policy) => policy,
                None => self
                    .runtime
                    .validated_request_commit_policy(requested_policy)?,
            };
            self.runtime.enforce_commit_policy_for_policy(lsn, policy)?;
        }
        Ok(result)
    }
    pub fn execute_prepared_direct(
        &self,
        id: PreparedId,
        params: &[Value],
    ) -> RedDBResult<RuntimeQueryResult> {
        let prepared = self.prepared.current(self.runtime, id)?;
        let statement_kind =
            commit_statement_kind(&prepared.sql, Some(&prepared.shape), params.len())?;
        check_session_read_only_sql(&prepared.sql, Some(&prepared.shape))?;
        let connection = super::execution_context::current_connection_id();
        let in_transaction = self.runtime.current_xid().is_some();
        let effective =
            self.resolve_effective_commit_policy(connection, in_transaction, statement_kind, None)?;
        #[cfg(all(feature = "server", not(target_family = "wasm")))]
        if let Some(cluster) = self.runtime.cluster_coordinator() {
            let expr = bind_prepared_statement(&prepared, params)?;
            let names_a_scope = !matches!(
                super::within_clause::try_strip_within_prefix(&prepared.sql),
                Ok(None)
            );
            let preparsed = (!names_a_scope).then_some(&expr);
            if let Some(cluster_result) = cluster.intercept_query_with_expr(
                &prepared.sql,
                params,
                preparsed,
                None,
                0,
                false,
            )? {
                return Ok(cluster_result);
            }
            let text_says_all =
                prepared.binding == ParamBinding::UserPlaceholders || params.is_empty();
            let values = text_says_all.then_some(params);
            let result = self.runtime.execute_prepared(&prepared.sql, expr, values);
            return self.finish_commit_policy(
                connection,
                in_transaction,
                statement_kind,
                None,
                effective,
                result,
            );
        }
        let can_short_way = (prepared.binding == ParamBinding::UserPlaceholders
            && prepared.vectors.searches().is_empty()
            && params.len() == prepared.parameter_count)
            || (prepared.binding == ParamBinding::AutoParameterizedLiterals
                && prepared.parameter_count == 0
                && params.is_empty());
        let values = can_short_way.then_some(params);
        let result = self
            .runtime
            .execute_prepared_lazy(&prepared.sql, values, || {
                bind_prepared_statement(&prepared, params)
            });
        self.finish_commit_policy(
            connection,
            in_transaction,
            statement_kind,
            None,
            effective,
            result,
        )
    }
    fn run_bound(&self, bound: BoundRequest) -> RedDBResult<RuntimeQueryResult> {
        match &bound.statement {
            BoundStatement::Sql { sql, params, .. } => {
                check_session_read_only_sql_with_params(sql, None, params.len())?
            }
            BoundStatement::Prepared { sql, expr, .. } => {
                check_session_read_only_sql(sql.as_ref(), Some(expr.as_ref()))?
            }
        }
        let connection = super::execution_context::current_connection_id();
        let in_transaction = self.runtime.current_xid().is_some();
        let effective = self.resolve_effective_commit_policy(
            connection,
            in_transaction,
            bound.statement_kind,
            bound.commit_policy,
        )?;
        #[cfg(all(feature = "server", not(target_family = "wasm")))]
        if let Some(cluster) = self.runtime.cluster_coordinator() {
            let names_a_scope = bound.names_a_scope();
            let (sql_ref, params_slice, preparsed): (&str, &[Value], Option<&QueryExpr>) =
                match &bound.statement {
                    BoundStatement::Sql { sql, params, .. } => {
                        (sql.as_str(), params.as_slice(), None)
                    }
                    BoundStatement::Prepared {
                        sql, expr, params, ..
                    } => {
                        let expr = (!names_a_scope).then_some(expr.as_ref());
                        (sql.as_ref(), params.as_slice(), expr)
                    }
                };
            if let Some(cluster_result) = cluster.intercept_query_with_expr(
                sql_ref,
                params_slice,
                preparsed,
                bound.commit_policy,
                0,
                false,
            )? {
                return Ok(cluster_result);
            }
        }
        let result = match bound.statement {
            BoundStatement::Sql {
                sql,
                params,
                preparsed_batch_insert,
            } => {
                let _preparsed_guard = preparsed_batch_insert.map(|parsed| {
                    super::impl_fast_path::PreparsedFastBatchInsertGuard::install(&sql, *parsed)
                });
                self.runtime.execute_bound_params(&sql, &params)
            }
            BoundStatement::Prepared {
                sql,
                expr,
                params,
                text_says_all,
            } => {
                let values = text_says_all.then_some(params.as_slice());
                self.runtime.execute_prepared(&sql, *expr, values)
            }
        };
        self.finish_commit_policy(
            connection,
            in_transaction,
            bound.statement_kind,
            bound.commit_policy,
            effective,
            result,
        )
    }
    pub fn execute(&self, request: QueryRequest) -> RedDBResult<OwnedQueryResult> {
        self.execute_bound(self.bind(request)?)
    }
}

#[cfg(all(feature = "server", not(target_family = "wasm")))]
pub(crate) const DIRECT_WRITE_IN_CLUSTER: &str = "this call can't be used in a cluster: it writes on one server only, and the rows would be lost. Send the change as SQL, with query() of the client or with POST /query";

impl RedDBRuntime {
    #[doc(hidden)]
    pub fn try_execute_prepared_tx_point(
        &self,
        registry: &PreparedRegistry,
        id: PreparedId,
        params: &[Value],
    ) -> Option<RedDBResult<(Arc<[Arc<str>]>, Vec<Vec<Value>>, bool)>> {
        use crate::telemetry::slow_query_logger::QueryKind;
        use reddb_rql::ast::{Expr, SelectItem};
        #[cfg(all(feature = "server", not(target_family = "wasm")))]
        if self.cluster_coordinator().is_some() {
            return None;
        }
        if self.current_xid().is_none()
            || self
                .resource_limits()
                .max_result_bytes
                .is_some_and(|n| n > 0)
        {
            return None;
        }
        let prepared = registry.current(self, id).ok()?;
        let QueryExpr::Table(table) = &prepared.shape else {
            return None;
        };
        if prepared.parameter_count != params.len()
            || table.select_items.is_empty()
            || !table.select_items.iter().all(|item| {
                matches!(
                    item,
                    SelectItem::Expr {
                        expr: Expr::Column { .. },
                        alias: None,
                        ..
                    }
                )
            })
        {
            return None;
        }
        let (_, token) = self
            .resolve_prepared_fast_select_token(&prepared.sql)
            .ok()??;
        let started = std::time::Instant::now();
        self.inner.node_load_telemetry.query_start();
        let result = self.try_execute_prepared_fast_select_token(token.as_ref(), params);
        let Some(result) = result.filter(|r| match r {
            Ok((_, _, document)) => {
                !document && matches!(self.ensure_integrity_tombstones_loaded(), Ok(false))
            }
            Err(_) => true,
        }) else {
            self.inner.node_load_telemetry.query_finish();
            return None;
        };
        let kind = if result.is_ok() {
            QueryKind::Select
        } else {
            QueryKind::Internal
        };
        self.finish_query_telemetry(&prepared.sql, started, kind, result.is_err());
        Some(result)
    }
    pub fn execute_prepared_direct(
        &self,
        registry: &PreparedRegistry,
        id: PreparedId,
        params: &[Value],
    ) -> RedDBResult<RuntimeQueryResult> {
        QueryRequestExecutor::new(self, registry).execute_prepared_direct(id, params)
    }
    #[inline]
    pub(crate) fn pending_commit_policy_get(
        &self,
        connection: u64,
    ) -> Option<crate::replication::CommitPolicy> {
        if self
            .inner
            .pending_commit_policies_count
            .load(Ordering::Acquire)
            == 0
        {
            return None;
        }
        self.inner
            .pending_commit_policies
            .lock()
            .get(&connection)
            .copied()
    }
    pub(crate) fn pending_commit_policy_insert(
        &self,
        connection: u64,
        policy: crate::replication::CommitPolicy,
    ) {
        let mut guard = self.inner.pending_commit_policies.lock();
        if guard.insert(connection, policy).is_none() {
            self.inner
                .pending_commit_policies_count
                .fetch_add(1, Ordering::Release);
        }
    }
    #[inline]
    pub(crate) fn pending_commit_policy_remove(&self, connection: u64) {
        if self
            .inner
            .pending_commit_policies_count
            .load(Ordering::Acquire)
            == 0
        {
            return;
        }
        let mut guard = self.inner.pending_commit_policies.lock();
        if guard.remove(&connection).is_some() {
            self.inner
                .pending_commit_policies_count
                .fetch_sub(1, Ordering::Release);
        }
    }
    pub(crate) fn execute_query_under_commit_policy(
        &self,
        sql: &str,
    ) -> RedDBResult<RuntimeQueryResult> {
        let Some(policy) = self.policy_to_wait_for() else {
            return self.execute_query(sql);
        };
        if self.current_xid().is_none()
            && self
                .inner
                .pending_commit_policies_count
                .load(Ordering::Acquire)
                == 0
        {
            check_session_read_only_sql_with_params(sql, None, 0)?;
            let receipt = super::transactional_replication::CommitReceiptScope::begin(self);
            let result = self.execute_query(sql)?;
            let lsn = receipt.lsn();
            drop(receipt);
            if self.current_xid().is_none() {
                let catalog_commit = result.statement_type == "create" && result.bookmark.is_some();
                if catalog_commit
                    || matches!(
                        result.statement_type,
                        "insert" | "update" | "delete" | "commit"
                    )
                {
                    let wait_lsn = lsn.unwrap_or_else(|| {
                        result
                            .bookmark
                            .as_deref()
                            .map(|bookmark| {
                                crate::replication::CausalBookmark::decode(bookmark)
                                    .expect("runtime produced a valid commit bookmark")
                                    .commit_lsn()
                            })
                            .unwrap_or(0)
                    });
                    self.enforce_commit_policy_for_policy(wait_lsn, policy)?;
                }
            }
            return Ok(result);
        }
        let prepared = PreparedRegistry::new();
        let executor = QueryRequestExecutor::new(self, &prepared);
        executor.run_bound(executor.bind(QueryRequest::sql(sql, Vec::new()))?)
    }
    pub(crate) fn execute_client_query_under_commit_policy(
        &self,
        sql: &str,
    ) -> RedDBResult<RuntimeQueryResult> {
        #[cfg(all(feature = "server", not(target_family = "wasm")))]
        if self.has_cluster_coordinator() {
            return self.execute_client_query(sql);
        }
        self.execute_query_under_commit_policy(sql)
    }
    pub(crate) fn execute_client_query(&self, sql: &str) -> RedDBResult<super::RuntimeQueryResult> {
        #[cfg(all(feature = "server", not(target_family = "wasm")))]
        if let Some(cluster) = self.cluster_coordinator() {
            if self.is_complete_local_read(&cluster, sql) {
                return self.execute_query(sql);
            }
            if let Some(result) = cluster.intercept_query(sql, &[], None, 0, false)? {
                return Ok(result);
            }
        }
        self.execute_query(sql)
    }
    #[cfg(all(feature = "server", not(target_family = "wasm")))]
    fn is_complete_local_read(
        &self,
        cluster: &crate::cluster::live_coordinator::LiveClusterCoordinator,
        sql: &str,
    ) -> bool {
        if !cluster.in_usable_transaction(self) {
            return false;
        }
        let Some(expr) = parse_client_statement(sql) else {
            return false;
        };
        matches!(
            expr,
            QueryExpr::Table(_) | QueryExpr::Join(_) | QueryExpr::Explain(_)
        ) && super::impl_core::query_expr_result_cache_scopes(&expr)
            .iter()
            .all(|collection| cluster.has_copy_of_every_range(collection))
    }
    pub(crate) fn check_direct_write(&self) -> RedDBResult<()> {
        #[cfg(all(feature = "server", not(target_family = "wasm")))]
        if self.has_cluster_coordinator()
            && !crate::cluster::live_coordinator::in_cluster_local_exec()
        {
            return Err(RedDBError::InvalidOperation(
                DIRECT_WRITE_IN_CLUSTER.to_string(),
            ));
        }
        Ok(())
    }
}

pub(super) fn parse_client_statement(sql: &str) -> Option<QueryExpr> {
    if super::impl_core::has_with_prefix(sql) {
        reddb_rql::parser::parse(sql)
            .ok()
            .and_then(|query| crate::storage::query::executors::inline_ctes(query).ok())
    } else {
        parse_multi(sql).ok()
    }
}

fn commit_statement_kind(
    sql: &str,
    prepared: Option<&QueryExpr>,
    parameter_count: usize,
) -> RedDBResult<(bool, bool)> {
    let mut inner = sql;
    while let Some((_, statement)) =
        super::within_clause::try_strip_within_prefix(inner).map_err(RedDBError::Query)?
    {
        inner = statement;
    }
    if prepared.is_none() && is_strict_simple_pk_select(inner, parameter_count) {
        return Ok((false, false));
    }
    if super::statement_frame::statement_is_write(inner) {
        return Ok((true, false));
    }
    if super::statement_frame::statement_is_vector_search(inner) {
        return Ok((false, false));
    }
    let parsed = if prepared.is_some() {
        None
    } else {
        parse_client_statement(inner)
    };
    let expr = prepared.or(parsed.as_ref());
    let write = matches!(
        expr,
        Some(QueryExpr::Insert(_) | QueryExpr::Update(_) | QueryExpr::Delete(_))
    ) || matches!(expr, Some(QueryExpr::CreateTable(create)) if create.collection_model == crate::catalog::CollectionModel::KV)
        || expr.is_none();
    let commit = matches!(
        expr,
        Some(QueryExpr::TransactionControl(
            reddb_rql::ast::TxnControl::Commit
        ))
    );
    Ok((write, commit))
}

pub(crate) fn check_session_read_only_sql(
    sql: &str,
    prepared: Option<&QueryExpr>,
) -> RedDBResult<()> {
    check_session_read_only_sql_with_params(sql, prepared, 0)
}

fn check_session_read_only_sql_with_params(
    sql: &str,
    prepared: Option<&QueryExpr>,
    parameter_count: usize,
) -> RedDBResult<()> {
    if !super::execution_context::session_read_only_active() {
        return Ok(());
    }
    let mut inner = sql;
    while let Some((_, statement)) =
        super::within_clause::try_strip_within_prefix(inner).map_err(RedDBError::Query)?
    {
        inner = statement;
    }
    crate::bail_if!(
        sql_requests_read_write_escalation(inner),
        RedDBError::read_only("cannot switch to read-write mode in a read-only session")
    );
    if prepared.is_none() && is_strict_simple_pk_select(inner, parameter_count) {
        return Ok(());
    }
    let parsed = if prepared.is_some() {
        None
    } else {
        super::impl_core::parse_for_binding(inner)
            .ok()
            .map(|(expr, _)| expr)
    };
    let expr = prepared.or(parsed.as_ref());
    if expr.is_some_and(is_read_only_query_expr) {
        Ok(())
    } else {
        Err(RedDBError::read_only(
            "session is in read-only mode; write statement rejected",
        ))
    }
}

fn sql_requests_read_write_escalation(sql: &str) -> bool {
    use reddb_rql::{Lexer, Token};
    let Ok(tokens) = Lexer::new(sql).tokenize() else {
        return false;
    };
    let (_, tokens) = match tokens.split_last() {
        Some(split) => split,
        None => return false,
    };
    let word = |tok: &Token, expected: &str| match tok {
        Token::Ident(s) => s.eq_ignore_ascii_case(expected),
        other => other.to_string().eq_ignore_ascii_case(expected),
    };
    let Some(first) = tokens.first() else {
        return false;
    };
    if word(&first.token, "BEGIN") || word(&first.token, "START") {
        return tokens
            .windows(2)
            .any(|pair| word(&pair[0].token, "READ") && word(&pair[1].token, "WRITE"));
    }
    if word(&first.token, "SET") {
        let has_read_write = tokens
            .windows(2)
            .any(|pair| word(&pair[0].token, "READ") && word(&pair[1].token, "WRITE"));
        if has_read_write
            && tokens
                .iter()
                .any(|tok| word(&tok.token, "TRANSACTION") || word(&tok.token, "CHARACTERISTICS"))
        {
            return true;
        }
        if let Some(pos) = tokens
            .iter()
            .position(|tok| word(&tok.token, "default_transaction_read_only"))
        {
            let rest = &tokens[pos + 1..];
            if let [sep, val, ..] = rest {
                if matches!(sep.token, Token::Eq | Token::To) {
                    let is_enable = match &val.token {
                        Token::On | Token::True | Token::Integer(1) => true,
                        Token::Ident(s) | Token::String(s) => {
                            s.eq_ignore_ascii_case("on")
                                || s.eq_ignore_ascii_case("true")
                                || s.eq_ignore_ascii_case("1")
                                || s.eq_ignore_ascii_case("yes")
                        }
                        _ => false,
                    };
                    if !is_enable {
                        return true;
                    }
                }
            }
        }
    }
    word(&first.token, "RESET")
        && tokens
            .get(1)
            .is_some_and(|tok| word(&tok.token, "default_transaction_read_only"))
}

fn is_read_only_query_expr(expr: &QueryExpr) -> bool {
    use reddb_rql::ast::{ConfigCommand, KvCommand, QueueCommand};
    match expr {
        QueryExpr::Table(_)
        | QueryExpr::Graph(_)
        | QueryExpr::Join(_)
        | QueryExpr::Path(_)
        | QueryExpr::Vector(_)
        | QueryExpr::Hybrid(_)
        | QueryExpr::GraphCommand(_)
        | QueryExpr::SearchCommand(_)
        | QueryExpr::Ask(_)
        | QueryExpr::QueueSelect(_)
        | QueryExpr::ShowConfig { .. }
        | QueryExpr::ShowSecrets { .. }
        | QueryExpr::ShowTenant
        | QueryExpr::Explain(_)
        | QueryExpr::ExplainAlter(_)
        | QueryExpr::ExplainMigration(_)
        | QueryExpr::EventsBackfillStatus { .. }
        | QueryExpr::TransactionControl(_)
        | QueryExpr::SetTenant(_)
        | QueryExpr::ShowPolicies { .. }
        | QueryExpr::ShowEffectivePermissions { .. }
        | QueryExpr::RankOf(_)
        | QueryExpr::ApproxRankOf(_)
        | QueryExpr::RankRange(_)
        | QueryExpr::SimulatePolicy { .. }
        | QueryExpr::LintPolicy { .. }
        | QueryExpr::MigratePolicyMode { dry_run: true, .. } => true,
        QueryExpr::KvCommand(cmd) => matches!(
            cmd,
            KvCommand::Get { .. }
                | KvCommand::Reveal { .. }
                | KvCommand::History { .. }
                | KvCommand::List { .. }
                | KvCommand::Watch { .. }
        ),
        QueryExpr::ConfigCommand(cmd) => matches!(
            cmd,
            ConfigCommand::Get { .. }
                | ConfigCommand::Resolve { .. }
                | ConfigCommand::History { .. }
                | ConfigCommand::List { .. }
                | ConfigCommand::Watch { .. }
        ),
        QueryExpr::QueueCommand(cmd) => matches!(
            cmd,
            QueueCommand::Peek { .. } | QueueCommand::Len { .. } | QueueCommand::Pending { .. }
        ),
        QueryExpr::StreamCommand(cmd) => matches!(
            cmd,
            reddb_rql::ast::StreamCommand::Read {
                auto_commit: false,
                ..
            } | reddb_rql::ast::StreamCommand::GetOffset { .. }
                | reddb_rql::ast::StreamCommand::Len { .. }
        ),
        _ => false,
    }
}

#[inline]
fn is_strict_simple_pk_select(sql: &str, parameter_count: usize) -> bool {
    parse_strict_simple_pk_select(sql, parameter_count).is_some()
}

#[inline]
fn parse_strict_simple_pk_select(sql: &str, parameter_count: usize) -> Option<()> {
    let body = sql.trim();
    let bytes = body.as_bytes();
    if bytes.len() < 16 {
        return None;
    }
    let mut prev = 0u8;
    for &b in bytes {
        if prev == b'-' && b == b'-' {
            return None;
        }
        let ok = b.is_ascii_alphanumeric()
            || matches!(
                b,
                b'_' | b' '
                    | b'\t'
                    | b'\r'
                    | b'\n'
                    | b','
                    | b'.'
                    | b'*'
                    | b'='
                    | b'-'
                    | b'$'
                    | b'?'
            );
        if !ok {
            return None;
        }
        prev = b;
    }
    let mut pos = 0usize;
    let skip_ws = |pos: &mut usize| {
        while *pos < bytes.len() && bytes[*pos].is_ascii_whitespace() {
            *pos += 1;
        }
    };
    let read_ident = |pos: &mut usize| -> Option<&str> {
        let start = *pos;
        let &first = bytes.get(start)?;
        if !(first.is_ascii_alphabetic() || first == b'_') {
            return None;
        }
        *pos += 1;
        while *pos < bytes.len() && (bytes[*pos].is_ascii_alphanumeric() || bytes[*pos] == b'_') {
            *pos += 1;
        }
        Some(&body[start..*pos])
    };
    let read_ident_or_qualified = |pos: &mut usize| -> Option<()> {
        let first = read_ident(pos)?;
        if is_reserved_fast_select_keyword(first) {
            return None;
        }
        if bytes.get(*pos) == Some(&b'.') {
            *pos += 1;
            let second = read_ident(pos)?;
            if is_reserved_fast_select_keyword(second) {
                return None;
            }
        }
        Some(())
    };
    let kw_select = read_ident(&mut pos)?;
    if !kw_select.eq_ignore_ascii_case("SELECT") {
        return None;
    }
    let before_ws = pos;
    skip_ws(&mut pos);
    if pos == before_ws {
        return None;
    }
    if bytes.get(pos) == Some(&b'*') {
        pos += 1;
        let before_from_ws = pos;
        skip_ws(&mut pos);
        if pos == before_from_ws {
            return None;
        }
    } else {
        let mut col_count = 0usize;
        loop {
            read_ident_or_qualified(&mut pos)?;
            col_count += 1;
            if col_count > 64 {
                return None;
            }
            skip_ws(&mut pos);
            if bytes.get(pos) == Some(&b',') {
                pos += 1;
                skip_ws(&mut pos);
                continue;
            }
            break;
        }
    }
    let kw_from = read_ident(&mut pos)?;
    if !kw_from.eq_ignore_ascii_case("FROM") {
        return None;
    }
    let before_tbl_ws = pos;
    skip_ws(&mut pos);
    if pos == before_tbl_ws {
        return None;
    }
    let table_ident = read_ident(&mut pos)?;
    if is_reserved_fast_select_keyword(table_ident) {
        return None;
    }
    let before_where_ws = pos;
    skip_ws(&mut pos);
    if pos == before_where_ws {
        return None;
    }
    let kw_where = read_ident(&mut pos)?;
    if !kw_where.eq_ignore_ascii_case("WHERE") {
        return None;
    }
    let before_pred_ws = pos;
    skip_ws(&mut pos);
    if pos == before_pred_ws {
        return None;
    }
    read_ident_or_qualified(&mut pos)?;
    skip_ws(&mut pos);
    if bytes.get(pos) != Some(&b'=') {
        return None;
    }
    pos += 1;
    if bytes.get(pos) == Some(&b'=') {
        return None;
    }
    skip_ws(&mut pos);
    if bytes.get(pos) == Some(&b'?') && parameter_count == 1 {
        pos += 1;
    } else if bytes.get(pos) == Some(&b'$') {
        pos += 1;
        let start = pos;
        while pos < bytes.len() && bytes[pos].is_ascii_digit() {
            pos += 1;
        }
        if pos == start || bytes[start] == b'0' {
            return None;
        }
        body[start..pos].parse::<usize>().ok()?;
    } else {
        let start = pos;
        if bytes.get(pos) == Some(&b'-') {
            pos += 1;
        }
        let digit_start = pos;
        while pos < bytes.len() && bytes[pos].is_ascii_digit() {
            pos += 1;
        }
        if pos == digit_start {
            return None;
        }
        body[digit_start..pos].parse::<i64>().ok()?;
        body[start..pos].parse::<i64>().ok()?;
    }
    (pos == bytes.len()).then_some(())
}

#[inline]
fn is_reserved_fast_select_keyword(ident: &str) -> bool {
    let mut upper = [0u8; 16];
    let bytes = ident.as_bytes();
    if bytes.len() > upper.len() {
        return false;
    }
    for (dst, &src) in upper.iter_mut().zip(bytes) {
        *dst = src.to_ascii_uppercase();
    }
    matches!(
        &upper[..bytes.len()],
        b"SELECT"
            | b"FROM"
            | b"WHERE"
            | b"INTO"
            | b"AS"
            | b"DISTINCT"
            | b"ALL"
            | b"AND"
            | b"OR"
            | b"NOT"
            | b"IN"
            | b"IS"
            | b"NULL"
            | b"TRUE"
            | b"FALSE"
            | b"CASE"
            | b"WHEN"
            | b"THEN"
            | b"ELSE"
            | b"END"
            | b"JOIN"
            | b"INNER"
            | b"LEFT"
            | b"RIGHT"
            | b"FULL"
            | b"CROSS"
            | b"ON"
            | b"USING"
            | b"GROUP"
            | b"ORDER"
            | b"HAVING"
            | b"LIMIT"
            | b"OFFSET"
            | b"UNION"
            | b"INTERSECT"
            | b"EXCEPT"
            | b"FOR"
            | b"WITH"
            | b"WITHIN"
            | b"INSERT"
            | b"UPDATE"
            | b"DELETE"
            | b"CREATE"
            | b"DROP"
            | b"ALTER"
            | b"BEGIN"
            | b"COMMIT"
            | b"ROLLBACK"
            | b"SET"
            | b"SHOW"
            | b"EXPLAIN"
            | b"ANALYZE"
            | b"VALUES"
            | b"RETURNING"
            | b"LATERAL"
            | b"TABLE"
            | b"DOCUMENT"
            | b"VECTOR"
            | b"GRAPH"
            | b"QUEUE"
            | b"TIMESERIES"
            | b"KV"
            | b"VAULT"
            | b"MATCH"
            | b"SEARCH"
            | b"FETCH"
            | b"TOP"
            | b"BY"
    )
}

#[cfg(test)]
mod fast_classify_tests {
    use super::*;
    fn slow_commit_statement_kind(sql: &str) -> RedDBResult<(bool, bool)> {
        let mut inner = sql;
        while let Some((_, statement)) = super::super::within_clause::try_strip_within_prefix(inner)
            .map_err(RedDBError::Query)?
        {
            inner = statement;
        }
        let parsed = if super::super::impl_core::has_with_prefix(inner) {
            reddb_rql::parser::parse(inner)
                .ok()
                .and_then(|query| crate::storage::query::executors::inline_ctes(query).ok())
        } else {
            parse_multi(inner).ok()
        };
        let expr = parsed.as_ref();
        let write = matches!(
            expr,
            Some(QueryExpr::Insert(_) | QueryExpr::Update(_) | QueryExpr::Delete(_))
        ) || matches!(
            expr,
            Some(QueryExpr::CreateTable(create))
                if create.collection_model == crate::catalog::CollectionModel::KV
        ) || super::super::statement_frame::statement_is_write(inner)
            || expr.is_none();
        let commit = matches!(
            expr,
            Some(QueryExpr::TransactionControl(
                reddb_rql::ast::TxnControl::Commit
            ))
        );
        Ok((write, commit))
    }
    #[test]
    fn fast_pk_select_classifier_matches_full_parser_across_valid_and_adversarial_inputs() {
        let should_fast_accept = [
            "SELECT id, tenant_id, amount FROM m14_orders WHERE id = 123",
            "  select  *  from  m14_orders  where  id = -42  ",
            "SELECT o.id, o.payload FROM m14_orders WHERE o.id = 999999",
            "SELECT id, payload FROM m14_ram WHERE id = $1",
            "SELECT id FROM t WHERE id=0",
        ];
        for sql in should_fast_accept {
            assert!(is_strict_simple_pk_select(sql, 0));
            assert_eq!(
                commit_statement_kind(sql, None, 0).expect(""),
                slow_commit_statement_kind(sql).expect("")
            );
            assert!(matches!(parse_multi(sql), Ok(QueryExpr::Table(_))));
        }
        let within_sql = "WITHIN TENANT 'acme' SELECT id, amount FROM m14_orders WHERE id = 7";
        assert!(!is_strict_simple_pk_select(within_sql, 0));
        assert_eq!(
            commit_statement_kind(within_sql, None, 0).expect(""),
            slow_commit_statement_kind(within_sql).expect("")
        );
        let must_reject_to_full_parser = [
            "SELECT id, tenant_id, amount FROM m14_orders WHERE id = 123;",
            "SELECT id FROM t WHERE id = 1; DROP TABLE t",
            "SELECT id FROM t WHERE id = 1; SELECT id FROM t WHERE id = 2",
            "SELECT id FROM t WHERE id = 1 -- comment",
            "SELECT id FROM t WHERE id = 1 /* comment */",
            "SELECT id FROM t WHERE id = 1 FOR UPDATE",
            "SELECT id FROM t WHERE id = 1 UNION SELECT id FROM t WHERE id = 2",
            "SELECT id FROM t WHERE id = 1 LIMIT 1",
            "SELECT my_side_effect(id) FROM t WHERE id = 1",
            "SELECT INTO dst FROM src WHERE id = 1",
            "SELECT FROM t WHERE id = 1",
            "SELECT id, FROM t WHERE id = 1",
            "SELECT id FROM t WHERE id == 1",
            "SELECT id FROM t WHERE id = 99999999999999999999999999",
            "SELECT id FROM t WHERE id = $0",
            "SELECT id FROM t WHERE id = 'abc'",
            "WITH cte AS (SELECT 1 AS id) SELECT id FROM cte WHERE id = 1",
            "INSERT INTO t (id) VALUES (1)",
            "UPDATE t SET a = 1 WHERE id = 1",
            "DELETE FROM t WHERE id = 1",
            "COMMIT",
            "SELECT id FROM t WHERE id = 1 AND active = 1",
            "SELECT id FROM t WHERE id = 1 OR id = 2",
            "SELECT id FROM t",
            "",
            "SELECT",
        ];
        for sql in must_reject_to_full_parser {
            assert!(!is_strict_simple_pk_select(sql, 0));
            assert_eq!(
                commit_statement_kind(sql, None, 0).expect(""),
                slow_commit_statement_kind(sql).expect("")
            );
        }
    }
    #[test]
    fn a_vector_search_is_known_by_its_first_words() {
        let same_as_the_full_parser = [
            ("VECTOR SEARCH v SIMILAR TO [1, 2] LIMIT 3", true),
            (
                "-- COMMIT
 vector /* a */ search v similar to [1, 2] where a = 'COMMIT'",
                true,
            ),
            (
                "WITHIN TENANT 'acme' VECTOR SEARCH v SIMILAR TO [1, 2]",
                true,
            ),
            (
                "VECTOR SEARCH v SIMILAR TO [1, 2] WHERE a = 'x;y' LIMIT 3",
                false,
            ),
            ("VECTOR SEARCH v SIMILAR TO [1, 2];", false),
            (
                "VECTOR SEARCH v SIMILAR TO [1, 2]; DELETE FROM t WHERE id = 1",
                false,
            ),
            ("VECTOR SEARCH v SIMILAR TO [1, 2]; COMMIT", false),
            ("VECTORS", false),
            ("VECTOR", false),
            ("CREATE VECTOR v DIM 2", false),
            ("EXPLAIN VECTOR SEARCH v SIMILAR TO [1, 2]", false),
        ];
        for (sql, short) in same_as_the_full_parser {
            let inner = sql.trim_start_matches("WITHIN TENANT 'acme'");
            assert_eq!(
                super::super::statement_frame::statement_is_vector_search(inner),
                short
            );
            assert_eq!(
                commit_statement_kind(sql, None, 0).expect(""),
                slow_commit_statement_kind(sql).expect("")
            );
        }
        let runtime = crate::RedDBRuntime::mem();
        runtime.exec("CREATE VECTOR v DIM 2 METRIC cosine");
        for sql in [
            "VECTOR SEARCH v SIMILAR TO [1, 2] LIMIT",
            "VECTOR SEARCH v SIMILAR TO [1, 2] DELETE FROM v",
            "VECTOR SEARCH",
        ] {
            let kind = commit_statement_kind(sql, None, 0).expect("");
            assert_eq!(kind, (false, false));
            let error = runtime.execute_query(sql).expect_err(sql).to_string();
            assert!(error.contains("Parse error"));
        }
    }
    #[test]
    fn fast_pk_select_on_published_8kib_overflow_rows_borrows_overflow_pages_with_zero_extra_clones(
    ) {
        if crate::runtime::ran_page_counter_test_in_child() {
            return;
        }
        let dir = tempfile::tempdir().expect("");
        let path = dir.path().join("m14-overflow-e2e.rdb");
        let opts = crate::RedDBOptions::persistent(&path)
            .with_memory_budget(64 * 1024 * 1024)
            .with_bounded_disk_residency(true)
            .with_auto_checkpoint(0);
        let mut runtime = RedDBRuntime::with_options(opts).expect("");
        runtime.stop_background_tasks_for_test();
        runtime.exec("SET CONFIG runtime.result_cache.enabled = false");
        runtime.exec("CREATE TABLE m14_ovf (id INTEGER PRIMARY KEY, tag TEXT, payload BLOB)");
        let inline_payload: Vec<u8> = (0..128u32).map(|i| (i & 0xFF) as u8).collect();
        let mut prng: u64 = 0x9E37_79B9_7F4A_7C15;
        let overflow_payload: Vec<u8> = (0..9_000usize)
            .map(|_| {
                prng ^= prng << 13;
                prng ^= prng >> 7;
                prng ^= prng << 17;
                (prng >> 56) as u8
            })
            .collect();
        for id in 1i64..=16 {
            let blob = if id <= 8 {
                inline_payload.clone()
            } else {
                overflow_payload.clone()
            };
            runtime.exec_params(
                "INSERT INTO m14_ovf (id, tag, payload) VALUES ($1, $2, $3)",
                &[
                    Value::Integer(id),
                    Value::text(format!("row-{id}")),
                    Value::Blob(blob),
                ],
            );
        }
        runtime.checkpoint().expect("");
        let prepared = PreparedRegistry::new();
        let executor = QueryRequestExecutor::new(&runtime, &prepared);
        let inline_sql = "SELECT id, tag, payload FROM m14_ovf WHERE id = 3";
        let overflow_sql = "SELECT id, tag, payload FROM m14_ovf WHERE id = 12";
        assert!(is_strict_simple_pk_select(inline_sql, 0));
        assert!(is_strict_simple_pk_select(overflow_sql, 0));
        let warm_inline = executor
            .execute(QueryRequest::sql(inline_sql, Vec::new()))
            .expect("");
        assert_eq!(
            warm_inline.result.records[0].get("payload"),
            Some(&Value::Blob(inline_payload.clone()))
        );
        let warm_overflow = executor
            .execute(QueryRequest::sql(overflow_sql, Vec::new()))
            .expect("");
        assert_eq!(
            warm_overflow.result.records[0].get("payload"),
            Some(&Value::Blob(overflow_payload.clone()))
        );
        let inline_clones_before = reddb_engine::storage::page_cache::owned_page_clone_hits_total();
        let inline_borrowed_before =
            reddb_engine::storage::page_cache::borrowed_page_stats_snapshot().borrowed_hits_total;
        for _ in 0..32 {
            let res = executor
                .execute(QueryRequest::sql(inline_sql, Vec::new()))
                .expect("");
            assert_eq!(res.result.records.len(), 1);
            assert_eq!(res.result.records[0].get("id"), Some(&Value::Integer(3)));
            assert_eq!(
                res.result.records[0].get("payload"),
                Some(&Value::Blob(inline_payload.clone()))
            );
        }
        let inline_clones = reddb_engine::storage::page_cache::owned_page_clone_hits_total()
            .saturating_sub(inline_clones_before);
        let inline_borrowed = reddb_engine::storage::page_cache::borrowed_page_stats_snapshot()
            .borrowed_hits_total
            .saturating_sub(inline_borrowed_before);
        let overflow_clones_before =
            reddb_engine::storage::page_cache::owned_page_clone_hits_total();
        let overflow_borrowed_before =
            reddb_engine::storage::page_cache::borrowed_page_stats_snapshot().borrowed_hits_total;
        for _ in 0..32 {
            let res = executor
                .execute(QueryRequest::sql(overflow_sql, Vec::new()))
                .expect("");
            assert_eq!(res.result.records.len(), 1);
            assert_eq!(res.result.records[0].get("id"), Some(&Value::Integer(12)));
            assert_eq!(
                res.result.records[0].get("payload"),
                Some(&Value::Blob(overflow_payload.clone()))
            );
        }
        let overflow_clones = reddb_engine::storage::page_cache::owned_page_clone_hits_total()
            .saturating_sub(overflow_clones_before);
        let overflow_borrowed = reddb_engine::storage::page_cache::borrowed_page_stats_snapshot()
            .borrowed_hits_total
            .saturating_sub(overflow_borrowed_before);
        assert_eq!(overflow_clones, inline_clones);
        assert!(overflow_borrowed >= inline_borrowed.saturating_add(32));
    }
    #[test]
    fn b114a_single_pass_batch_insert_skips_double_parse_and_preserves_policy_auth_rls_readonly_fallback(
    ) {
        use super::super::impl_fast_path::{
            b114a_batch_insert_counters, reset_b114a_batch_insert_counters,
        };
        let valid_batches = [
            "INSERT INTO bulk_t (id, payload) VALUES (1, 'alpha'), (2, 'beta''gamma')",
            "  insert into bulk_t (id, payload) values (1, 'café 東京 🚀');  ",
            "WITHIN TENANT 'acme' INSERT INTO bulk_t (id, payload) VALUES (1, 'a'), (2, 'b')",
        ];
        for sql in valid_batches {
            assert_eq!(
                commit_statement_kind(sql, None, 0).expect(""),
                slow_commit_statement_kind(sql).expect("")
            );
        }
        let non_strict = [
            "INSERT INTO bulk_t (id, payload) VALUES (1, 'a') RETURNING *",
            "INSERT INTO bulk_t (id, payload) VALUES (1, 'a') ON CONFLICT DO NOTHING",
            "INSERT INTO bulk_t (id, payload) VALUES (1, 'esc\\nval')",
            "INSERT INTO bulk_t (id, payload) VALUES (1 + 2, 'expr')",
            "INSERT INTO bulk_t (id, payload) VALUES ($1, $2)",
            "INSERT INTO bulk_t (id, payload) VALUES (1, 'a'); DROP TABLE bulk_t",
            "INSERT INTO bulk_t (id, payload) VALUES (1, 'a') -- comment",
            "INSERT INTO kv_s KV (key, value) VALUES ('k', 'v')",
            "INSERT INTO d DOCUMENT (body) VALUES ({\"a\": \"COMMIT\"})",
            "-- COMMIT\nINSERT INTO bulk_t (id) VALUES (1)",
            "/* note */ UPDATE bulk_t SET payload = 'a' WHERE id = 1",
            "WITHIN TENANT 'acme' DELETE FROM bulk_t WHERE id = 1",
            "INSERT INTO bulk_t (id, payload) VALUES (",
            "insert into bulk_t (id) values (1); commit",
            "COMMIT; INSERT INTO bulk_t (id) VALUES (1)",
            "WITH one AS (SELECT 1 AS id) INSERT INTO bulk_t (id) SELECT id FROM one",
            "EXPLAIN INSERT INTO bulk_t (id) VALUES (1)",
            "INSERT INTO bulk_t (payload) VALUES (?x) :y",
            "UPDATE",
            "DELETE nothing at all",
            "TRUNCATE TABLE bulk_t",
            "MERGE 'work'",
            "KV PUT s.k = 'COMMIT'",
            "KV GET s.k",
            "BEGIN",
            "COMMIT",
            "  commit;",
            "END",
        ];
        for sql in non_strict {
            assert_eq!(
                commit_statement_kind(sql, None, 0).expect(""),
                slow_commit_statement_kind(sql).expect("")
            );
        }
        let runtime = RedDBRuntime::with_options(crate::RedDBOptions::in_memory()).expect("");
        runtime.exec("CREATE TABLE b114a_docs (id INTEGER PRIMARY KEY, note TEXT)");
        let prepared = PreparedRegistry::new();
        let executor = QueryRequestExecutor::new(&runtime, &prepared);
        let payload_a = format!("rowA''café-東京-🚀-{}", "x".repeat(8192));
        let payload_b = format!("rowB-{}", "y".repeat(8192));
        let expected_a = payload_a.replace("''", "'");
        let batch_sql = format!(
            "INSERT INTO b114a_docs (id, note) VALUES (1, '{payload_a}'), (2, '{payload_b}')"
        );
        reset_b114a_bind_fast_batch_insert_hits();
        reset_b114a_batch_insert_counters();
        let res = executor
            .execute(QueryRequest::sql(batch_sql, Vec::new()))
            .expect("");
        assert_eq!(res.statement_type, "insert");
        assert_eq!(b114a_bind_fast_batch_insert_hits(), 1);
        assert_eq!(b114a_batch_insert_counters(), (1, 0));
        let rows = runtime.exec("SELECT id, note FROM b114a_docs ORDER BY id ASC");
        assert_eq!(rows.result.records.len(), 2);
        assert_eq!(
            rows.result.records[0].get("note"),
            Some(&Value::text(expected_a))
        );
        assert_eq!(
            rows.result.records[1].get("note"),
            Some(&Value::text(payload_b))
        );
        let ret = executor
            .execute(QueryRequest::sql(
                "INSERT INTO b114a_docs (id, note) VALUES (3, 'ret-row') RETURNING id, note",
                Vec::new(),
            ))
            .expect("");
        assert_eq!(ret.result.records.len(), 1);
        assert_eq!(ret.result.records[0].get("id"), Some(&Value::Integer(3)));
        runtime.exec(
            "CREATE TABLE b114a_checked (id INTEGER PRIMARY KEY, score INTEGER CHECK (score > 0))",
        );
        let check_err = executor.execute(QueryRequest::sql(
            "INSERT INTO b114a_checked (id, score) VALUES (1, -5)",
            Vec::new(),
        ));
        assert!(check_err.is_err());
        runtime.exec("CREATE TABLE b114a_rls (id INTEGER PRIMARY KEY, owner TEXT)");
        runtime.exec("ALTER TABLE b114a_rls ENABLE ROW LEVEL SECURITY");
        runtime.exec("CREATE POLICY p_owner ON b114a_rls FOR ALL USING (owner = 'alice')");
        struct ClearAuthGuard;
        impl Drop for ClearAuthGuard {
            fn drop(&mut self) {
                super::super::execution_context::clear_current_auth_identity();
            }
        }
        {
            super::super::execution_context::set_current_auth_identity(
                "alice".to_string(),
                crate::auth::Role::Write,
            );
            let _auth_guard = ClearAuthGuard;
            assert!(!runtime.can_preparse_fast_literal_batch_insert());
            reset_b114a_bind_fast_batch_insert_hits();
            reset_b114a_batch_insert_counters();
            let rls_ok = executor
                .execute(QueryRequest::sql(
                    "INSERT INTO b114a_rls (id, owner) VALUES (1, 'alice')",
                    Vec::new(),
                ))
                .expect("");
            assert_eq!(rls_ok.statement_type, "insert");
            assert_eq!(b114a_batch_insert_counters(), (0, 0));
            let rls_denied = executor.execute(QueryRequest::sql(
                "INSERT INTO b114a_rls (id, owner) VALUES (2, 'mallory')",
                Vec::new(),
            ));
            assert!(rls_denied.is_err());
        }
        let bad_policy_err = executor.bind(
            QueryRequest::sql(
                "INSERT INTO b114a_docs (id, note) VALUES (99, 'policy-check')",
                Vec::new(),
            )
            .with_commit_policy(crate::replication::CommitPolicy::Quorum),
        );
        assert!(bad_policy_err.is_err());
        let ro_dir = tempfile::tempdir().expect("");
        let ro_path = ro_dir.path().join("b114a_ro.rdb");
        {
            let rw_rt =
                RedDBRuntime::with_options(crate::RedDBOptions::persistent(&ro_path)).expect("");
            rw_rt.exec("CREATE TABLE b114a_docs (id INTEGER PRIMARY KEY, note TEXT)");
            rw_rt.checkpoint().expect("");
        }
        let ro_rt = RedDBRuntime::with_options(
            crate::RedDBOptions::persistent(&ro_path).with_read_only(true),
        )
        .expect("");
        let ro_prep = PreparedRegistry::new();
        let ro_exec = QueryRequestExecutor::new(&ro_rt, &ro_prep);
        let ro_err = ro_exec.execute(QueryRequest::sql(
            "INSERT INTO b114a_docs (id, note) VALUES (100, 'blocked')",
            Vec::new(),
        ));
        assert!(ro_err.is_err());
        let ro_count = ro_rt.exec("SELECT COUNT(*) AS n FROM b114a_docs");
        assert_eq!(
            ro_count.result.records[0].get("n"),
            Some(&Value::Integer(0))
        );
    }
    #[test]
    fn b123_question_mark_is_only_a_complete_single_bound_rhs() {
        for sql in [
            "SELECT id FROM items WHERE id=?",
            " SELECT * FROM items WHERE items.id = ? ",
        ] {
            assert!(is_strict_simple_pk_select(sql, 1));
            assert!(!is_strict_simple_pk_select(sql, 0));
            assert!(!is_strict_simple_pk_select(sql, 2));
            assert!(matches!(parse_multi(sql), Ok(QueryExpr::Table(_))));
            assert_eq!(
                commit_statement_kind(sql, None, 1).unwrap(),
                slow_commit_statement_kind(sql).unwrap()
            );
        }
        for suffix in [
            "?",
            "1",
            " + 1",
            " AND id = ?",
            ";",
            "; DELETE FROM items",
            " -- note",
            " FOR UPDATE",
        ] {
            let sql = format!("SELECT id FROM items WHERE id = ?{suffix}");
            assert!(!is_strict_simple_pk_select(&sql, 1));
            assert_eq!(
                commit_statement_kind(&sql, None, 1).unwrap(),
                slow_commit_statement_kind(&sql).unwrap()
            );
        }
    }
    #[test]
    fn b123_bound_point_reads_preserve_masking_read_only_and_binding_errors() {
        use super::super::execution_context::{self, SessionReadOnlyGuard};
        let runtime = RedDBRuntime::with_options(crate::RedDBOptions::in_memory()).unwrap();
        for sql in [
            "SET CONFIG runtime.result_cache.enabled = false",
            "CREATE TABLE point_items (id INT PRIMARY KEY, note TEXT MASKED WITH REDACT)",
            "INSERT INTO point_items (id, note) VALUES (1, 'private')",
        ] {
            runtime.exec(sql);
        }
        let registry = PreparedRegistry::new();
        let executor = QueryRequestExecutor::new(&runtime, &registry);
        struct ClearIdentity;
        impl Drop for ClearIdentity {
            fn drop(&mut self) {
                execution_context::clear_current_auth_identity();
            }
        }
        let _identity = ClearIdentity;
        execution_context::set_current_auth_identity("reader".into(), crate::auth::Role::Read);
        let _read_only = SessionReadOnlyGuard::install(true);
        for (rhs, params) in [
            ("1", vec![]),
            ("$1", vec![ParamValue::Int64(1)]),
            ("?", vec![ParamValue::Int64(1)]),
        ] {
            let sql = format!("SELECT id, note FROM point_items WHERE id = {rhs}");
            let result = executor.execute(QueryRequest::sql(sql, params)).unwrap();
            assert_eq!(result.result.records.len(), 1);
            assert_eq!(result.result.records[0].get("id"), Some(&Value::Integer(1)));
            assert_eq!(
                result.result.records[0].get("note"),
                Some(&Value::text("REDACTED"))
            );
        }
        for values in [vec![], vec![ParamValue::Int64(1), ParamValue::Int64(2)]] {
            let sql = "SELECT id FROM point_items WHERE id = ?";
            assert!(executor.execute(QueryRequest::sql(sql, values)).is_err());
        }
        assert!(matches!(
            executor.execute(QueryRequest::sql(
                "DELETE FROM point_items WHERE id = ?",
                vec![ParamValue::Int64(1)]
            )),
            Err(RedDBError::ReadOnly(_))
        ));
    }
    #[test]
    fn a_changed_definition_plans_a_statement_again_from_its_text() {
        let runtime = RedDBRuntime::with_options(crate::RedDBOptions::in_memory()).unwrap();
        for sql in [
            "CREATE TABLE planned (id INT, note TEXT)",
            "INSERT INTO planned (id, note) VALUES (1, 'one')",
        ] {
            runtime.exec(sql);
        }
        let registry = PreparedRegistry::new();
        let executor = QueryRequestExecutor::new(&runtime, &registry);
        let sql = "SELECT * FROM planned WHERE id = $1";
        let id = registry.prepare(&runtime, sql).unwrap().id;
        let request = || QueryRequest::prepared(id, vec![ParamValue::Int64(1)]);
        executor.execute(request()).unwrap();
        assert_eq!(registry.parse_count(), 1);
        runtime.exec("ALTER TABLE planned ADD COLUMN extra TEXT DEFAULT 'new'");
        let refused = executor.execute(request().pinned()).unwrap_err();
        assert!(matches!(&refused, RedDBError::Query(message) if message == NEEDS_REPLAN));
        for _ in 0..2 {
            let result = executor.execute(request()).unwrap();
            assert_eq!(result.result.records.len(), 1);
            assert_eq!(
                result.result.records[0].get("note"),
                Some(&Value::text("one"))
            );
        }
        assert_eq!(registry.parse_count(), 2);
        executor.execute(request().pinned()).unwrap();
    }
    const TENANT_ROWS: [&str; 5] = [
        "CREATE TABLE ten (id INT, org TEXT, val TEXT)",
        "INSERT INTO ten (id, org, val) VALUES (1, 'acme', 'A'), (2, 'globex', 'G'), (3, 'acme', 'B')",
        "ALTER TABLE ten ENABLE TENANCY ON (org)",
        "CREATE TABLE side (num INT)",
        "INSERT INTO side (num) VALUES (1), (2)",
    ];
    fn values(result: &crate::runtime::RuntimeQueryResult, column: &str) -> Vec<String> {
        let mut values: Vec<_> = result
            .result
            .records
            .iter()
            .map(|row| match row.get(column).expect("") {
                Value::Text(text) => text.to_string(),
                value => value.display_string(),
            })
            .collect();
        values.sort();
        values
    }
    #[test]
    fn a_prepared_statement_runs_in_the_tenant_that_it_names() {
        let runtime = RedDBRuntime::with_options(crate::RedDBOptions::in_memory()).unwrap();
        for sql in TENANT_ROWS {
            runtime.exec(sql);
        }
        let registry = PreparedRegistry::new();
        let executor = QueryRequestExecutor::new(&runtime, &registry);
        let everyone = "SELECT val FROM ten";
        let before = values(&runtime.exec(everyone), "val");
        for (statement, column, acme, globex) in [
            ("SELECT val FROM ten", "val", &["A", "B"][..], &["G"][..]),
            (
                "SELECT val FROM ten WHERE id IN (1, 2)",
                "val",
                &["A"],
                &["G"],
            ),
            (
                "SELECT val FROM ten WHERE id IN (SELECT num FROM side)",
                "val",
                &["A"],
                &["G"],
            ),
            (
                "SELECT COUNT(*) AS n FROM ten WHERE id IN (1, 2, 3)",
                "n",
                &["2"],
                &["1"],
            ),
            (
                "WITH t AS (SELECT val FROM ten) SELECT val FROM t",
                "val",
                &["A", "B"],
                &["G"],
            ),
        ] {
            for (tenant, expected) in [("acme", acme), ("globex", globex)] {
                let sql = format!("WITHIN TENANT '{tenant}' {statement}");
                assert_eq!(values(&runtime.exec(&sql), column), expected);
                let id = registry.prepare(&runtime, &sql).unwrap().id;
                for _ in 0..2 {
                    let result = executor
                        .execute(QueryRequest::prepared(id, Vec::new()))
                        .unwrap();
                    assert_eq!(values(&result, column), expected);
                    let after = runtime.exec(everyone);
                    assert_eq!(values(&after, "val"), before);
                }
            }
        }
        let by_id = "WITHIN TENANT 'acme' SELECT val FROM ten WHERE id = $1";
        let id = registry.prepare(&runtime, by_id).unwrap().id;
        for (row, expected) in [(1, &["A"][..]), (2, &[]), (3, &["B"])] {
            let params = vec![ParamValue::Int64(row)];
            let result = executor
                .execute(QueryRequest::prepared(id, params.clone()))
                .unwrap();
            assert_eq!(values(&result, "val"), expected);
            let result = executor.execute(QueryRequest::sql(by_id, params)).unwrap();
            assert_eq!(values(&result, "val"), expected);
        }
        let sql = "WITHIN TENANT 'acme' INSERT INTO ten (id, val) VALUES ($1, $2)";
        let id = registry.prepare(&runtime, sql).unwrap().id;
        assert!(executor
            .execute(QueryRequest::prepared(id, vec![ParamValue::Int64(4)]))
            .is_err());
        assert_eq!(values(&runtime.exec(everyone), "val"), before);
        let params = vec![ParamValue::Int64(4), ParamValue::Text("C".to_string())];
        executor
            .execute(QueryRequest::prepared(id, params))
            .unwrap();
        for (tenant, expected) in [("acme", &["A", "B", "C"][..]), ("globex", &["G"])] {
            let sql = format!("WITHIN TENANT '{tenant}' {everyone}");
            assert_eq!(values(&runtime.exec(&sql), "val"), expected);
        }
    }
    #[test]
    fn a_prepared_statement_cannot_name_the_tenant_of_others() {
        use crate::runtime::mvcc::{with_snapshot_bundle, SnapshotBundle};
        let runtime = RedDBRuntime::with_options(crate::RedDBOptions::in_memory()).unwrap();
        for sql in TENANT_ROWS {
            runtime.exec(sql);
        }
        let users = crate::auth::store::AuthStore::new(crate::auth::AuthConfig::default());
        runtime.set_auth_store(std::sync::Arc::new(users));
        let clerk = SnapshotBundle {
            auth: Some(("clerk".to_string(), crate::auth::Role::Read)),
            auth_principal: Some(crate::auth::UserId::scoped("acme", "clerk")),
            tenant: Some("acme".into()),
            ..Default::default()
        };
        let registry = PreparedRegistry::new();
        let executor = QueryRequestExecutor::new(&runtime, &registry);
        with_snapshot_bundle(&clerk, || {
            for (tenant, own) in [("acme", true), ("globex", false)] {
                let sql =
                    format!("WITHIN TENANT '{tenant}' SELECT val FROM ten WHERE id IN (1, 2)");
                let id = registry.prepare(&runtime, &sql).unwrap().id;
                let prepared = executor.execute(QueryRequest::prepared(id, Vec::new()));
                assert_eq!(prepared.is_ok(), own);
                assert_eq!(runtime.execute_query(&sql).is_ok(), own);
            }
        });
    }
    #[test]
    fn a_prepared_statement_follows_its_table_as_it_is_now() {
        use crate::runtime::mvcc::{with_snapshot_bundle, SnapshotBundle};
        let reader = SnapshotBundle {
            auth: Some(("reader".to_string(), crate::auth::Role::Read)),
            auth_principal: Some(crate::auth::UserId::platform("reader")),
            ..Default::default()
        };
        for (changes, rows) in [
            (
                &["ALTER TABLE notes ALTER COLUMN note SET MASKED WITH REDACT"][..],
                2,
            ),
            (
                &[
                    "CREATE POLICY first_row ON notes FOR SELECT USING (id = 1)",
                    "ALTER TABLE notes ENABLE ROW LEVEL SECURITY",
                ][..],
                1,
            ),
        ] {
            let runtime = RedDBRuntime::with_options(crate::RedDBOptions::in_memory()).unwrap();
            for sql in [
                "CREATE TABLE notes (id INT, note TEXT)",
                "INSERT INTO notes (id, note) VALUES (1, 'shown'), (2, 'hidden')",
            ] {
                runtime.exec(sql);
            }
            let registry = PreparedRegistry::new();
            let executor = QueryRequestExecutor::new(&runtime, &registry);
            let sql = "SELECT id, note FROM notes";
            let ids = [
                registry.prepare(&runtime, sql).unwrap().id,
                registry
                    .prepare_auto_parameterized(&runtime, sql)
                    .unwrap()
                    .id,
            ];
            let read = |id| {
                with_snapshot_bundle(&reader, || {
                    executor
                        .execute(QueryRequest::prepared(id, Vec::new()))
                        .unwrap()
                })
            };
            for id in ids {
                assert_eq!(read(id).result.records.len(), 2);
            }
            for change in changes {
                runtime.exec(change);
            }
            for id in ids {
                let seen = read(id);
                assert_eq!(seen.result.records.len(), rows);
                for row in &seen.result.records {
                    assert_ne!(row.get("note"), Some(&Value::text("hidden")));
                }
            }
        }
    }
    #[test]
    fn b118a_session_read_only_sql_guard_and_hash_slot_parity() {
        use super::super::execution_context::{session_read_only_active, SessionReadOnlyGuard};
        let runtime = RedDBRuntime::with_options(crate::RedDBOptions::in_memory()).expect("");
        runtime.exec("CREATE TABLE b118a_items (id INTEGER PRIMARY KEY, val TEXT)");
        runtime.exec("INSERT INTO b118a_items (id, val) VALUES (1, 'one'), (2, 'two')");
        runtime.exec("CREATE KV b118a_kv");
        runtime.exec("KV PUT b118a_kv.k1 = 'v1'");
        runtime.exec("CREATE QUEUE b118a_q");
        runtime.exec("QUEUE PUSH b118a_q 'msg1'");
        let registry = PreparedRegistry::new();
        let executor = QueryRequestExecutor::new(&runtime, &registry);
        let prepared_select = registry
            .prepare(&runtime, "SELECT val FROM b118a_items WHERE id = $1")
            .expect("");
        let prepared_insert = registry
            .prepare(
                &runtime,
                "INSERT INTO b118a_items (id, val) VALUES ($1, $2)",
            )
            .expect("");
        let prebound_write = executor
            .bind(QueryRequest::sql(
                "INSERT INTO b118a_items (id, val) VALUES (50, 'prebound')",
                Vec::new(),
            ))
            .expect("");
        assert!(!session_read_only_active());
        {
            let _ro = SessionReadOnlyGuard::install(true);
            assert!(session_read_only_active());
            for sql in [
                "SELECT id, val FROM b118a_items WHERE id = 1",
                "SELECT COUNT(*) AS n FROM b118a_items",
                "WITH cte AS (SELECT id, val FROM b118a_items) SELECT val FROM cte WHERE id = 2",
                "EXPLAIN SELECT id FROM b118a_items WHERE id = 1",
                "SHOW CONFIG",
                "KV GET b118a_kv.k1",
                "KV LIST b118a_kv",
                "QUEUE PEEK b118a_q",
                "QUEUE LEN b118a_q",
                "BEGIN READ ONLY",
                "ROLLBACK",
                "BEGIN",
                "COMMIT",
            ] {
                executor
                    .execute(QueryRequest::sql(sql, Vec::new()))
                    .unwrap_or_else(|err| panic!("{sql} {err}"));
            }
            let prep_res = executor
                .execute(QueryRequest::prepared(
                    prepared_select.id,
                    vec![ParamValue::Int64(1)],
                ))
                .expect("");
            assert_eq!(prep_res.result.records.len(), 1);
            for sql in [
                "INSERT INTO b118a_items (id, val) VALUES (3, 'three'), (4, 'four')",
                "UPDATE b118a_items SET val = 'mut' WHERE id = 1",
                "DELETE FROM b118a_items WHERE id = 1",
                "CREATE TABLE b118a_blocked (id INTEGER PRIMARY KEY)",
                "DROP TABLE b118a_items",
                "ALTER TABLE b118a_items ADD COLUMN extra TEXT",
                "TRUNCATE TABLE b118a_items",
                "KV PUT b118a_kv.k2 = 'v2'",
                "KV DELETE b118a_kv.k1",
                "KV INCR b118a_kv.counter BY 1",
                "QUEUE PUSH b118a_q 'msg2'",
                "QUEUE POP b118a_q",
                "SET CONFIG b118a.flag = 'x'",
                "BEGIN READ WRITE",
                "START TRANSACTION READ WRITE",
                "SET TRANSACTION READ WRITE",
                "SET SESSION CHARACTERISTICS AS TRANSACTION READ WRITE",
                "SET default_transaction_read_only = off",
                "RESET default_transaction_read_only",
            ] {
                let err = executor
                    .execute(QueryRequest::sql(sql, Vec::new()))
                    .expect_err(&format!("read-only session must reject `{sql}`"));
                assert!(matches!(err, RedDBError::ReadOnly(_)));
            }
            let prep_write_err = executor
                .execute(QueryRequest::prepared(
                    prepared_insert.id,
                    vec![ParamValue::Int64(99), ParamValue::Text("nope".into())],
                ))
                .expect_err("prepared insert must be rejected");
            assert!(matches!(prep_write_err, RedDBError::ReadOnly(_)));
            let prebound_err = executor
                .execute_bound(prebound_write)
                .expect_err("prebound write must be rejected in execute_bound");
            assert!(matches!(prebound_err, RedDBError::ReadOnly(_)));
        }
        assert!(!session_read_only_active());
        executor
            .execute(QueryRequest::sql(
                "INSERT INTO b118a_items (id, val) VALUES (3, 'after-ro')",
                Vec::new(),
            ))
            .expect("");
        let count = runtime.exec("SELECT COUNT(*) AS n FROM b118a_items");
        assert_eq!(count.result.records[0].get("n"), Some(&Value::Integer(3)));
        assert_eq!(
            reddb_wire::routing::HASH_SLOT_COUNT,
            crate::cluster::slot::PRODUCTION_HASH_SLOT_COUNT
        );
        for &(key, expected_slot) in reddb_wire::routing::HASH_SLOT_GOLDEN_VECTORS {
            assert_eq!(
                reddb_wire::routing::hash_shard_key_to_slot(key),
                expected_slot
            );
            assert_eq!(
                crate::cluster::slot::hash_shard_key_to_slot(key).value(),
                expected_slot
            );
            assert_eq!(
                reddb_wire::routing::hash_shard_key_to_range_key(key),
                crate::cluster::slot::hash_shard_key_to_range_key(key)
            );
        }
        for i in 0..1_000u32 {
            let key = format!("tenant:{}:order:{i}", i % 17);
            assert_eq!(
                reddb_wire::routing::hash_shard_key_to_slot(key.as_bytes()),
                crate::cluster::slot::hash_shard_key_to_slot(key.as_bytes()).value()
            );
        }
    }
    #[test]
    fn prepared_tx_point_respects_projection_and_own_writes() {
        let rt = RedDBRuntime::with_options(crate::RedDBOptions::memory_only()).unwrap();
        rt.exec("CREATE TABLE point_tx (id INTEGER PRIMARY KEY, val TEXT)");
        rt.exec("INSERT INTO point_tx (id, val) VALUES (1, 'first')");
        let registry = PreparedRegistry::new();
        let prepare = |sql| registry.prepare(&rt, sql).unwrap().id;
        let id = prepare("SELECT id, val FROM point_tx WHERE id = $1");
        let alias = prepare("SELECT id AS x, val AS x FROM point_tx WHERE id = $1");
        let star = prepare("SELECT * FROM point_tx WHERE id = $1");
        let read = |stmt| rt.try_execute_prepared_tx_point(&registry, stmt, &[Value::Integer(1)]);
        assert!(read(id).is_none());
        rt.exec("BEGIN");
        let (_, rows, _) = read(id).expect("transaction point path").unwrap();
        assert_eq!(rows, [vec![Value::Integer(1), Value::text("first")]]);
        assert!(read(alias).is_none());
        assert!(read(star).is_none());
        rt.exec("UPDATE point_tx SET val = 'second' WHERE id = 1");
        assert!(read(id).is_none());
        rt.exec("ROLLBACK");
        rt.exec("BEGIN READ ONLY");
        assert_eq!(read(id).unwrap().unwrap().1, rows);
        registry.release(id);
        assert!(read(id).is_none());
        rt.exec("COMMIT");
    }

    #[test]
    fn prepared_registry_shares_arc_and_executes_direct_with_parity() {
        use super::super::execution_context::SessionReadOnlyGuard;
        let runtime =
            RedDBRuntime::with_options(crate::RedDBOptions::in_memory()).expect("in-memory rt");
        runtime.exec(
            "CREATE TABLE direct_items (id BIGINT PRIMARY KEY, org_id BIGINT NOT NULL, score DOUBLE PRECISION NOT NULL, name TEXT NOT NULL)",
        );
        runtime.exec("CREATE INDEX direct_items_org_score ON direct_items (org_id, score)");

        let registry = PreparedRegistry::new();
        let insert_id = registry
            .prepare(
                &runtime,
                "INSERT INTO direct_items (id, org_id, score, name) VALUES ($1, $2, $3, $4)",
            )
            .expect("prepare insert")
            .id;
        let select_id = registry
            .prepare(
                &runtime,
                "SELECT id, name, score FROM direct_items WHERE id = $1",
            )
            .expect("prepare select")
            .id;
        let range_id = registry
            .prepare(
                &runtime,
                "SELECT id, name, score FROM direct_items WHERE org_id = $1 AND score BETWEEN $2 AND $3 ORDER BY score DESC, id ASC LIMIT 3 OFFSET 1",
            )
            .expect("prepare range")
            .id;
        let update_id = registry
            .prepare(&runtime, "UPDATE direct_items SET name = $1 WHERE id = $2")
            .expect("prepare update")
            .id;

        // PreparedRegistry stores Arc<PreparedStatement>, so repeated get()/current() returns the same Arc allocation.
        let first_arc = registry.get(select_id).expect("first get");
        let second_arc = registry
            .current(&runtime, select_id)
            .expect("second current");
        assert!(Arc::ptr_eq(&first_arc, &second_arc));

        for i in 1..=10i64 {
            let res = runtime
                .execute_prepared_direct(
                    &registry,
                    insert_id,
                    &[
                        Value::Integer(i),
                        Value::Integer(7),
                        Value::Float((i as f64) * 10.0),
                        Value::text(format!("item-{i}")),
                    ],
                )
                .expect("direct prepared insert");
            assert_eq!(res.affected_rows, 1);
            assert_eq!(res.statement_type, "insert");
        }

        let point = runtime
            .execute_prepared_direct(&registry, select_id, &[Value::Integer(5)])
            .expect("direct prepared select");
        assert_eq!(point.result.records.len(), 1);
        assert_eq!(point.result.columns, vec!["id", "name", "score"]);
        assert_eq!(
            point.result.records[0].get("name"),
            Some(&Value::text("item-5"))
        );

        let ranged = runtime
            .execute_prepared_direct(
                &registry,
                range_id,
                &[Value::Integer(7), Value::Float(20.0), Value::Float(90.0)],
            )
            .expect("direct prepared range");
        assert_eq!(ranged.result.records.len(), 3);
        let ids: Vec<Option<&Value>> = ranged.result.records.iter().map(|r| r.get("id")).collect();
        assert_eq!(
            ids,
            vec![
                Some(&Value::BigInt(8)),
                Some(&Value::BigInt(7)),
                Some(&Value::BigInt(6)),
            ]
        );

        let updated = runtime
            .execute_prepared_direct(
                &registry,
                update_id,
                &[Value::text("updated-5"), Value::Integer(5)],
            )
            .expect("direct prepared update");
        assert_eq!(updated.affected_rows, 1);
        assert_eq!(updated.statement_type, "update");

        let after_update = runtime
            .execute_prepared_direct(&registry, select_id, &[Value::Integer(5)])
            .expect("select after update");
        assert_eq!(
            after_update.result.records[0].get("name"),
            Some(&Value::text("updated-5"))
        );

        // Wrong parameter count still returns an error.
        assert!(runtime
            .execute_prepared_direct(
                &registry,
                select_id,
                &[Value::Integer(1), Value::Integer(2)]
            )
            .is_err());

        // Session read-only guard is respected by execute_prepared_direct.
        {
            let _ro = SessionReadOnlyGuard::install(true);
            assert!(matches!(
                runtime.execute_prepared_direct(
                    &registry,
                    update_id,
                    &[Value::text("blocked"), Value::Integer(5)],
                ),
                Err(RedDBError::ReadOnly(_))
            ));
            let ro_read = runtime
                .execute_prepared_direct(&registry, select_id, &[Value::Integer(5)])
                .expect("read allowed in read-only session");
            assert_eq!(ro_read.result.records.len(), 1);
        }

        // DDL change replans transparently and replaces the cached Arc.
        runtime.exec("ALTER TABLE direct_items ADD COLUMN note TEXT DEFAULT 'ok'");
        let after_ddl = runtime
            .execute_prepared_direct(&registry, select_id, &[Value::Integer(5)])
            .expect("select after ddl");
        assert_eq!(after_ddl.result.records.len(), 1);
        let replanned_arc = registry.get(select_id).expect("replanned get");
        assert!(!Arc::ptr_eq(&first_arc, &replanned_arc));
    }

    #[test]
    fn prepared_registry_distinguishes_table_dml_from_admin_delete_commands() {
        let runtime = RedDBRuntime::mem();
        runtime.exec("CREATE TABLE batch_check (id INTEGER PRIMARY KEY, val TEXT)");
        let registry = PreparedRegistry::new();
        for sql in [
            "INSERT INTO batch_check (id, val) VALUES ($1, $2)",
            "UPDATE batch_check SET val = $1 WHERE id = $2",
            "DELETE FROM batch_check WHERE id = $1",
        ] {
            let prepared = registry.prepare(&runtime, sql).expect(sql);
            assert!(registry.is_table_dml(prepared.id), "{sql}");
        }
        for sql in [
            "SELECT id FROM batch_check WHERE id = $1",
            "DELETE CONFIG app feature_flag",
            "DELETE KV my_key",
            "DELETE SECRET my_secret",
        ] {
            let prepared = registry.prepare(&runtime, sql).expect(sql);
            assert!(!registry.is_table_dml(prepared.id), "{sql}");
        }
    }

    #[test]
    fn pending_commit_policy_counter_stays_exact_across_insert_and_remove() {
        let runtime = RedDBRuntime::mem();
        let policy = crate::replication::CommitPolicy::AckN(1);
        assert_eq!(
            runtime
                .inner
                .pending_commit_policies_count
                .load(Ordering::Acquire),
            0
        );
        assert_eq!(runtime.pending_commit_policy_get(42), None);
        runtime.pending_commit_policy_insert(42, policy);
        assert_eq!(
            runtime
                .inner
                .pending_commit_policies_count
                .load(Ordering::Acquire),
            1
        );
        assert_eq!(runtime.pending_commit_policy_get(42), Some(policy));
        // Updating an existing entry must not double-increment the counter.
        runtime.pending_commit_policy_insert(42, crate::replication::CommitPolicy::Local);
        assert_eq!(
            runtime
                .inner
                .pending_commit_policies_count
                .load(Ordering::Acquire),
            1
        );
        runtime.pending_commit_policy_remove(99);
        assert_eq!(
            runtime
                .inner
                .pending_commit_policies_count
                .load(Ordering::Acquire),
            1
        );
        runtime.pending_commit_policy_remove(42);
        assert_eq!(
            runtime
                .inner
                .pending_commit_policies_count
                .load(Ordering::Acquire),
            0
        );
        assert_eq!(runtime.pending_commit_policy_get(42), None);
    }
}

#[cfg(test)]
mod memory_tests;
