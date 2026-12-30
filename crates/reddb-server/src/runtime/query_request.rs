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

const DEFAULT_PREPARED_CAPACITY: usize = 1_024;
/// How often a prepared statement is planned again when definitions keep
/// changing while it is planned.
pub(crate) const MAX_REPLANS: usize = 3;
pub(crate) const NEEDS_REPLAN: &str = "prepared_needs_replan";

/// Transport-neutral parameter value vocabulary from ADR 0015.
///
/// `UInt64` and `DecimalText` extend the ADR's ten-variant enumeration with
/// the lossless wire/body number vocabulary. The legacy binary protocol
/// binds unsigned parameters over the full u64 range, while JSON transports
/// carry beyond-native precision in `$decimal` envelopes; the seam preserves
/// both instead of narrowing them before execution.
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
    /// Normalize a JSON parameter once, before binding or inserting it.
    /// Drivers can differ in key order, whitespace and Unicode escaping.
    pub(crate) fn from_json_bytes(input: &[u8]) -> Result<Self, String> {
        crate::json::canonicalize_v1(input).map(Self::Json)
    }

    /// Decode the shared JSON parameter vocabulary used by HTTP, MCP, and
    /// stdio JSON-RPC. Typed single-key envelopes preserve values ordinary
    /// JSON cannot represent losslessly.
    pub fn decode_json(value: &crate::json::Value) -> Result<Self, String> {
        use crate::json::Value as JsonValue;

        match value {
            JsonValue::Null => Ok(Self::Null),
            JsonValue::Bool(value) => Ok(Self::Bool(*value)),
            JsonValue::Integer(value) => Ok(Self::Int64(*value)),
            JsonValue::Number(n) if !n.is_finite() => Err("non-finite JSON number".to_string()),
            // `2.0` stays a float: `5 / $1` is 2.5 and not 2.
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
                    // Float32Array JSON often carries more digits than our
                    // parser's native-number cutoff and arrives as Decimal.
                    // It is still a numeric vector, not an opaque JSON value.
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
                    if map.contains_key("$number") || map.contains_key("$decimalText") {
                        return Err("superseded exact-number envelope".to_string());
                    }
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

    /// Decode a general JSON payload while preserving unrecognized typed
    /// envelopes as JSON. Row insertion historically accepts those objects
    /// as document values rather than rejecting the request as a bind error.
    pub fn decode_json_lossy(value: &crate::json::Value) -> Self {
        // Row fields such as a timestamp can arrive as `1700000000000.0`.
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

    /// Refuse a prepared statement after a definition changed instead of
    /// planning it again. For a caller that has told its client the columns
    /// and compares them first.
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

/// How a prepared shape names its parameter slots.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ParamBinding {
    /// The parser emitted one `Expr::Parameter` per client `$N` placeholder.
    UserPlaceholders,
    /// The planner's shape cache turned every literal into a parameter slot.
    /// This is what the legacy binary protocol has always prepared: `WHERE
    /// id = 5` reports one parameter in PREPARED_OK and clients bind against
    /// that count.
    AutoParameterizedLiterals,
}

#[derive(Debug, Clone)]
struct PreparedStatement {
    sql: String,
    shape: QueryExpr,
    vectors: reddb_rql::parser::VectorBindings,
    parameter_count: usize,
    binding: ParamBinding,
    ddl_epoch: u64,
    /// The user who prepared it, where one registry serves several users.
    owner: Option<crate::auth::UserId>,
}

/// Connection-owned prepared-statement state. A registry must not be shared
/// between logical connections; IDs resolve only in the instance that minted them.
pub struct PreparedRegistry {
    statements: parking_lot::RwLock<BTreeMap<PreparedId, PreparedStatement>>,
    next_id: AtomicU64,
    #[cfg(test)]
    parse_count: AtomicU64,
    enabled: AtomicBool,
    capacity: NonZeroUsize,
}

impl PreparedRegistry {
    /// Build a connection-scoped registry bounded to 1,024 entries. Once
    /// full, preparing a query evicts the oldest prepared ID.
    pub fn new() -> Self {
        Self::with_nonzero_capacity(
            NonZeroUsize::new(DEFAULT_PREPARED_CAPACITY)
                .expect("invariant: DEFAULT_PREPARED_CAPACITY is non-zero"),
        )
    }

    /// Build a connection-scoped registry with oldest-ID eviction at `capacity`.
    pub fn with_capacity(capacity: usize) -> RedDBResult<Self> {
        let capacity = NonZeroUsize::new(capacity).ok_or_else(|| {
            RedDBError::InvalidOperation(
                "prepared registry capacity must be greater than zero".to_string(),
            )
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

    /// Prepare a statement whose parameters are the client's `$N`
    /// placeholders (ADR 0015).
    pub fn prepare(&self, runtime: &RedDBRuntime, sql: &str) -> RedDBResult<PreparedQuery> {
        self.ensure_enabled()?;
        #[cfg(test)]
        self.parse_count.fetch_add(1, Ordering::Relaxed);
        self.insert(runtime, sql, ParamBinding::UserPlaceholders, None)
    }

    /// Honor explicit `$N` placeholders. For statements without placeholders,
    /// retain the legacy protocol's auto-parameterized literal slots.
    ///
    /// The legacy binary protocol reports `WHERE id = 5` as one parameter in
    /// PREPARED_OK and its clients bind positionally against that count, so
    /// the wire prepares through here. `prepare` stays the entry point for
    /// transports that speak ADR 0015 placeholders.
    pub fn prepare_auto_parameterized(
        &self,
        runtime: &RedDBRuntime,
        sql: &str,
    ) -> RedDBResult<PreparedQuery> {
        self.ensure_enabled()?;
        self.insert(runtime, sql, ParamBinding::AutoParameterizedLiterals, None)
    }

    /// The same for `owner` alone. `None` is everyone without a login. The
    /// transport asks [`Self::check_owner`] before it runs the statement.
    pub(crate) fn prepare_for(
        &self,
        runtime: &RedDBRuntime,
        sql: &str,
        owner: Option<crate::auth::UserId>,
    ) -> RedDBResult<PreparedQuery> {
        self.ensure_enabled()?;
        self.insert(runtime, sql, ParamBinding::AutoParameterizedLiterals, owner)
    }

    /// For anyone but the owner of `id`, it is not there.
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

    /// Read `sql` into a shape with parameter slots.
    fn plan(
        runtime: &RedDBRuntime,
        sql: &str,
        binding: ParamBinding,
    ) -> RedDBResult<PreparedStatement> {
        // Read before the text: a definition that changes meanwhile makes the
        // plan old, never new.
        let ddl_epoch = runtime.ddl_epoch();
        // Each run applies the scope of a `WITHIN` prefix from the text.
        let statement = super::within_clause::inner_statement(sql).map_err(RedDBError::Query)?;
        let (parsed, vectors) = super::impl_core::parse_for_binding(statement)?;
        // Here too: PostgreSQL clients ask for the column types of the shape.
        let parsed = runtime.resolve_keyword_columns(parsed);
        let mut indices = match &parsed {
            QueryExpr::Explain(explain) => user_params::collect_indices(&explain.inner),
            other => user_params::collect_indices(other),
        };
        indices.extend(vectors.indices());
        if binding == ParamBinding::UserPlaceholders || !indices.is_empty() {
            let parameter_count = indices.iter().copied().max().map_or(0, |index| index + 1);
            user_params::validate(&indices, parameter_count)
                .map_err(|error| RedDBError::Query(error.to_string()))?;
            return Ok(PreparedStatement {
                sql: sql.to_string(),
                shape: parsed,
                vectors,
                parameter_count,
                binding: ParamBinding::UserPlaceholders,
                ddl_epoch,
                owner: None,
            });
        }
        // Runtime-side view rewrite runs at execute time, not prepare — view
        // bodies may change between the two on another thread, and rewriting
        // here would pin stale bodies into the shape.
        //
        // A statement whose values would land in the wrong places reports no
        // parameters and runs with the values in its text (B-353).
        let (shape, parameter_count) = match parameterize_query_expr(&parsed) {
            Some(form) if !mixes_up_values(statement, &form) => (form.shape, form.parameter_count),
            _ => (parsed, 0),
        };
        Ok(PreparedStatement {
            sql: sql.to_string(),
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

    /// The statement as the definitions of now want it. After a change it is
    /// planned again from its text, never from the shape of before. Rights,
    /// policies and masks are not part of it: each run checks them.
    fn current(&self, runtime: &RedDBRuntime, id: PreparedId) -> RedDBResult<PreparedStatement> {
        let mut statement = self.get(id)?;
        for _ in 0..MAX_REPLANS {
            if statement.ddl_epoch == runtime.ddl_epoch() {
                return Ok(statement);
            }
            #[cfg(test)]
            self.parse_count.fetch_add(1, Ordering::Relaxed);
            statement = PreparedStatement {
                owner: statement.owner,
                ..Self::plan(runtime, &statement.sql, statement.binding)?
            };
            if let Some(stored) = self.statements.write().get_mut(&id) {
                *stored = statement.clone();
            }
        }
        if statement.ddl_epoch == runtime.ddl_epoch() {
            return Ok(statement);
        }
        Err(RedDBError::Query(NEEDS_REPLAN.to_string()))
    }

    /// One-way emergency kill switch. Existing entries stay allocated but
    /// cannot be prepared or executed after this call.
    pub fn disable(&self) {
        self.enabled.store(false, Ordering::Release);
    }

    /// Whether prepared statements are still served on this connection.
    /// Transports gate their handlers on this so the kill switch keeps its
    /// own wire error text instead of inheriting an execution error's.
    pub fn is_enabled(&self) -> bool {
        self.enabled.load(Ordering::Acquire)
    }

    /// Whether the statement reads whole rows of one table: `SELECT *`.
    pub(crate) fn reads_whole_rows(&self, id: PreparedId) -> bool {
        let statements = self.statements.read();
        let shape = statements.get(&id).map(|statement| &statement.shape);
        matches!(shape, Some(QueryExpr::Table(query))
            if reddb_rql::sql_lowering::effective_table_projections(query)
                .iter()
                .any(|column| matches!(column, reddb_rql::ast::Projection::All)))
    }

    /// Runs a prepared `SELECT ... WHERE key = $1` on the short way that the
    /// same text takes unprepared. `None` if it can't: then run it as usual.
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

    /// Inspect the parsed statement for transport metadata without reparsing SQL.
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

    /// DDL epoch that `id` was last planned at, or `None` when the entry is
    /// gone.
    pub fn ddl_epoch(&self, id: PreparedId) -> Option<u64> {
        self.statements
            .read()
            .get(&id)
            .map(|statement| statement.ddl_epoch)
    }

    #[cfg(test)]
    pub(crate) fn parse_count(&self) -> u64 {
        self.parse_count.load(Ordering::Relaxed)
    }

    /// Drop a prepared entry — DEALLOCATE frees the shape, not just the
    /// transport's wire-id mapping.
    pub fn release(&self, id: PreparedId) {
        self.statements.write().remove(&id);
    }

    fn get(&self, id: PreparedId) -> RedDBResult<PreparedStatement> {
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
            Err(RedDBError::Query(
                "prepared statements disabled".to_string(),
            ))
        }
    }
}

fn not_found() -> RedDBError {
    RedDBError::Query("prepared statement not found or expired".to_string())
}

/// `REDDB_DISABLE_PREPARED=1` forces clients onto the plain query path by
/// making every registry operation fail. Read once per process: registries are
/// per-connection and the binary listener builds one per text query, so this
/// must not cost an environment lookup on the hot path.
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
    // Boxed: a bound `QueryExpr` dwarfs the text variant.
    Prepared {
        sql: String,
        expr: Box<QueryExpr>,
        params: Vec<Value>,
        /// Whether `sql` with `params` says all that `expr` does. It doesn't
        /// when `params` replace values that are written in `sql`.
        text_says_all: bool,
    },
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

/// A request resolved to the statement that will run, before it runs.
///
/// Transports with a zero-copy fast path — the binary listener's direct scan —
/// need the bound `QueryExpr` to test scan eligibility. Handing it out here
/// keeps a single binder instead of forking one back into the transport.
#[derive(Debug, Clone)]
pub struct BoundRequest {
    statement: BoundStatement,
    commit_policy: Option<crate::replication::CommitPolicy>,
    statement_kind: (bool, bool),
}

impl BoundRequest {
    /// The bound expression of a prepared request, or `None` for text SQL,
    /// which the runtime parses inside its own statement frame. It doesn't
    /// carry the scope of a `WITHIN` prefix; see [`Self::names_a_scope`].
    pub fn prepared_expr(&self) -> Option<&QueryExpr> {
        match &self.statement {
            BoundStatement::Prepared { expr, .. } => Some(expr.as_ref()),
            BoundStatement::Sql { .. } => None,
        }
    }

    /// Whether the statement has a `WITHIN` prefix. Only `execute_bound`
    /// applies it, so nothing else may run such a statement.
    pub(crate) fn names_a_scope(&self) -> bool {
        let (BoundStatement::Prepared { sql, .. } | BoundStatement::Sql { sql, .. }) =
            &self.statement;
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

    /// Resolve a request to its bound statement without executing it.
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
                // Single-pass batch INSERT fast path (`B-114a`): parse strict
                // literal `INSERT INTO t (...) VALUES (...), (...)` ONCE during
                // bind instead of running full `parse_multi` here and then
                // scanning the SQL a second time inside execution.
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
                    if prepared.ddl_epoch != self.runtime.ddl_epoch() {
                        return Err(RedDBError::Query(NEEDS_REPLAN.to_string()));
                    }
                    prepared
                } else {
                    self.prepared.current(self.runtime, id)?
                };
                let expr = match prepared.binding {
                    ParamBinding::UserPlaceholders => match &prepared.shape {
                        QueryExpr::Explain(explain) => {
                            let bound_inner = user_params::bind_with_vectors(
                                &explain.inner,
                                &prepared.vectors,
                                &params,
                            )
                            .map_err(|error| RedDBError::Query(error.to_string()))?;
                            QueryExpr::Explain(reddb_rql::ast::ExplainQuery {
                                inner: Box::new(bound_inner),
                            })
                        }
                        other => user_params::bind_with_vectors(other, &prepared.vectors, &params)
                            .map_err(|error| RedDBError::Query(error.to_string()))?,
                    },
                    // A shape with no slots is already executable. Statement
                    // kinds the planner does not auto-parameterize (DML, DDL,
                    // commands) land here, and the binder rejects those
                    // outright rather than returning them unchanged.
                    ParamBinding::AutoParameterizedLiterals if prepared.parameter_count == 0 => {
                        // Never run with the values of the text instead of the
                        // given ones (B-353).
                        if !params.is_empty() {
                            return Err(RedDBError::Query(format!(
                                "this prepared statement takes no values, got {}; use $1 for a value",
                                params.len()
                            )));
                        }
                        prepared.shape.clone()
                    }
                    ParamBinding::AutoParameterizedLiterals => {
                        bind_parameterized_query(&prepared.shape, &params, prepared.parameter_count)
                            .ok_or_else(|| RedDBError::Query("prepared bind failed".to_string()))?
                    }
                };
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
                        sql: prepared.sql,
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

    /// Execute an already-bound request and enforce its commit policy. Returned
    /// data is immutable: result clones share the complete allocation and keep
    /// materialized-read admission alive until their last owner drops.
    pub fn execute_bound(&self, bound: BoundRequest) -> RedDBResult<OwnedQueryResult> {
        self.run_bound(bound)
            .and_then(|result| self.runtime.own_query_result(result))
    }

    fn run_bound(&self, bound: BoundRequest) -> RedDBResult<RuntimeQueryResult> {
        match &bound.statement {
            BoundStatement::Sql { sql, params, .. } => {
                check_session_read_only_sql_with_params(sql, None, params.len())?
            }
            BoundStatement::Prepared { sql, expr, .. } => {
                check_session_read_only_sql(sql, Some(expr.as_ref()))?
            }
        }
        let connection = super::execution_context::current_connection_id();
        let in_transaction = self.runtime.current_xid().is_some();
        let (is_write, is_commit) = bound.statement_kind;
        let is_commit = in_transaction && is_commit;
        let mut effective = None;
        if is_write || is_commit {
            let mut policy = self
                .runtime
                .validated_request_commit_policy(bound.commit_policy)?;
            let pinned = self
                .runtime
                .inner
                .pending_commit_policies
                .lock()
                .get(&connection)
                .copied();
            if let Some(pinned) = pinned {
                super::impl_replication_commit::reject_incomparable_commit_policies(
                    pinned, policy,
                )?;
                let floor = crate::cluster::CommitPolicyResolution {
                    effective: pinned,
                    source: crate::cluster::ResolutionSource::ClusterDefault,
                    guardrail: crate::cluster::GuardrailDisposition::NotApplicable,
                };
                match crate::cluster::resolve_request_commit_policy(floor, Some(policy)) {
                    Ok(resolution) => policy = resolution.effective,
                    Err(_) if bound.commit_policy.is_none() => policy = pinned,
                    Err(error) => {
                        return Err(
                            super::impl_replication_commit::commit_policy_violation_error(error),
                        )
                    }
                }
            }
            if in_transaction && is_write {
                self.runtime
                    .inner
                    .pending_commit_policies
                    .lock()
                    .insert(connection, policy);
            }
            effective = Some(policy);
        }
        #[cfg(not(target_family = "wasm"))]
        if let Some(cluster) = self.runtime.cluster_coordinator() {
            // The router reads the text of a statement with `WITHIN`, as it
            // does when it is sent unprepared.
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
                        (sql.as_str(), params.as_slice(), expr)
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
        let still_in_transaction = self.runtime.current_xid().is_some();
        // Autocommit reads never insert into `pending_commit_policies`, and
        // transaction aborts/disconnects clean up via `discard_pending_store_wal_actions`.
        // Skip the global mutex on pure autocommit reads (`!in_transaction && !is_write && !is_commit`).
        if !still_in_transaction && (in_transaction || is_write || is_commit) {
            self.runtime
                .inner
                .pending_commit_policies
                .lock()
                .remove(&connection);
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
                    .validated_request_commit_policy(bound.commit_policy)?,
            };
            self.runtime.enforce_commit_policy_for_policy(lsn, policy)?;
        }
        Ok(result)
    }

    pub fn execute(&self, request: QueryRequest) -> RedDBResult<OwnedQueryResult> {
        self.execute_bound(self.bind(request)?)
    }

    /// Refuse a per-request policy weaker than the resolved floor before the
    /// write lands.
    ///
    /// Gated on mutating statements: a read never consulted the commit path
    /// before this seam existed, and must not start failing because a client
    /// attached a weak policy to a SELECT. Writes also validate the configured
    /// default so unsupported durability fails before mutation.
    fn reject_weaker_commit_policy(
        &self,
        sql: &str,
        commit_policy: Option<crate::replication::CommitPolicy>,
    ) -> RedDBResult<()> {
        if !commit_statement_kind(sql, None, 0)?.0 {
            return Ok(());
        }
        self.runtime
            .validated_request_commit_policy(commit_policy)
            .map(|_| ())
    }
}

/// What a client reads when it uses a direct write in a cluster (B-635).
#[cfg(not(target_family = "wasm"))]
pub(crate) const DIRECT_WRITE_IN_CLUSTER: &str = "this call can't be used in a cluster: it writes on one server only, and the rows would be lost. Send the change as SQL, with query() of the client or with POST /query";

impl RedDBRuntime {
    /// `execute_query` for a transport that sends plain SQL text. A write answers
    /// only when the configured commit policy is met.
    pub(crate) fn execute_query_under_commit_policy(
        &self,
        sql: &str,
    ) -> RedDBResult<RuntimeQueryResult> {
        if self.policy_to_wait_for().is_none() {
            return self.execute_query(sql);
        }
        let prepared = PreparedRegistry::new();
        let executor = QueryRequestExecutor::new(self, &prepared);
        executor.run_bound(executor.bind(QueryRequest::sql(sql, Vec::new()))?)
    }

    /// `execute_client_query` that answers a write only when the configured commit
    /// policy is met. In a cluster the coordinator applies the policy itself.
    pub(crate) fn execute_client_query_under_commit_policy(
        &self,
        sql: &str,
    ) -> RedDBResult<RuntimeQueryResult> {
        #[cfg(not(target_family = "wasm"))]
        if self.has_cluster_coordinator() {
            return self.execute_client_query(sql);
        }
        self.execute_query_under_commit_policy(sql)
    }

    /// Run the SQL text of a client. In a cluster it goes to the owners of the
    /// rows, as over `POST /query`; the plain `execute_query` would change only
    /// what this server holds (B-635).
    pub(crate) fn execute_client_query(&self, sql: &str) -> RedDBResult<super::RuntimeQueryResult> {
        #[cfg(not(target_family = "wasm"))]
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

    /// Whether `sql` only reads, in a transaction, and this server has a copy
    /// of every row that it can read. The owners don't know the transaction and
    /// have no common snapshot, but the one of this server is then enough.
    #[cfg(not(target_family = "wasm"))]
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

    /// Refuse a write without SQL in a cluster: nothing would send its rows to
    /// their owners.
    pub(crate) fn check_direct_write(&self) -> RedDBResult<()> {
        #[cfg(not(target_family = "wasm"))]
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

/// The statement that the runtime executes for `sql`, with its CTEs inlined.
pub(super) fn parse_client_statement(sql: &str) -> Option<QueryExpr> {
    if super::impl_core::has_with_prefix(sql) {
        reddb_rql::parser::parse(sql)
            .ok()
            .and_then(|query| crate::storage::query::executors::inline_ctes(query).ok())
    } else {
        parse_multi(sql).ok()
    }
}

// Durability cannot rely on the first token: comments and WITHIN wrappers
// must have the same contract as the statement that the runtime executes.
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
    // The first word is enough here, however long the values behind it are.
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
    let write = matches!(expr, Some(QueryExpr::Insert(_) | QueryExpr::Update(_) | QueryExpr::Delete(_)))
        || matches!(expr, Some(QueryExpr::CreateTable(create)) if create.collection_model == crate::catalog::CollectionModel::KV)
        // Extension dispatch may accept a statement absent from parse_multi.
        // Validate conservatively before such a statement can mutate data.
        || expr.is_none();
    let commit = matches!(
        expr,
        Some(QueryExpr::TransactionControl(
            reddb_rql::ast::TxnControl::Commit
        ))
    );
    Ok((write, commit))
}

/// Fail-closed SQL guard for per-connection read-only sessions (`B-118a`).
///
/// Runs before storage mutation and cluster coordinator routing so every
/// mutating statement, DDL, write command, or read-write transaction escalation
/// is rejected with `RedDBError::ReadOnly` without touching node-wide state.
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
    if sql_requests_read_write_escalation(inner) {
        return Err(RedDBError::ReadOnly(
            "cannot switch to read-write mode in a read-only session".to_string(),
        ));
    }
    if prepared.is_none() && is_strict_simple_pk_select(inner, parameter_count) {
        return Ok(());
    }
    let parsed = if prepared.is_some() {
        None
    } else {
        // Only inspect the kind here. Execution still requires all bindings.
        super::impl_core::parse_for_binding(inner)
            .ok()
            .map(|(expr, _)| expr)
    };
    let expr = prepared.or(parsed.as_ref());
    if expr.is_some_and(is_read_only_query_expr) {
        Ok(())
    } else {
        Err(RedDBError::ReadOnly(
            "session is in read-only mode; write statement rejected".to_string(),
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
    // `BEGIN ... READ WRITE` or `START TRANSACTION ... READ WRITE`
    if word(&first.token, "BEGIN") || word(&first.token, "START") {
        return tokens
            .windows(2)
            .any(|pair| word(&pair[0].token, "READ") && word(&pair[1].token, "WRITE"));
    }
    // `SET [SESSION|LOCAL] TRANSACTION ... READ WRITE`,
    // `SET SESSION CHARACTERISTICS AS TRANSACTION ... READ WRITE`, or
    // `SET [SESSION|LOCAL] default_transaction_read_only = off|false|0|no|default`.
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
    if word(&first.token, "RESET")
        && tokens
            .get(1)
            .is_some_and(|tok| word(&tok.token, "default_transaction_read_only"))
    {
        return true;
    }
    false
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

/// Strictly restricted, zero-allocation classifier for canonical single-table
/// PK equality `SELECT` statements (`M-14` Read Scaling):
///
/// `SELECT (* | <col> [, <col>]*) FROM <table> WHERE <col> = (<i64> | $<n> | ?)`
///
/// Guarantees soundness by construction:
/// - Rejects comments (`--`, `/*`), quotes, parentheses (functions/subqueries),
///   extra operators, CTEs, semicolons (including trailing `;` which `parse_multi`
///   does not accept), `FOR UPDATE`/`UNION`/trailing clauses, or any SQL clause
///   keyword in identifier positions.
/// - Any unrecognized, complex, or invalid input returns `false` and falls
///   through cleanly to full `parse_multi` classification with 100% parity.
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

    // Fast byte-level pre-screen: forbid quotes, parens, semicolons, comments,
    // and any non-ASCII or unexpected punctuation.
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

    // 1. Leading `SELECT` keyword followed by whitespace.
    let kw_select = read_ident(&mut pos)?;
    if !kw_select.eq_ignore_ascii_case("SELECT") {
        return None;
    }
    let before_ws = pos;
    skip_ws(&mut pos);
    if pos == before_ws {
        return None;
    }

    // 2. Projection list: `*` OR 1..=64 comma-separated plain/qualified column identifiers.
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

    // 3. `FROM <table_ident>`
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

    // 4. `WHERE <col_or_qual> = (<signed_i64> | $<pos_digits> | ?)`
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
    // Reject `==`.
    if bytes.get(pos) == Some(&b'=') {
        return None;
    }
    skip_ws(&mut pos);

    // 5. Only a single binding can supply an anonymous RHS. Other arities
    // go through the parser and binder for their usual diagnostics.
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

    // 6. Strict end-of-input: reject ANY trailing tokens (`FOR UPDATE`, `UNION`, etc.).
    (pos == bytes.len()).then_some(())
}

#[inline]
fn is_reserved_fast_select_keyword(ident: &str) -> bool {
    // Reject any SQL clause/DML/DDL/boolean keyword in identifier positions so
    // `parse_multi` is guaranteed to parse every accepted string as `QueryExpr::Table`.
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
            assert!(
                is_strict_simple_pk_select(sql, 0),
                "expected fast accept for: {sql}"
            );
            assert_eq!(
                commit_statement_kind(sql, None, 0).expect("fast kind"),
                slow_commit_statement_kind(sql).expect("slow kind"),
                "oracle mismatch for: {sql}"
            );
            assert!(
                matches!(parse_multi(sql), Ok(QueryExpr::Table(_))),
                "accepted SQL must parse as QueryExpr::Table: {sql}"
            );
        }

        // Wrapped in WITHIN prefix: still strips WITHIN first, then classifies cleanly!
        let within_sql = "WITHIN TENANT 'acme' SELECT id, amount FROM m14_orders WHERE id = 7";
        assert!(!is_strict_simple_pk_select(within_sql, 0));
        assert_eq!(
            commit_statement_kind(within_sql, None, 0).expect("within fast"),
            slow_commit_statement_kind(within_sql).expect("within slow")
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
            assert!(
                !is_strict_simple_pk_select(sql, 0),
                "must reject to full parser: {sql}"
            );
            assert_eq!(
                commit_statement_kind(sql, None, 0).expect("fast fallback"),
                slow_commit_statement_kind(sql).expect("slow oracle"),
                "fallback oracle mismatch for: {sql}"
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
                short,
                "{sql}"
            );
            assert_eq!(
                commit_statement_kind(sql, None, 0).expect("short way"),
                slow_commit_statement_kind(sql).expect("full way"),
                "{sql}"
            );
        }
        // A wrong text is refused before anything happens, whatever its kind.
        let runtime = crate::RedDBRuntime::in_memory().expect("runtime");
        runtime
            .execute_query("CREATE VECTOR v DIM 2 METRIC cosine")
            .expect("collection");
        for sql in [
            "VECTOR SEARCH v SIMILAR TO [1, 2] LIMIT",
            "VECTOR SEARCH v SIMILAR TO [1, 2] DELETE FROM v",
            "VECTOR SEARCH",
        ] {
            let kind = commit_statement_kind(sql, None, 0).expect("kind");
            assert_eq!(kind, (false, false), "{sql}");
            let error = runtime.execute_query(sql).expect_err(sql).to_string();
            assert!(error.contains("Parse error"), "{sql}: {error}");
        }
    }

    #[test]
    fn fast_pk_select_on_published_8kib_overflow_rows_borrows_overflow_pages_with_zero_extra_clones(
    ) {
        if crate::runtime::ran_page_counter_test_in_child() {
            return;
        }
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("m14-overflow-e2e.rdb");
        let opts = crate::RedDBOptions::persistent(&path)
            .with_memory_budget(64 * 1024 * 1024)
            .with_bounded_disk_residency(true)
            .with_auto_checkpoint(0);
        let mut runtime = RedDBRuntime::with_options(opts).expect("runtime");
        runtime.stop_background_tasks_for_test();
        runtime
            .execute_query("SET CONFIG runtime.result_cache.enabled = false")
            .expect("disable result cache");
        runtime
            .execute_query("CREATE TABLE m14_ovf (id INTEGER PRIMARY KEY, tag TEXT, payload BLOB)")
            .expect("create table");
        // Small inline rows (ids 1..=8) vs incompressible 9,000 B PRNG rows (ids 9..=16)
        // that cannot LZ4-compress under the 6,144 B B-tree overflow threshold.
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
            runtime
                .execute_query_with_params(
                    "INSERT INTO m14_ovf (id, tag, payload) VALUES ($1, $2, $3)",
                    &[
                        Value::Integer(id),
                        Value::text(format!("row-{id}")),
                        Value::Blob(blob),
                    ],
                )
                .expect("insert row");
        }
        runtime.checkpoint().expect("checkpoint to paged B-tree");

        let prepared = PreparedRegistry::new();
        let executor = QueryRequestExecutor::new(&runtime, &prepared);
        let inline_sql = "SELECT id, tag, payload FROM m14_ovf WHERE id = 3";
        let overflow_sql = "SELECT id, tag, payload FROM m14_ovf WHERE id = 12";
        assert!(is_strict_simple_pk_select(inline_sql, 0));
        assert!(is_strict_simple_pk_select(overflow_sql, 0));

        // Warm both inline and overflow paths once.
        let warm_inline = executor
            .execute(QueryRequest::sql(inline_sql, Vec::new()))
            .expect("warm inline read");
        assert_eq!(
            warm_inline.result.records[0].get("payload"),
            Some(&Value::Blob(inline_payload.clone()))
        );
        let warm_overflow = executor
            .execute(QueryRequest::sql(overflow_sql, Vec::new()))
            .expect("warm overflow read");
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
                .expect("hot inline read");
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
                .expect("hot overflow read");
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

        assert_eq!(
            overflow_clones, inline_clones,
            "8 KiB overflow chain reads must add 0 extra hot 16 KiB Page::clones vs inline reads"
        );
        assert!(
            overflow_borrowed >= inline_borrowed.saturating_add(32),
            "each warm 8 KiB overflow read must hit borrowed with_read_page: overflow={overflow_borrowed} inline={inline_borrowed}"
        );
    }

    #[test]
    fn b114a_single_pass_batch_insert_skips_double_parse_and_preserves_policy_auth_rls_readonly_fallback(
    ) {
        use super::super::impl_fast_path::{
            b114a_batch_insert_counters, reset_b114a_batch_insert_counters,
        };

        // 1. Classifier oracle parity on valid, WITHIN-wrapped, and adversarial inputs.
        let valid_batches = [
            "INSERT INTO bulk_t (id, payload) VALUES (1, 'alpha'), (2, 'beta''gamma')",
            "  insert into bulk_t (id, payload) values (1, 'café 東京 🚀');  ",
            "WITHIN TENANT 'acme' INSERT INTO bulk_t (id, payload) VALUES (1, 'a'), (2, 'b')",
        ];
        for sql in valid_batches {
            assert_eq!(
                commit_statement_kind(sql, None, 0).expect("fast kind"),
                slow_commit_statement_kind(sql).expect("slow oracle"),
                "valid batch oracle mismatch: {sql}"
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
                commit_statement_kind(sql, None, 0).expect("fallback kind"),
                slow_commit_statement_kind(sql).expect("slow oracle"),
                "fallback oracle mismatch: {sql}"
            );
        }

        // 2. Single-pass execution on 8 KiB multi-row batch: bind parses ONCE,
        //    execution consumes preparsed batch with 0 reparses, and round-trips cleanly.
        let runtime =
            RedDBRuntime::with_options(crate::RedDBOptions::in_memory()).expect("in-memory rt");
        runtime
            .execute_query("CREATE TABLE b114a_docs (id INTEGER PRIMARY KEY, note TEXT)")
            .expect("create table");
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
            .expect("single-pass batch insert");
        assert_eq!(res.statement_type, "insert");
        assert_eq!(b114a_bind_fast_batch_insert_hits(), 1);
        assert_eq!(
            b114a_batch_insert_counters(),
            (1, 0),
            "expected 1 preparsed handoff hit and 0 reparses"
        );

        let rows = runtime
            .execute_query("SELECT id, note FROM b114a_docs ORDER BY id ASC")
            .expect("select back");
        assert_eq!(rows.result.records.len(), 2);
        assert_eq!(
            rows.result.records[0].get("note"),
            Some(&Value::text(expected_a))
        );
        assert_eq!(
            rows.result.records[1].get("note"),
            Some(&Value::text(payload_b))
        );

        // 3. Fallback syntax (RETURNING *, backslash escape, CHECK constraint, RLS, tenant)
        //    must execute via full planner with exact semantics.
        let ret = executor
            .execute(QueryRequest::sql(
                "INSERT INTO b114a_docs (id, note) VALUES (3, 'ret-row') RETURNING id, note",
                Vec::new(),
            ))
            .expect("returning fallback");
        assert_eq!(ret.result.records.len(), 1);
        assert_eq!(ret.result.records[0].get("id"), Some(&Value::Integer(3)));

        runtime
            .execute_query(
                "CREATE TABLE b114a_checked (id INTEGER PRIMARY KEY, score INTEGER CHECK (score > 0))",
            )
            .expect("create checked table");
        let check_err = executor.execute(QueryRequest::sql(
            "INSERT INTO b114a_checked (id, score) VALUES (1, -5)",
            Vec::new(),
        ));
        assert!(
            check_err.is_err(),
            "CHECK constraint must be enforced on fallback"
        );

        // 4. RLS-enabled table with active auth identity must decline fast insert,
        //    classify cleanly without parse_multi, and enforce RLS via full planner.
        runtime
            .execute_query("CREATE TABLE b114a_rls (id INTEGER PRIMARY KEY, owner TEXT)")
            .expect("create rls table");
        runtime
            .execute_query("ALTER TABLE b114a_rls ENABLE ROW LEVEL SECURITY")
            .expect("enable rls");
        runtime
            .execute_query("CREATE POLICY p_owner ON b114a_rls FOR ALL USING (owner = 'alice')")
            .expect("create rls policy");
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
            assert!(
                !runtime.can_preparse_fast_literal_batch_insert(),
                "active auth identity must disable speculative fast batch preparse"
            );
            reset_b114a_bind_fast_batch_insert_hits();
            reset_b114a_batch_insert_counters();
            let rls_ok = executor
                .execute(QueryRequest::sql(
                    "INSERT INTO b114a_rls (id, owner) VALUES (1, 'alice')",
                    Vec::new(),
                ))
                .expect("rls allowed row");
            assert_eq!(rls_ok.statement_type, "insert");
            assert_eq!(
                b114a_batch_insert_counters(),
                (0, 0),
                "fast insert execution must stay bypassed under auth + RLS"
            );
            let rls_denied = executor.execute(QueryRequest::sql(
                "INSERT INTO b114a_rls (id, owner) VALUES (2, 'mallory')",
                Vec::new(),
            ));
            assert!(
                rls_denied.is_err(),
                "RLS policy violation must be rejected via full planner"
            );
        }

        // 5. Commit policy validation on strict batch INSERT must fire in bind().
        let bad_policy_err = executor.bind(
            QueryRequest::sql(
                "INSERT INTO b114a_docs (id, note) VALUES (99, 'policy-check')",
                Vec::new(),
            )
            .with_commit_policy(crate::replication::CommitPolicy::Quorum),
        );
        assert!(
            bad_policy_err.is_err(),
            "unsupported CommitPolicy must be rejected during bind for strict batch INSERT"
        );

        // 6. Read-only mode must reject strict batch INSERT on an existing table with zero mutation.
        let ro_dir = tempfile::tempdir().expect("ro tempdir");
        let ro_path = ro_dir.path().join("b114a_ro.rdb");
        {
            let rw_rt = RedDBRuntime::with_options(crate::RedDBOptions::persistent(&ro_path))
                .expect("rw runtime");
            rw_rt
                .execute_query("CREATE TABLE b114a_docs (id INTEGER PRIMARY KEY, note TEXT)")
                .expect("create ro table");
            rw_rt.checkpoint().expect("checkpoint ro table");
        }
        let ro_rt = RedDBRuntime::with_options(
            crate::RedDBOptions::persistent(&ro_path).with_read_only(true),
        )
        .expect("read-only runtime");
        let ro_prep = PreparedRegistry::new();
        let ro_exec = QueryRequestExecutor::new(&ro_rt, &ro_prep);
        let ro_err = ro_exec.execute(QueryRequest::sql(
            "INSERT INTO b114a_docs (id, note) VALUES (100, 'blocked')",
            Vec::new(),
        ));
        assert!(ro_err.is_err(), "read-only mode must reject batch INSERT");
        let ro_count = ro_rt
            .execute_query("SELECT COUNT(*) AS n FROM b114a_docs")
            .expect("count ro table");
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
            assert!(!is_strict_simple_pk_select(&sql, 1), "{sql}");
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
            runtime.execute_query(sql).unwrap();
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
            runtime.execute_query(sql).unwrap();
        }
        let registry = PreparedRegistry::new();
        let executor = QueryRequestExecutor::new(&runtime, &registry);
        let sql = "SELECT * FROM planned WHERE id = $1";
        let id = registry.prepare(&runtime, sql).unwrap().id;
        let request = || QueryRequest::prepared(id, vec![ParamValue::Int64(1)]);
        executor.execute(request()).unwrap();
        assert_eq!(registry.parse_count(), 1);

        runtime
            .execute_query("ALTER TABLE planned ADD COLUMN extra TEXT DEFAULT 'new'")
            .unwrap();
        // A caller that must compare the columns first gets no answer.
        let refused = executor.execute(request().pinned()).unwrap_err();
        assert!(
            matches!(&refused, RedDBError::Query(message) if message == NEEDS_REPLAN),
            "{refused:?}"
        );
        for _ in 0..2 {
            let result = executor.execute(request()).unwrap();
            assert_eq!(result.result.records.len(), 1);
            assert_eq!(
                result.result.records[0].get("note"),
                Some(&Value::text("one"))
            );
        }
        // Once for each change, not once for each run.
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
            .map(|row| match row.get(column).expect("column") {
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
            runtime.execute_query(sql).unwrap();
        }
        let registry = PreparedRegistry::new();
        let executor = QueryRequestExecutor::new(&runtime, &registry);
        let everyone = "SELECT val FROM ten";
        let before = values(&runtime.execute_query(everyone).unwrap(), "val");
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
                assert_eq!(
                    values(&runtime.execute_query(&sql).unwrap(), column),
                    expected
                );
                let id = registry.prepare(&runtime, &sql).unwrap().id;
                for _ in 0..2 {
                    let result = executor
                        .execute(QueryRequest::prepared(id, Vec::new()))
                        .unwrap();
                    assert_eq!(values(&result, column), expected, "{sql}");
                    // The next statement of the connection is outside of it.
                    let after = runtime.execute_query(everyone).unwrap();
                    assert_eq!(values(&after, "val"), before, "after {sql}");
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
            assert_eq!(values(&result, "val"), expected, "row {row}");
            // The same text with values, not prepared.
            let result = executor.execute(QueryRequest::sql(by_id, params)).unwrap();
            assert_eq!(values(&result, "val"), expected, "row {row}");
        }

        // A failed run leaves no tenant behind either.
        let sql = "WITHIN TENANT 'acme' INSERT INTO ten (id, val) VALUES ($1, $2)";
        let id = registry.prepare(&runtime, sql).unwrap().id;
        assert!(executor
            .execute(QueryRequest::prepared(id, vec![ParamValue::Int64(4)]))
            .is_err());
        assert_eq!(
            values(&runtime.execute_query(everyone).unwrap(), "val"),
            before
        );
        let params = vec![ParamValue::Int64(4), ParamValue::Text("C".to_string())];
        executor
            .execute(QueryRequest::prepared(id, params))
            .unwrap();
        for (tenant, expected) in [("acme", &["A", "B", "C"][..]), ("globex", &["G"])] {
            let sql = format!("WITHIN TENANT '{tenant}' {everyone}");
            assert_eq!(
                values(&runtime.execute_query(&sql).unwrap(), "val"),
                expected
            );
        }
    }

    #[test]
    fn a_prepared_statement_cannot_name_the_tenant_of_others() {
        use crate::runtime::mvcc::{with_snapshot_bundle, SnapshotBundle};
        let runtime = RedDBRuntime::with_options(crate::RedDBOptions::in_memory()).unwrap();
        for sql in TENANT_ROWS {
            runtime.execute_query(sql).unwrap();
        }
        let users = crate::auth::store::AuthStore::new(crate::auth::AuthConfig::default());
        runtime.set_auth_store(std::sync::Arc::new(users));
        let clerk = SnapshotBundle {
            anonymous: false,
            peer: Default::default(),
            snapshot: None,
            auth: Some(("clerk".to_string(), crate::auth::Role::Read)),
            auth_principal: Some(crate::auth::UserId::scoped("acme", "clerk")),
            tenant: Some("acme".to_string()),
        };
        let registry = PreparedRegistry::new();
        let executor = QueryRequestExecutor::new(&runtime, &registry);
        with_snapshot_bundle(&clerk, || {
            for (tenant, own) in [("acme", true), ("globex", false)] {
                let sql =
                    format!("WITHIN TENANT '{tenant}' SELECT val FROM ten WHERE id IN (1, 2)");
                let id = registry.prepare(&runtime, &sql).unwrap().id;
                let prepared = executor.execute(QueryRequest::prepared(id, Vec::new()));
                assert_eq!(prepared.is_ok(), own, "{sql}");
                assert_eq!(runtime.execute_query(&sql).is_ok(), own, "{sql}");
            }
        });
    }

    #[test]
    fn a_prepared_statement_follows_its_table_as_it_is_now() {
        use crate::runtime::mvcc::{with_snapshot_bundle, SnapshotBundle};
        let reader = SnapshotBundle {
            anonymous: false,
            peer: Default::default(),
            snapshot: None,
            auth: Some(("reader".to_string(), crate::auth::Role::Read)),
            auth_principal: Some(crate::auth::UserId::platform("reader")),
            tenant: None,
        };
        // Each change alters what a reader gets from row 2.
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
                runtime.execute_query(sql).unwrap();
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
                runtime.execute_query(change).unwrap();
            }
            for id in ids {
                let seen = read(id);
                assert_eq!(seen.result.records.len(), rows, "{changes:?}");
                for row in &seen.result.records {
                    assert_ne!(row.get("note"), Some(&Value::text("hidden")), "{changes:?}");
                }
            }
        }
    }

    #[test]
    fn b118a_session_read_only_sql_guard_and_hash_slot_parity() {
        use super::super::execution_context::{session_read_only_active, SessionReadOnlyGuard};

        let runtime = RedDBRuntime::with_options(crate::RedDBOptions::in_memory())
            .expect("in-memory runtime");
        runtime
            .execute_query("CREATE TABLE b118a_items (id INTEGER PRIMARY KEY, val TEXT)")
            .expect("create table");
        runtime
            .execute_query("INSERT INTO b118a_items (id, val) VALUES (1, 'one'), (2, 'two')")
            .expect("seed rows");
        runtime
            .execute_query("CREATE KV b118a_kv")
            .expect("create kv");
        runtime
            .execute_query("KV PUT b118a_kv.k1 = 'v1'")
            .expect("seed kv");
        runtime
            .execute_query("CREATE QUEUE b118a_q")
            .expect("create queue");
        runtime
            .execute_query("QUEUE PUSH b118a_q 'msg1'")
            .expect("seed queue");

        let registry = PreparedRegistry::new();
        let executor = QueryRequestExecutor::new(&runtime, &registry);
        let prepared_select = registry
            .prepare(&runtime, "SELECT val FROM b118a_items WHERE id = $1")
            .expect("prepare select");
        let prepared_insert = registry
            .prepare(
                &runtime,
                "INSERT INTO b118a_items (id, val) VALUES ($1, $2)",
            )
            .expect("prepare insert");
        // Pre-bind a write request before entering read-only mode so we also
        // prove `execute_bound` enforces fail-closed independently of `bind`.
        let prebound_write = executor
            .bind(QueryRequest::sql(
                "INSERT INTO b118a_items (id, val) VALUES (50, 'prebound')",
                Vec::new(),
            ))
            .expect("bind while rw");

        assert!(!session_read_only_active());
        {
            let _ro = SessionReadOnlyGuard::install(true);
            assert!(session_read_only_active());

            // 1. Read statements and read-only transaction control succeed.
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
                    .unwrap_or_else(|err| panic!("read-only session must allow `{sql}`: {err}"));
            }
            let prep_res = executor
                .execute(QueryRequest::prepared(
                    prepared_select.id,
                    vec![ParamValue::Int64(1)],
                ))
                .expect("prepared select must succeed in read-only session");
            assert_eq!(prep_res.result.records.len(), 1);

            // 2. All writes, DDL, mutating KV/Queue commands, and read-write
            //    escalations fail closed with `RedDBError::ReadOnly`.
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
                assert!(
                    matches!(err, RedDBError::ReadOnly(_)),
                    "expected RedDBError::ReadOnly for `{sql}`, got: {err:?}"
                );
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

        // 3. Guard teardown restores read-write mode; node-wide storage was never locked.
        assert!(!session_read_only_active());
        executor
            .execute(QueryRequest::sql(
                "INSERT INTO b118a_items (id, val) VALUES (3, 'after-ro')",
                Vec::new(),
            ))
            .expect("sibling/subsequent read-write insert must succeed");
        let count = runtime
            .execute_query("SELECT COUNT(*) AS n FROM b118a_items")
            .expect("count");
        assert_eq!(count.result.records[0].get("n"), Some(&Value::Integer(3)));

        // 4. Cross-crate BLAKE3 16,384-slot parity between `reddb-wire` and
        //    `reddb-server::cluster::slot` across all golden vectors + 1,000 keys.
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
}

#[cfg(test)]
mod memory_tests;
