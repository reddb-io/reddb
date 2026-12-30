use super::*;
use crate::auth::column_policy_gate::ColumnAccessRequest;
use crate::auth::UserId;
use crate::catalog::CollectionModel;
use crate::replication::cdc::ChangeRecord;
use crate::storage::query::nesting;
use crate::storage::unified::store::publication_fence;
use crate::utils::contains_ascii_ci;
use reddb_rql::ast::TableSource;
// Authorization surface moved to `super::authz` (issue #1622). Re-export the
// free IAM/policy-column helpers so this module's remaining dispatch code
// (and the `impl_core::decision_to_strings` path used by
// `server::handlers_iam_policy`) keeps calling them unqualified.
pub(crate) use super::authz::policy_columns::*;

// Graph inline-TVF/analytics moved to `super::graph_tvf` (issue #1625) and the
// RLS injection family to `super::rls_injection`. Re-export the free fns still
// referenced from this module (and via `crate::runtime::impl_core::…` paths by
// sibling files) so those call sites need no edits.
pub(crate) use super::graph_tvf::{abstract_degree_centrality, is_graph_tvf_name};
pub(crate) use super::rls_injection::{
    apply_foreign_table_filters, inject_rls_filters, inject_rls_into_join, rls_is_enabled,
    rls_policy_filter, rls_policy_filter_for_kind,
};
// VCS command parse/execute moved to `super::vcs_command` (issue #1626). The
// execute methods are inherent `pub(crate)` methods resolved via `self`; the
// free parse helpers still called from the central dispatch (and by
// `collections_referenced` here) are re-exported so those call sites need no
// edits.
pub(crate) use super::vcs_command::{
    parse_runtime_vcs_command, strip_explain_prefix, walk_collections,
};

// Ranking / metrics / SLO / analytics-source DDL moved to
// `super::impl_ranking` (issue #1627). Execute methods are inherent
// `pub(crate)` methods resolved via `self`; no call-site edits needed.

// Config / secret / KV resolution moved to `super::impl_config_secret` and the
// query-audit + control-event families to `super::impl_audit_control`
// (issue #1628). Methods are inherent `pub(crate)` methods resolved via `self`;
// the one free fn still called via a `crate::runtime::impl_core::…` path
// (`control_event_outcome_for_error`, from `impl_backup`) is re-exported so that
// call site needs no edit. The dispatch here also still calls the three
// audit-planning free fns, so they are pulled back into scope unqualified.
pub(crate) use super::impl_audit_control::{
    control_event_outcome_for_error, query_audit_plan, query_control_event_specs,
};
// Config/secret free helpers still called unqualified from the dispatch here.
pub(crate) use super::impl_config_secret::{
    config_sql_value_to_json, insert_config_json_path, secret_sql_value_to_string,
    seed_storage_deploy_config, show_config_json_result,
};
pub(super) use super::impl_core_outer_scope::{
    derived_row, first_column_values, names_outer_scope, table_scopes, OuterScope,
};
pub(crate) use super::impl_core_result_cache_scopes::collect_table_refs;
pub(super) use super::impl_core_result_cache_scopes::query_expr_result_cache_scopes;

// Bootstrap / constructor / handle accessors moved to `super::impl_lifecycle`,
// telemetry / gates / limits / shutdown to `super::impl_telemetry_accessors`,
// and catalog / stats / maintenance to `super::impl_catalog_accessors`
// (issue #1629). Methods are inherent `pub(crate)`/`pub` methods resolved via
// `self`; the two moved free fns still called unqualified from the dispatch
// here (`view_records_to_entities`) and the runtime-index rehydration paths
// (`table_row_index_fields`) are re-exported so those call sites need no edit.
pub(crate) use super::impl_lifecycle::{table_row_index_fields, view_records_to_entities};

#[cfg(test)]
thread_local! {
    static RESULT_CACHE_MISS_EXECUTIONS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
fn reset_result_cache_miss_executions() {
    RESULT_CACHE_MISS_EXECUTIONS.with(|count| count.set(0));
}

#[cfg(test)]
fn result_cache_miss_executions() -> u64 {
    RESULT_CACHE_MISS_EXECUTIONS.with(std::cell::Cell::get)
}

pub use super::execution_context::{
    capture_current_snapshot, clear_current_auth_identity, clear_current_connection_id,
    clear_current_snapshot, clear_current_tenant, current_auth_identity_for_audit,
    current_connection_id, current_tenant, entity_visible_under_current_snapshot,
    entity_visible_with_context, set_current_auth_identity, set_current_auth_principal,
    set_current_connection_id, set_current_snapshot, set_current_tenant, snapshot_bundle,
    with_snapshot_bundle, SnapshotBundle, SnapshotContext,
};
pub(crate) use super::execution_context::{
    config_read_permitted, current_auth_identity, current_config_value, current_kv_value,
    current_role_projected, current_scope_override, current_secret_value,
    current_snapshot_requires_index_fallback, current_user_projected, has_scope_override_active,
    parse_set_local_tenant, update_current_config_value, update_current_kv_value,
    xids_visible_under_current_snapshot, ConfigSnapshotGuard, CurrentSnapshotGuard, KvStoreGuard,
    ScopeOverrideGuard, SecretStoreGuard, TxLocalTenantGuard,
};

/// Cheap prefix check for a leading `WITH` keyword. Used to gate the
/// CTE-aware parse in `execute_query` without paying for a full
/// lexer pass on every statement. Treats `WITHIN` as not-a-CTE so
/// `WITHIN TENANT '...' SELECT ...` doesn't mis-route.
fn recursive_cte_values(
    result: UnifiedResult,
    width: usize,
) -> RedDBResult<Vec<Vec<reddb_rql::ast::Expr>>> {
    if result.columns.len() != width && !result.records.is_empty() {
        return Err(RedDBError::Query(
            "recursive CTE queries must have the same column count".into(),
        ));
    }
    Ok(result
        .records
        .iter()
        .map(|record| {
            result
                .columns
                .iter()
                .map(|name| {
                    reddb_rql::ast::Expr::lit(record.get(name).cloned().unwrap_or(Value::Null))
                })
                .collect()
        })
        .collect())
}

pub(super) use reddb_rql::modes::detect::has_with_prefix;

/// Preserve the CTE definitions when preparing a statement for binding.
pub(super) fn parse_for_binding(
    sql: &str,
) -> RedDBResult<(QueryExpr, reddb_rql::parser::VectorBindings)> {
    if has_with_prefix(sql) {
        let (parsed, vectors) = reddb_rql::parser::parse_for_binding(sql)
            .map_err(|error| RedDBError::Query(error.to_string()))?;
        let query = crate::storage::query::executors::inline_ctes(parsed)
            .map_err(|error| RedDBError::Query(error.to_string()))?;
        Ok((query, vectors))
    } else {
        reddb_rql::modes::parse_multi_for_binding(sql)
            .map_err(|error| RedDBError::Query(error.to_string()))
    }
}

/// Whether `sql` has the words `AS OF`, with any space or comment between them.
/// Only such a statement is worth parsing for an `AS OF`.
fn may_have_as_of(sql: &str) -> bool {
    let text = sql.as_bytes();
    (2..text.len()).any(|at| {
        let of = text[at..].get(..2);
        if !of.is_some_and(|word| word.eq_ignore_ascii_case(b"of"))
            || text
                .get(at + 2)
                .is_some_and(|next| next.is_ascii_alphanumeric() || *next == b'_')
        {
            return false;
        }
        let before = text[..at].trim_ascii_end();
        if before.ends_with(b"*/") {
            return true;
        }
        let space = &text[before.len()..at];
        let word = before.len().saturating_sub(2);
        (!space.is_empty() && before[word..].eq_ignore_ascii_case(b"as"))
            // A comment can end the line before.
            || (space.contains(&b'\n')
                && before
                    .rsplit(|byte| *byte == b'\n')
                    .next()
                    .is_some_and(|line| line.windows(2).any(|two| two == b"--")))
    })
}

/// Refuse a statement with an `AS OF` that would have no effect (B-478).
pub(super) fn refuse_nested_as_of(sql: &str) -> RedDBResult<()> {
    if !may_have_as_of(sql) {
        return Ok(());
    }
    // The run of the statement reports its syntax errors.
    let Ok(parsed) = reddb_rql::parser::parse(sql) else {
        return Ok(());
    };
    nesting::check_versions(&parsed).map_err(RedDBError::Query)
}

/// Same as `peek_top_level_as_of` but also returns the table name
/// targeted by the AS OF clause (when the FROM clause names a
/// concrete table). `None` for the table slot means scalar SELECT
/// or a subquery source — callers treat those as "no enforcement".
pub(super) fn peek_top_level_as_of_with_table(
    sql: &str,
) -> Option<(crate::application::vcs::AsOfSpec, Option<String>)> {
    if !may_have_as_of(sql) {
        return None;
    }
    let parsed = reddb_rql::parser::parse(sql).ok()?;
    let reddb_rql::ast::QueryExpr::Table(table) = parsed.query else {
        return None;
    };
    let clause = table.as_of?;
    let table_name = if table.table.is_empty() || table.table == "any" {
        None
    } else {
        Some(table.table.clone())
    };
    let spec = match clause {
        reddb_rql::ast::AsOfClause::Commit(h) => crate::application::vcs::AsOfSpec::Commit(h),
        reddb_rql::ast::AsOfClause::Branch(b) => crate::application::vcs::AsOfSpec::Branch(b),
        reddb_rql::ast::AsOfClause::Tag(t) => crate::application::vcs::AsOfSpec::Tag(t),
        reddb_rql::ast::AsOfClause::TimestampMs(ts) => {
            crate::application::vcs::AsOfSpec::TimestampMs(ts)
        }
        reddb_rql::ast::AsOfClause::Snapshot(x) => crate::application::vcs::AsOfSpec::Snapshot(x),
    };
    Some((spec, table_name))
}

pub(super) fn query_has_volatile_builtin(sql: &str) -> bool {
    // Zero-allocation ASCII case-insensitive substring scan (replaces
    // full-SQL `to_ascii_lowercase()` heap allocation on every statement).
    const VOLATILE_TOKENS: &[&[u8]] = &[
        b"pg_advisory_lock",
        b"pg_try_advisory_lock",
        b"pg_advisory_unlock",
        b"random()",
        b"uuidv7(",
        b"uuid_v7(",
        b"gen_random_uuid(",
        // `$config.<path>` / `$secret.<path>` resolve mutable runtime config /
        // vault state at execution time (#1370). A cached result would serve a
        // stale value after a later `SET CONFIG` / `SET SECRET`, so treat any
        // query referencing them as volatile (never result-cache it).
        b"$config",
        b"$secret",
        b"$red.secret",
        b"$kv",
        // Another statement can store an answer at any time.
        b"semantic_cache_",
    ];
    let bytes = sql.as_bytes();
    let has_dollar = bytes.contains(&b'$');
    let has_paren = bytes.contains(&b'(');
    let has_underscore = bytes.contains(&b'_');
    if !has_dollar && !has_paren && !has_underscore {
        return false;
    }
    let contains_ascii_ci = |needle: &[u8]| -> bool {
        if needle.len() > bytes.len() {
            return false;
        }
        let first = needle[0];
        let mut i = 0;
        let limit = bytes.len() - needle.len();
        while i <= limit {
            if bytes[i].to_ascii_lowercase() == first
                && bytes[i + 1..i + needle.len()]
                    .iter()
                    .zip(&needle[1..])
                    .all(|(a, b)| a.to_ascii_lowercase() == *b)
            {
                return true;
            }
            i += 1;
        }
        false
    };
    VOLATILE_TOKENS.iter().any(|needle| {
        if needle[0] == b'$' {
            has_dollar && contains_ascii_ci(needle)
        } else if needle.contains(&b'(') {
            has_paren && contains_ascii_ci(needle)
        } else {
            has_underscore && contains_ascii_ci(needle)
        }
    })
}

pub(super) fn query_is_ask_statement(sql: &str) -> bool {
    let trimmed = sql.trim_start();
    let head_end = trimmed
        .find(|c: char| c.is_whitespace() || c == '(' || c == ';')
        .unwrap_or(trimmed.len());
    trimmed[..head_end].eq_ignore_ascii_case("ASK")
}

/// Pick the `(global_mode, collection_mode)` pair for an expression,
/// or `None` for variants that opt out of intent-locking entirely
/// (admin statements like `SHOW CONFIG`, transaction control, tenant
/// toggles).
///
/// Phase-1 contract:
/// - Reads  — `(IX-compatible) (Global, IS) → (Collection, IS)`
/// - Writes — `(IX-compatible) (Global, IX) → (Collection, IX)`
/// - DDL    — `(strong)        (Global, IX) → (Collection, X)`
pub(super) fn intent_lock_modes_for(
    expr: &QueryExpr,
) -> Option<(
    crate::runtime::lock_manager::LockMode,
    crate::runtime::lock_manager::LockMode,
)> {
    use crate::runtime::lock_manager::LockMode::{Exclusive, IntentExclusive, IntentShared};

    match expr {
        // Reads — IS / IS.
        QueryExpr::Table(_)
        | QueryExpr::Join(_)
        | QueryExpr::Vector(_)
        | QueryExpr::Hybrid(_)
        | QueryExpr::Graph(_)
        | QueryExpr::Path(_)
        | QueryExpr::Ask(_)
        | QueryExpr::SearchCommand(_)
        | QueryExpr::GraphCommand(_)
        | QueryExpr::RankOf(_)
        | QueryExpr::ApproxRankOf(_)
        | QueryExpr::RankRange(_)
        | QueryExpr::QueueSelect(_) => Some((IntentShared, IntentShared)),

        // Writes — IX / IX. Non-tabular mutations (vector insert,
        // graph node insert, queue push, timeseries point insert)
        // don't carry their own dispatch arm here; they ride through
        // the Insert variant or a command variant covered by the
        // read-side arm above. P1.T4 expands only the TableQuery-ish
        // writes; non-tabular kinds inherit when their DML variants
        // land in later phases.
        QueryExpr::Insert(_)
        | QueryExpr::Update(_)
        | QueryExpr::Delete(_)
        | QueryExpr::QueueCommand(QueueCommand::Move { .. }) => {
            Some((IntentExclusive, IntentExclusive))
        }
        QueryExpr::QueueCommand(_) => Some((IntentShared, IntentShared)),
        QueryExpr::StreamCommand(
            StreamCommand::Read {
                auto_commit: false, ..
            }
            | StreamCommand::GetOffset { .. }
            | StreamCommand::Len { .. },
        ) => Some((IntentShared, IntentShared)),
        QueryExpr::StreamCommand(_) => Some((IntentExclusive, IntentExclusive)),

        QueryExpr::CreateIndex(q) if q.concurrently => Some((IntentExclusive, IntentExclusive)),

        // DDL — IX / X. A DDL against collection `c` blocks all
        // other writers + readers on `c` but leaves other collections
        // running (because Global stays IX, not X).
        QueryExpr::CreateTable(_)
        | QueryExpr::CreateCollection(_)
        | QueryExpr::CreateVector(_)
        | QueryExpr::DropTable(_)
        | QueryExpr::DropGraph(_)
        | QueryExpr::DropVector(_)
        | QueryExpr::DropDocument(_)
        | QueryExpr::DropKv(_)
        | QueryExpr::DropCollection(_)
        | QueryExpr::Truncate(_)
        | QueryExpr::AlterTable(_)
        | QueryExpr::CreateIndex(_)
        | QueryExpr::DropIndex(_)
        | QueryExpr::CreateTimeSeries(_)
        | QueryExpr::CreateMetric(_)
        | QueryExpr::AlterMetric(_)
        | QueryExpr::CreateSlo(_)
        | QueryExpr::DropTimeSeries(_)
        | QueryExpr::CreateQueue(_)
        | QueryExpr::AlterQueue(_)
        | QueryExpr::DropQueue(_)
        | QueryExpr::CreateStream(_)
        | QueryExpr::AlterStream(_)
        | QueryExpr::DropStream(_)
        | QueryExpr::CreateTree(_)
        | QueryExpr::DropTree(_)
        | QueryExpr::CreatePolicy(_)
        | QueryExpr::DropPolicy(_)
        | QueryExpr::CreateView(_)
        | QueryExpr::DropView(_)
        | QueryExpr::RefreshMaterializedView(_)
        | QueryExpr::CreateSchema(_)
        | QueryExpr::DropSchema(_)
        | QueryExpr::CreateSequence(_)
        | QueryExpr::DropSequence(_)
        | QueryExpr::CreateServer(_)
        | QueryExpr::DropServer(_)
        | QueryExpr::CreateForeignTable(_)
        | QueryExpr::DropForeignTable(_) => Some((IntentExclusive, Exclusive)),

        // Admin / control — skip intent locks. `SET TENANT`,
        // `BEGIN / COMMIT / ROLLBACK`, `SET CONFIG`, `SHOW CONFIG`,
        // `VACUUM`, etc. don't touch collection data the same way
        // and the existing transaction layer already serialises the
        // pieces that matter.
        _ => None,
    }
}

/// Best-effort collection inventory for an expression. Used to pick
/// `Collection(...)` resources for the intent-lock guard. Overshoots
/// are fine (take an extra IS, benign); undershoots leak writes past
/// DDL X locks, so err on the side of listing more names.
pub(super) fn collections_referenced(expr: &QueryExpr) -> Vec<String> {
    let mut out = Vec::new();
    walk_collections(expr, &mut out);
    out.sort();
    out.dedup();
    out
}

/// Rows an `INSERT` has in its text. Those of a `SELECT` are not known before
/// it has run.
fn rows_written_out(insert: &reddb_rql::ast::InsertQuery) -> usize {
    insert.values.len().max(insert.value_exprs.len())
}

impl RedDBRuntime {
    /// Execute a query under a typed scope override without embedding
    /// the tenant / user / role values into the SQL string. Use this
    /// from transport middleware (HTTP / gRPC / worker loops) where the
    /// scope is resolved from auth claims and the SQL is a parameterised
    /// template — avoids the string-concat injection risk of building
    /// `WITHIN TENANT '<id>' …` manually, and is drop-in compatible with
    /// prepared statements that didn't know about tenancy.
    ///
    /// Precedence matches the `WITHIN` clause: the passed `scope`
    /// overrides `SET LOCAL TENANT`, which overrides `SET TENANT`.
    /// The override is pushed on the thread-local scope stack for the
    /// duration of the call and popped on return — pool-shared
    /// connections cannot leak it across requests.
    pub fn execute_query_with_scope(
        &self,
        query: &str,
        scope: crate::runtime::within_clause::ScopeOverride,
    ) -> RedDBResult<RuntimeQueryResult> {
        if scope.is_empty() {
            return self.execute_query(query);
        }
        self.check_scope_override_privilege(&scope)?;
        let _scope_guard = ScopeOverrideGuard::install(scope);
        self.execute_query(query)
    }

    /// Issue #205 — single lifecycle exit for slow-query logging.
    ///
    /// `execute_query_inner` does the real work; this wrapper times it
    /// and, if elapsed exceeds the configured threshold, hands the
    /// triple `(QueryKind, elapsed_ms, sql_redacted, scope)` to the
    /// SlowQueryLogger. The threshold + sample_pct were captured at
    /// SlowQueryLogger construction (runtime startup), so the per-call
    /// cost on below-threshold paths is one relaxed atomic load.
    pub fn execute_query(&self, query: &str) -> RedDBResult<RuntimeQueryResult> {
        super::execution_watchdog::label_current_execution(|| redact_sql_for_slow_log(query));
        let started = std::time::Instant::now();
        self.inner.node_load_telemetry.query_start();
        let receipt = super::transactional_replication::CommitReceiptScope::begin(self);
        let result = self.again_after_locked_rows(query, || {
            self.with_definitions(|| self.execute_query_inner(query))
        });
        self.finish_query_lifecycle(query, started, result, receipt.lsn())
    }

    /// Execute a SQL statement with already-decoded positional bind
    /// parameters. Transports should call this instead of parsing +
    /// binding on their side and then reaching for `execute_query_expr`:
    /// this entry keeps parameterized statements inside the same
    /// statement lifecycle as textual SQL (snapshot guard, config/secret
    /// guards, coarse auth, intent locks, slow-query logging, integrity
    /// tombstone filtering, and causal bookmarks).
    pub fn execute_query_with_params(
        &self,
        query: &str,
        params: &[Value],
    ) -> RedDBResult<RuntimeQueryResult> {
        // Direct Rust callers (including the embedded client) bypass the wire
        // decoders. Keep the common non-JSON path allocation-free.
        if !params.iter().any(|v| matches!(v, Value::Json(_))) {
            return self.execute_bound_params(query, params);
        }
        let bound = params
            .iter()
            .map(|value| match value {
                Value::Json(bytes) => crate::json::canonicalize_v1(bytes)
                    .map(Value::Json)
                    .map_err(RedDBError::Query),
                other => Ok(other.clone()),
            })
            .collect::<RedDBResult<Vec<_>>>()?;
        self.execute_bound_params(query, &bound)
    }

    // Transport decoders have already normalized JSON before binding, including
    // prepared statements. Avoid parsing those values a second time.
    pub(super) fn execute_bound_params(
        &self,
        query: &str,
        params: &[Value],
    ) -> RedDBResult<RuntimeQueryResult> {
        if params.is_empty() {
            return self.execute_query(query);
        }
        super::execution_watchdog::label_current_execution(|| redact_sql_for_slow_log(query));
        let started = std::time::Instant::now();
        self.inner.node_load_telemetry.query_start();
        let receipt = super::transactional_replication::CommitReceiptScope::begin(self);
        let result = self.again_after_locked_rows(query, || {
            self.with_definitions(|| {
                self.in_statement_scope(query, |query| {
                    self.execute_query_with_params_inner(query, params)
                })
            })
        });
        self.finish_query_lifecycle(query, started, result, receipt.lsn())
    }

    /// Execute an already-bound prepared statement together with the SQL text
    /// it was prepared from.
    ///
    /// This is the prepared-statement entry point for transports. The text is
    /// what the statement frame is built from — snapshot (including `AS OF`),
    /// coarse privilege class, intent locks, result-cache key, and slow-query
    /// logging all describe the real statement — so a prepared execution gets
    /// the same statement semantics as the identical SQL text (#2183). A
    /// transport that holds a shape in a prepared registry must keep the
    /// original text alongside it and pass it here.
    pub fn execute_prepared_query(
        &self,
        query: &str,
        expr: QueryExpr,
    ) -> RedDBResult<RuntimeQueryResult> {
        self.execute_prepared(query, expr, None)
    }

    /// [`Self::execute_prepared_query`] for a statement whose `$1` … are
    /// `values`. One row by its key takes the same short way as over
    /// [`Self::execute_query_with_params`]. `None`: `query` alone doesn't say
    /// what `expr` does, so only `expr` may run.
    pub(super) fn execute_prepared(
        &self,
        query: &str,
        expr: QueryExpr,
        values: Option<&[Value]>,
    ) -> RedDBResult<RuntimeQueryResult> {
        let started = std::time::Instant::now();
        self.inner.node_load_telemetry.query_start();
        let receipt = super::transactional_replication::CommitReceiptScope::begin(self);
        // A second run binds the values to the text again. Without them it needs
        // a copy of `expr`.
        let copy = values.is_none() && super::row_reservation::changes_rows(query);
        let mut expr = Some(expr);
        let result = self.again_after_locked_rows(query, || {
            let expr = if copy { expr.clone() } else { expr.take() };
            self.with_definitions(|| {
                self.in_statement_scope(query, |query| {
                    let Some(expr) = expr else {
                        let values = values.unwrap_or_default();
                        return self.execute_query_with_params_inner(query, values);
                    };
                    if let Some(result) =
                        values.and_then(|values| self.take_short_way(query, values))
                    {
                        return result;
                    }
                    self.execute_bound_query_expr_in_frame(query, expr)
                })
            })
        });
        self.finish_query_lifecycle(query, started, result, receipt.lsn())
    }

    /// Run a statement on one row, or an `INSERT` of a few, without its frame.
    /// `None`: it needs the long way. Each short way checks who asks, the
    /// table, and what else runs.
    fn take_short_way(
        &self,
        query: &str,
        values: &[Value],
    ) -> Option<RedDBResult<RuntimeQueryResult>> {
        if values.is_empty() {
            let in_transaction = self
                .inner
                .transaction_state
                .in_transaction(current_connection_id());
            if in_transaction || self.inner.query_audit.has_rules() {
                return None;
            }
            return self
                .try_fast_literal_indexed_lookup(query)
                .or_else(|| self.try_fast_literal_batch_insert(query))
                .or_else(|| self.try_fast_literal_point_update(query));
        }
        self.try_fast_param_indexed_lookup(query, values)
            .or_else(|| self.try_fast_param_insert(query, values))
            .or_else(|| self.try_fast_param_update(query, values))
    }

    /// Run a statement in the scope that its `WITHIN` prefix names, for this
    /// call only. `run` gets the statement without the prefix.
    pub(crate) fn in_statement_scope<T>(
        &self,
        query: &str,
        run: impl FnOnce(&str) -> RedDBResult<T>,
    ) -> RedDBResult<T> {
        match crate::runtime::within_clause::try_strip_within_prefix(query) {
            Ok(Some((scope, inner))) => {
                self.check_scope_override_privilege(&scope)?;
                let _scope_guard = ScopeOverrideGuard::install(scope);
                self.in_statement_scope(inner, run)
            }
            Ok(None) => run(query),
            Err(message) => Err(RedDBError::Query(message)),
        }
    }

    fn finish_query_lifecycle(
        &self,
        query: &str,
        started: std::time::Instant,
        mut result: RedDBResult<RuntimeQueryResult>,
        commit_lsn: Option<u64>,
    ) -> RedDBResult<RuntimeQueryResult> {
        // Issue #765 / S6 — filter integrity-tombstoned rows out of SELECT
        // results before they reach any consumer. Fast no-op (one relaxed
        // atomic load) unless an input-stream digest mismatch has tombstoned
        // a RID range on this store.
        result = result.and_then(|mut value| {
            if value.statement_type == "select" {
                self.filter_integrity_tombstoned(&mut value.result)?;
            }
            super::query_budget::check_result(self.resource_limits(), &value)?;
            Ok(value)
        });
        self.finish_collection_description_transaction(&result);
        let elapsed = started.elapsed();

        let kind = match result.as_ref().map(|r| r.statement_type) {
            Ok("select") => crate::telemetry::slow_query_logger::QueryKind::Select,
            Ok("insert") => crate::telemetry::slow_query_logger::QueryKind::Insert,
            Ok("update") => crate::telemetry::slow_query_logger::QueryKind::Update,
            Ok("delete") => crate::telemetry::slow_query_logger::QueryKind::Delete,
            _ => crate::telemetry::slow_query_logger::QueryKind::Internal,
        };
        self.inner
            .slow_query_logger
            .record_lazy(kind, elapsed.as_millis() as u64, || {
                // Build the same scope the statement frame uses for RLS.
                (redact_sql_for_slow_log(query), self.ai_scope())
            });

        // Issue #1241 — record latency into the bounded per-`kind`
        // histogram for all samples, excluding slow-log preparation.
        self.inner
            .query_latency_telemetry
            .observe(kind, elapsed.as_secs_f64());

        // Issue #1245 — decrement the active-query gauge. One relaxed
        // atomic sub; the matching increment happened at execute_query /
        // execute_query_with_params entry.
        if result.is_err() {
            self.inner.node_load_telemetry.record_query_failure();
        }
        self.inner.node_load_telemetry.query_finish();

        if let Ok(ref mut query_result) = result {
            if matches!(
                query_result.statement_type,
                "insert" | "update" | "delete" | "commit"
            ) || (query_result.statement_type == "create" && commit_lsn.is_some())
            {
                let lsn = if self.primary_replication().is_some() {
                    commit_lsn
                } else if self.current_xid().is_none() {
                    Some(self.cdc_current_lsn())
                } else {
                    None
                };
                query_result.bookmark = lsn.map(|lsn| {
                    crate::replication::CausalBookmark::new(self.current_replication_term(), lsn)
                        .encode()
                });
            }
        }

        result
    }

    fn execute_query_with_params_inner(
        &self,
        query: &str,
        params: &[Value],
    ) -> RedDBResult<RuntimeQueryResult> {
        if let Some(inner) = strip_explain_analyze_prefix(query) {
            return self.explain_analyze_with_params_as_rows(query, inner, params);
        }
        if let Some(inner) = strip_explain_prefix(query) {
            return self.explain_with_params_as_rows(query, inner, params);
        }
        if params.is_empty() {
            if let Some(checked) = self.checked_entity_lookup(query) {
                return self.execute_query_with_params_inner(&checked, params);
            }
            if let Some(result) = self.try_fast_kv_command(query) {
                return result;
            }
            if !self
                .inner
                .transaction_state
                .in_transaction(current_connection_id())
                && !self.inner.query_audit.has_rules()
            {
                if let Some(result) = self.try_fast_entity_lookup(query) {
                    return result;
                }
            }
        }
        if let Some(result) = self.take_short_way(query, params) {
            return result;
        }
        let (parsed, vectors) = self.parameterized_query_ast(query)?;
        let bound =
            crate::storage::query::user_params::bind_with_vectors(&parsed, &vectors, params)
                .map_err(|err| RedDBError::Validation {
                    message: err.to_string(),
                    validation: crate::json!({
                        "code": "INVALID_PARAMS",
                        "surface": "query.params",
                    }),
                })?;
        self.execute_bound_query_expr_in_frame(query, bound)
    }

    /// Cache only the unbound parser output. Binding, views, authorization,
    /// configuration and snapshots are resolved anew for every execution.
    fn parameterized_query_ast(
        &self,
        query: &str,
    ) -> RedDBResult<(QueryExpr, reddb_rql::parser::VectorBindings)> {
        use crate::storage::query::planner::{CachedPlan, QueryPlan};

        // Match `StatementExecutionFrame::prepare_statement` (`B-46` / `B-46b`):
        // bypass the plan cache for keyed KV/VAULT DSL commands and large
        // mutations (> 2 KiB) so large payloads cannot pin 1,000 cached ASTs.
        let first_word = reddb_rql::modes::detect::split_command_word(query).0;
        let is_keyed_dsl =
            first_word.eq_ignore_ascii_case("KV") || first_word.eq_ignore_ascii_case("VAULT");
        let is_large_mutation = query.len() > 2048
            && (first_word.eq_ignore_ascii_case("INSERT")
                || first_word.eq_ignore_ascii_case("UPDATE")
                || first_word.eq_ignore_ascii_case("PUT"));
        if is_keyed_dsl || is_large_mutation {
            return parse_for_binding(query);
        }

        // Keep exact parameterized statements separate from normalized plans.
        let key = format!("\0parameters\0{query}");
        if let Some(parsed) = self
            .inner
            .query_cache
            .read()
            .peek(&key)
            .filter(|entry| entry.matches_exact_query(query))
            .map(|entry| (entry.plan.original.clone(), entry.vector_bindings.clone()))
        {
            return Ok(parsed);
        }
        let (parsed, vectors) = parse_for_binding(query)?;
        let plan = QueryPlan::new(parsed.clone(), parsed.clone(), Default::default());
        let mut entry = CachedPlan::new(plan).with_exact_query(query);
        entry.vector_bindings = vectors.clone();
        self.inner.query_cache.write().insert(key, entry);
        Ok((parsed, vectors))
    }

    fn execute_bound_query_expr_in_frame(
        &self,
        query: &str,
        expr: QueryExpr,
    ) -> RedDBResult<RuntimeQueryResult> {
        let rewritten_query = super::red_schema::rewrite_virtual_names(query);
        let execution_query = rewritten_query.as_deref().unwrap_or(query);
        let frame = super::statement_frame::StatementExecutionFrame::build(
            self,
            super::statement_frame::StatementIdentity::Text(execution_query),
        )?;
        // All heavy nested-state fields inside `StatementFrameGuards` are boxed
        // only when saving an enclosing statement's state, so the guard itself
        // stays small on the stack (~72 B) with zero heap allocation on top-level
        // statements.
        let _frame_guards = frame.install(self);
        let _log_span = crate::telemetry::span::query_span().entered();

        let expr = self.rewrite_view_refs(expr)?;
        let mode = detect_mode(execution_query);
        let control_event_specs = query_control_event_specs(&expr);
        let _lock_guard = match frame.prepare_dispatch(self, query, &expr) {
            Ok(super::statement_frame::DispatchPreparation::Proceed(guard)) => guard,
            Ok(super::statement_frame::DispatchPreparation::ShortCircuit(result)) => {
                return Ok(result);
            }
            Err(err) => {
                let outcome = control_event_outcome_for_error(&err);
                for spec in &control_event_specs {
                    self.emit_control_event(
                        spec.kind,
                        outcome,
                        spec.action,
                        spec.resource.clone(),
                        Some(err.to_string()),
                        spec.fields.clone(),
                    )?;
                }
                return Err(err);
            }
        };

        self.dispatch_expr(expr, query, mode)
    }

    pub fn causal_session(&self) -> crate::runtime::CausalSession {
        crate::runtime::CausalSession {
            runtime: self.clone(),
            bookmark: None,
            wait_timeout: std::time::Duration::from_secs(5),
        }
    }

    pub fn wait_for_bookmark(
        &self,
        bookmark: &crate::replication::CausalBookmark,
        timeout: std::time::Duration,
    ) -> RedDBResult<()> {
        self.wait_for_causal_replay(bookmark, timeout)?
            .map_err(|error| RedDBError::InvalidOperation(error.to_string()))
    }

    /// Wait until this node has durably applied or committed at least `target_lsn`
    /// on the current replication term (PostgreSQL 19 `WAIT FOR LSN` semantics).
    ///
    /// Uses [`crate::replication::lsn_wait::LsnWaitRegistry`] for lock-free hot
    /// path skips and O(log W) targeted wakeup without thundering-herd broadcasts.
    pub fn wait_for_lsn(
        &self,
        target_lsn: u64,
        timeout: std::time::Duration,
    ) -> RedDBResult<Result<(), crate::replication::logical::BookmarkWaitError>> {
        let bookmark =
            crate::replication::CausalBookmark::new(self.current_replication_term(), target_lsn);
        self.wait_for_causal_replay(&bookmark, timeout)
    }

    pub(crate) fn wait_for_causal_replay(
        &self,
        bookmark: &crate::replication::CausalBookmark,
        timeout: std::time::Duration,
    ) -> RedDBResult<Result<(), crate::replication::logical::BookmarkWaitError>> {
        use super::impl_replica_loop::ReplicaReplayWatermark;
        use crate::replication::logical::BookmarkWaitError;
        use crate::replication::lsn_wait::{LsnWatermark, WaitParkOutcome};

        if self.is_rebootstrapping() {
            return Err(RedDBError::InvalidOperation(
                crate::replication::swap_db::RebootstrapInProgress.to_string(),
            ));
        }

        let from_lsn_wm = |wm: LsnWatermark| ReplicaReplayWatermark {
            term: wm.term,
            first_lsn: wm.first_lsn,
            last_lsn: wm.last_lsn,
        };

        let eval_watermark = |applied: Option<ReplicaReplayWatermark>,
                              is_replica: bool|
         -> Option<Result<(), BookmarkWaitError>> {
            let applied = applied?;
            if applied.term == bookmark.term() {
                if bookmark.commit_lsn() < applied.first_lsn {
                    return Some(Err(BookmarkWaitError::BeforeVerifiedReplay {
                        target_lsn: bookmark.commit_lsn(),
                        first_lsn: applied.first_lsn,
                        term: applied.term,
                    }));
                }
                if applied.last_lsn >= bookmark.commit_lsn() {
                    return Some(Ok(()));
                }
            }
            if applied.term > bookmark.term() || (!is_replica && applied.term != bookmark.term()) {
                return Some(Err(BookmarkWaitError::TermMismatch {
                    target_term: bookmark.term(),
                    applied_term: applied.term,
                }));
            }
            None
        };

        let deadline = std::time::Instant::now() + timeout;
        let registry = &self.inner.replica_watermark_signal;
        // Targeted min-heap LSN wait: avoids 5ms polling jitter, avoids
        // acquiring `vault_publication_lock`, skips waking higher-LSN waiters
        // (zero thundering herd), and reacts immediately to hot promotion /
        // demotion and online SwapDb rebootstrap.
        loop {
            if self.is_rebootstrapping() {
                return Err(RedDBError::InvalidOperation(
                    crate::replication::swap_db::RebootstrapInProgress.to_string(),
                ));
            }
            let replica = self.is_replica();
            if !replica {
                let applied = Some(ReplicaReplayWatermark {
                    term: self.current_replication_term(),
                    first_lsn: 0,
                    last_lsn: self.replication_commit_lsn(),
                });
                if let Some(outcome) = eval_watermark(applied, false) {
                    return Ok(outcome);
                }
                let now = std::time::Instant::now();
                if now >= deadline {
                    return Ok(Err(BookmarkWaitError::Timeout {
                        target_lsn: bookmark.commit_lsn(),
                        applied_lsn: applied.map_or(0, |applied| applied.last_lsn),
                    }));
                }
                let remaining = deadline.saturating_duration_since(now);
                std::thread::sleep(remaining.min(std::time::Duration::from_millis(5)));
                continue;
            }

            let store = self.db().store();
            let cached = registry.current().map(from_lsn_wm);
            let applied = match cached {
                Some(wm) => Some(wm),
                None => {
                    // Populate lazily from durable config (e.g. immediately
                    // after boot or in tests that seed `replayed_wal` directly).
                    // Never block past `deadline` behind a long durable commit.
                    if let Some(_publication) = store.vault_publication_lock.try_lock() {
                        self.replica_replay_watermark()?
                    } else {
                        None
                    }
                }
            };
            if let Some(outcome) = eval_watermark(applied, true) {
                return Ok(outcome);
            }
            let now = std::time::Instant::now();
            if now >= deadline {
                return Ok(Err(BookmarkWaitError::Timeout {
                    target_lsn: bookmark.commit_lsn(),
                    applied_lsn: applied.map_or(0, |applied| applied.last_lsn),
                }));
            }
            let remaining = deadline.saturating_duration_since(now);

            // Register in the min-heap (`SeqCst` update to `min_waited_lsn`)
            // BEFORE re-checking `registry.current()` so a concurrent
            // `publish_replica_watermark` notification can never be lost.
            let registration = registry.register(bookmark.commit_lsn());
            if self.is_rebootstrapping() {
                return Err(RedDBError::InvalidOperation(
                    crate::replication::swap_db::RebootstrapInProgress.to_string(),
                ));
            }
            if !self.is_replica() {
                continue;
            }
            if let Some(outcome) = eval_watermark(registry.current().map(from_lsn_wm), true) {
                return Ok(outcome);
            }
            // Cap each wait slice at 50ms so even synthetic tests that mutate
            // `red.config` directly without `publish_replica_watermark` still
            // observe progress while real replicas wake in microseconds.
            let slice = remaining.min(std::time::Duration::from_millis(50));
            #[cfg(test)]
            let parking = impl_replica_loop::REPLAY_PARKING.take();
            #[cfg(test)]
            let slice = if let Some(ready) = &parking {
                // Registration is already visible in the min-heap (`SeqCst`),
                // so a publication firing immediately after `ready.send(())`
                // marks this waiter slot woken before `wait_for` parks.
                ready.send(()).expect("publisher listening");
                remaining
            } else {
                slice
            };
            let _wake = registration.wait_for(slice);
            #[cfg(test)]
            if parking.is_some() {
                assert_ne!(
                    _wake,
                    WaitParkOutcome::TimedOut,
                    "replica publication did not notify the reader"
                );
            }
        }
    }

    /// Statements that are known by their first words and don't reach the parser.
    /// `None` if `query` is another one.
    fn execute_statement_by_text(&self, query: &str) -> RedDBResult<Option<RuntimeQueryResult>> {
        // `WITHIN TENANT '<id>' [USER '<u>'] [AS ROLE '<r>'] <stmt>` —
        // strip the prefix, push a stack-scoped override, recurse on
        // the inner statement, pop on return. Stack lives in a
        // thread-local but is balanced by the RAII guard, so a
        // pool-shared connection cannot leak the override across
        // requests and an early `?` return still pops cleanly.
        match crate::runtime::within_clause::try_strip_within_prefix(query) {
            Ok(Some((scope, inner))) => {
                self.check_scope_override_privilege(&scope)?;
                let _scope_guard = ScopeOverrideGuard::install(scope);
                // Re-enter the inner path, NOT `execute_query`, so the
                // slow-query lifecycle hook records exactly one row per
                // top-level statement (the WITHIN-stripped form would
                // double-record).
                return self.execute_query_inner(inner).map(Some);
            }
            Ok(None) => {}
            Err(msg) => return Err(RedDBError::Query(msg)),
        }

        // `EXPLAIN ANALYZE <dml>` — paid truth tier. Executes the
        // mutating statement inside a transaction that is always
        // rolled back, then reports the actual affected row count.
        if let Some(inner) = strip_explain_analyze_prefix(query) {
            return self.explain_analyze_as_rows(query, inner).map(Some);
        }

        // `EXPLAIN <stmt>` — introspection. Runs the planner on the
        // inner statement (WITHOUT executing it) and returns the
        // CanonicalLogicalNode tree as rows so the caller can see the
        // operator shape and estimated cost. `EXPLAIN ALTER FOR ...`
        // is a distinct schema-diff command and continues down the
        // regular SQL path.
        if let Some(inner) = strip_explain_prefix(query) {
            return self.explain_as_rows(query, inner).map(Some);
        }

        // `SET LOCAL TENANT '<id>'` — write the per-transaction tenant
        // override and return. Outside a transaction the statement is
        // an error (matches PG semantics: SET LOCAL only takes effect
        // within an active transaction).
        if let Some(value) = parse_set_local_tenant(query)? {
            self.check_scope_tenant_privilege(value.as_deref())?;
            let conn_id = current_connection_id();
            if !self.inner.transaction_state.in_transaction(conn_id) {
                return Err(RedDBError::Query(
                    "SET LOCAL TENANT requires an active transaction".to_string(),
                ));
            }
            self.inner
                .transaction_state
                .set_local_tenant(conn_id, value.clone());
            return Ok(Some(RuntimeQueryResult::ok_message(
                query.to_string(),
                &match &value {
                    Some(id) => format!("local tenant set: {id}"),
                    None => "local tenant cleared".to_string(),
                },
                "set_local_tenant",
            )));
        }

        if super::red_schema::is_system_schema_write(query) {
            return Err(RedDBError::Query(
                super::red_schema::READ_ONLY_ERROR.to_string(),
            ));
        }

        if let Some(command) = parse_runtime_vcs_command(query) {
            let command = command?;
            self.check_transaction_write()?;
            self.check_vcs_command_privilege(&command)?;
            return self
                .execute_vcs_command(query, detect_mode(query), command)
                .map(Some);
        }

        if let Some(create_source) = super::analytics_source_catalog::parse_create_statement(query)?
        {
            self.check_transaction_write()?;
            return self
                .execute_create_analytics_source(query, create_source)
                .map(Some);
        }

        // Issue #790 — `READ METRIC <path>` is intentionally rejected at
        // v0. The descriptor itself is readable through
        // `red.analytics.metrics`; the *output* read returns a
        // structured error so callers can tell "execution engine not yet
        // built" apart from "metric does not exist".
        if let Some(path) = super::metric_descriptor_catalog::parse_read_metric_statement(query) {
            return Err(super::metric_descriptor_catalog::read_output_unsupported(
                &path,
            ));
        }

        // Issue #918 / ADR 0035 — leaderboard rank capability catalog
        // declarations are still recognised before the general parser.
        // Rank reads themselves are parser AST nodes, including Redis-flavor
        // Z* sugar that desugars to the same canonical rank shapes.
        if let Some(parsed) = super::ranking_descriptor_catalog::parse_create_ranking(query) {
            self.check_transaction_write()?;
            return self.execute_create_ranking(query, parsed?).map(Some);
        }
        if super::ranking_descriptor_catalog::parse_show_rankings(query) {
            return self.execute_show_rankings(query).map(Some);
        }
        Ok(None)
    }

    #[inline(never)]
    pub(super) fn execute_query_inner(&self, query: &str) -> RedDBResult<RuntimeQueryResult> {
        // ── ULTRA-TURBO: autocommit `SELECT * FROM t WHERE _entity_id = N` ──
        //
        // Moved above every boot-cost the normal path pays (WITHIN
        // strip, SET LOCAL parse, transaction-state reads, snapshot
        // guard, and tracing span) because the bench's
        // `select_point` scenario was observed at 28× vs PostgreSQL —
        // the dominant cost wasn't the entity fetch but the ceremony
        // before it. Only fires when there's no ambient transaction
        // context or WITHIN override, so the snapshot install we skip
        // truly is a no-op for this query.
        if !has_scope_override_active()
            && !query.trim_start().starts_with("WITHIN")
            && !query.trim_start().starts_with("within")
            && !self.inner.query_audit.has_rules()
            && !self
                .inner
                .transaction_state
                .in_transaction(current_connection_id())
        {
            if let Some(result) = self.try_fast_kv_command(query) {
                return result;
            }
            if let Some(result) = self.try_fast_entity_lookup(query) {
                return result;
            }
            if let Some(result) = self.try_fast_literal_indexed_lookup(query) {
                return result;
            }
            if let Some(result) = self.try_fast_literal_in_lookup(query) {
                return result;
            }
            if let Some(result) = self.try_fast_literal_batch_insert(query) {
                return result;
            }
            if let Some(result) = self.try_fast_literal_point_update(query) {
                return result;
            }
        }

        // `BEGIN`, `COMMIT` or `ROLLBACK` alone. No other reading of the text fits.
        let transaction = super::transaction_text::plain_transaction_command(query);
        let mut rewritten_query = None;
        if transaction.is_none() {
            if let Some(result) = self.execute_statement_by_text(query)? {
                return Ok(result);
            }
            rewritten_query = super::red_schema::rewrite_virtual_names(query);
            rewritten_query = self
                .checked_entity_lookup(rewritten_query.as_deref().unwrap_or(query))
                .or(rewritten_query);
        }
        let execution_query = rewritten_query.as_deref().unwrap_or(query);

        let frame = super::statement_frame::StatementExecutionFrame::build(
            self,
            super::statement_frame::StatementIdentity::Text(execution_query),
        )?;
        let _frame_guards = frame.install(self);

        // Phase 6 logging: enter a span stamped with conn_id / tenant.
        // Every downstream tracing::info!/warn!/error!
        // inherits these fields — no need to thread them manually
        // through storage/scan layers. Entered AFTER the WITHIN /
        // SET LOCAL TENANT resolution above so the span reflects the
        // effective scope for this statement.
        let _log_span = crate::telemetry::span::query_span().entered();

        // ── CTE prelude (#41) — `WITH x AS (...) SELECT ... FROM x` ──
        if let Some(rewritten) = frame.prepare_cte(execution_query)? {
            return self.execute_query_expr(rewritten);
        }

        // ── TURBO: bypass SQL parse for SELECT * FROM x WHERE _entity_id = N ──
        // Pre-frame already handled unrewritten autocommit queries; only re-run
        // when virtual-name rewriting changed the query or we are inside a tx.
        if transaction.is_none()
            && !self.inner.query_audit.has_rules()
            && (rewritten_query.is_some()
                || self
                    .inner
                    .transaction_state
                    .in_transaction(current_connection_id()))
        {
            if let Some(result) = self.try_fast_entity_lookup(execution_query) {
                return result;
            }
        }

        // ── Result cache: return cached result if still fresh (30s TTL) ──
        if !self.inner.query_audit.has_rules() {
            if let Some(result) = frame.read_result_cache(self) {
                return Ok(result);
            }
        }

        #[cfg(test)]
        RESULT_CACHE_MISS_EXECUTIONS.with(|count| count.set(count.get() + 1));

        let prepared = match transaction {
            Some(command) => super::statement_frame::PreparedStatement {
                expr: QueryExpr::TransactionControl(command),
                mode: QueryMode::Sql,
            },
            None => frame.prepare_statement(self, execution_query)?,
        };
        let mode = prepared.mode;
        let expr = prepared.expr;

        let _query_budget = if super::query_budget::is_materialized_read(&expr) {
            Some(self.query_budget_scope()?)
        } else {
            None
        };

        let statement = query_expr_name(&expr);
        let result_cache_scopes = query_expr_result_cache_scopes(&expr);
        let result_cache_range = frame
            .can_read_result_cache()
            .then(|| self.result_cache_range(&expr))
            .flatten();
        let control_event_specs = query_control_event_specs(&expr);
        let query_audit_plan = query_audit_plan(&expr);

        let query_audit_started = std::time::Instant::now();
        let _lock_guard = match frame.prepare_dispatch(self, query, &expr) {
            Ok(super::statement_frame::DispatchPreparation::Proceed(guard)) => guard,
            Ok(super::statement_frame::DispatchPreparation::ShortCircuit(result)) => {
                if let Some(plan) = &query_audit_plan {
                    self.emit_query_audit(
                        query,
                        plan,
                        query_audit_started.elapsed().as_millis() as u64,
                        &result,
                    );
                }
                return Ok(result);
            }
            Err(err) => {
                let outcome = control_event_outcome_for_error(&err);
                for spec in &control_event_specs {
                    self.emit_control_event(
                        spec.kind,
                        outcome,
                        spec.action,
                        spec.resource.clone(),
                        Some(err.to_string()),
                        spec.fields.clone(),
                    )?;
                }
                return Err(err);
            }
        };

        let changes_accounts = matches!(
            expr,
            QueryExpr::Grant(_)
                | QueryExpr::Revoke(_)
                | QueryExpr::AlterUser(_)
                | QueryExpr::CreateUser(_)
                | QueryExpr::CreateIamPolicy { .. }
                | QueryExpr::DropIamPolicy { .. }
                | QueryExpr::AttachPolicy { .. }
                | QueryExpr::DetachPolicy { .. }
                | QueryExpr::MigratePolicyMode { dry_run: false, .. }
        );
        super::statement_values::prepare(&expr)?;
        self.refuse_enum_lists(&expr)?;
        let mut query_result = match expr {
            QueryExpr::Function(ref command) => self.execute_function(query, command),
            QueryExpr::Graph(_) | QueryExpr::Path(_) => {
                self.execute_materialized_graph(query, mode, statement, &expr)
            }
            QueryExpr::Table(table) => {
                let table = self.resolve_table_expr_subqueries(
                    table,
                    &frame as &dyn super::statement_frame::ReadFrame,
                )?;
                if let Some(refusal) = super::text_comparison::refuse_read(&self.db(), &table) {
                    return Err(refusal);
                }
                // Table-valued functions (e.g. components(g)) dispatch to a
                // read-only executor before any catalog/virtual-table routing
                // (issue #795).
                if let Some(TableSource::Function {
                    name,
                    args,
                    named_args,
                }) = table.source.clone()
                {
                    // The graph-collection form is cacheable (issue #802): the
                    // result-cache read at the top of this function keys on the
                    // query string, and `result_cache_scopes` carries the graph
                    // collection (see `collect_table_source_scopes`) so a write
                    // to it invalidates the entry. Deterministic algorithm
                    // output is worth caching at any row count, so the write
                    // bypasses the generic ≤5-row payload heuristic.
                    let tvf_result = RuntimeQueryResult {
                        query: query.to_string(),
                        mode,
                        statement,
                        engine: "runtime-graph-tvf",
                        result: self.execute_table_function(&table, &name, &args, &named_args)?,
                        affected_rows: 0,
                        statement_type: "select",
                        bookmark: None,
                        notice: None,
                    };
                    frame.write_result_cache(self, &tvf_result, result_cache_scopes.clone());
                    return Ok(tvf_result);
                }
                // Inline-graph TVF (issue #799): the graph is supplied by two
                // subqueries instead of a collection reference. Unlike the
                // graph-collection form, the result IS cacheable — its cache
                // key is the query string (the result-cache read at the top of
                // `execute_query_inner` keys on it) and `result_cache_scopes`
                // already carries the `nodes`/`edges` source collections, so a
                // write to any of them invalidates the entry.
                if let Some(TableSource::InlineGraphFunction {
                    name,
                    nodes,
                    edges,
                    named_args,
                }) = table.source.clone()
                {
                    let inline_result = RuntimeQueryResult {
                        query: query.to_string(),
                        mode,
                        statement,
                        engine: "runtime-graph-tvf-inline",
                        result: self.execute_inline_graph_function(
                            &name,
                            &nodes,
                            &edges,
                            &named_args,
                        )?,
                        affected_rows: 0,
                        statement_type: "select",
                        bookmark: None,
                        notice: None,
                    };
                    frame.write_result_cache(self, &inline_result, result_cache_scopes);
                    return Ok(inline_result);
                }
                if super::red_schema::is_virtual_table(&table.table) {
                    return Ok(RuntimeQueryResult {
                        query: query.to_string(),
                        mode,
                        statement,
                        engine: "runtime-red-schema",
                        result: super::red_schema::red_query(
                            self,
                            &table.table,
                            &table,
                            &frame as &dyn super::statement_frame::ReadFrame,
                        )?,
                        affected_rows: 0,
                        statement_type: "select",
                        bookmark: None,
                        notice: None,
                    });
                }

                // `<graph>.<output>` analytics virtual view (issue #800).
                // Recomputed on demand — intentionally not result-cached, so it
                // always reflects the current graph data.
                if let Some(view_result) = self.try_resolve_analytics_view(
                    &table,
                    &frame as &dyn super::statement_frame::ReadFrame,
                )? {
                    return Ok(RuntimeQueryResult {
                        query: query.to_string(),
                        mode,
                        statement,
                        engine: "runtime-graph-analytics-view",
                        result: view_result,
                        affected_rows: 0,
                        statement_type: "select",
                        bookmark: None,
                        notice: None,
                    });
                }

                if let Some(result) = self.execute_probabilistic_select(&table)? {
                    return Ok(RuntimeQueryResult {
                        query: query.to_string(),
                        mode,
                        statement,
                        engine: "runtime-probabilistic",
                        result,
                        affected_rows: 0,
                        statement_type: "select",
                        bookmark: None,
                        notice: None,
                    });
                }

                // Foreign-table intercept (Phase 3.2.2 PG parity).
                //
                // When the referenced table matches a `CREATE FOREIGN TABLE`
                // registration, short-circuit into the FDW scan. Phase 3.2
                // wrappers don't yet support pushdown, so filters/projections
                // apply post-scan via `apply_foreign_table_filters` — good
                // enough for correctness; perf work lands in 3.2.3.
                if self.inner.foreign_tables.is_foreign_table(&table.table) {
                    let records = self
                        .inner
                        .foreign_tables
                        .scan(&table.table)
                        .map_err(|e| RedDBError::Internal(e.to_string()))?;
                    let result = apply_foreign_table_filters(records, &table);
                    return Ok(RuntimeQueryResult {
                        query: query.to_string(),
                        mode,
                        statement,
                        engine: "runtime-fdw",
                        result,
                        affected_rows: 0,
                        statement_type: "select",
                        bookmark: None,
                        notice: None,
                    });
                }

                // Row-Level Security enforcement (Phase 2.5.2 PG parity).
                //
                // When RLS is enabled on this table, fetch every policy
                // that applies to the current (role, SELECT) pair and
                // fold them into the query's WHERE clause: policies
                // OR-combine (any of them admitting the row is enough),
                // then AND into the caller's existing filter.
                //
                // Anonymous callers (no thread-local identity) pass
                // `role = None`; policies with a specific `TO role`
                // clause skip, but `TO PUBLIC` policies still apply.
                //
                // When `inject_rls_filters` returns `None` the table has
                // RLS enabled but no policy admits the caller's role —
                // short-circuit with an empty result set instead of
                // synthesising a contradiction filter.
                let Some(table_with_rls) = self.authorize_relational_table_select(
                    table,
                    &frame as &dyn super::statement_frame::ReadFrame,
                )?
                else {
                    let empty = crate::storage::query::unified::UnifiedResult::empty();
                    return Ok(RuntimeQueryResult {
                        query: query.to_string(),
                        mode,
                        statement,
                        engine: "runtime-table-rls",
                        result: empty,
                        affected_rows: 0,
                        statement_type: "select",
                        bookmark: None,
                        notice: None,
                    });
                };
                super::rest_read_cache::authorized(self, table_with_rls, query, |table_with_rls| {
                    let _dedupe_scope = super::query_exec::dashboard_dedupe::enter_runtime_scope(
                        self,
                        &table_with_rls.table,
                        query,
                    );
                    Ok(RuntimeQueryResult {
                        query: query.to_string(),
                        mode,
                        statement,
                        engine: "runtime-table",
                        // #885: lend the frame-owned row-buffer arena to the
                        // streaming path so chunk buffers are reused across
                        // this statement's chunk-fetches instead of allocated
                        // fresh per chunk. This is the table-query dispatch
                        // that receives a frame-owned arena; the prepared and
                        // subquery dispatch paths keep `None` for the arena.
                        result: self.execute_table_with_exists(
                            table_with_rls,
                            &frame,
                            Some(frame.row_arena()),
                        )?,
                        affected_rows: 0,
                        statement_type: "select",
                        bookmark: None,
                        notice: None,
                    })
                })
            }
            QueryExpr::Join(mut join) => {
                self.resolve_join_subqueries(&mut join, &frame)?;
                // Fold per-table RLS filters into each `QueryExpr::Table`
                // leaf of the join tree before executing. Without this
                // the join executor scans both tables raw and ignores
                // policies — a `WITHIN TENANT 'x'` against a join of
                // two tenant-scoped tables would leak cross-tenant rows.
                // When any leaf has RLS enabled and zero matching policy,
                // short-circuit to an empty join result instead of
                // emitting a contradiction filter.
                let join_with_rls = match self.authorize_relational_join_select(
                    join,
                    &frame as &dyn super::statement_frame::ReadFrame,
                )? {
                    Some(j) => j,
                    None => {
                        return Ok(RuntimeQueryResult {
                            query: query.to_string(),
                            mode,
                            statement,
                            engine: "runtime-join-rls",
                            result: crate::storage::query::unified::UnifiedResult::empty(),
                            affected_rows: 0,
                            statement_type: "select",
                            bookmark: None,
                            notice: None,
                        });
                    }
                };
                Ok(RuntimeQueryResult {
                    query: query.to_string(),
                    mode,
                    statement,
                    engine: "runtime-join",
                    result: execute_runtime_join_query(self, &join_with_rls)?,
                    affected_rows: 0,
                    statement_type: "select",
                    bookmark: None,
                    notice: None,
                })
            }
            QueryExpr::Vector(vector) => Ok(RuntimeQueryResult {
                query: query.to_string(),
                mode,
                statement,
                engine: "runtime-vector",
                result: execute_runtime_vector_query(self, &vector)?,
                affected_rows: 0,
                statement_type: "select",
                bookmark: None,
                notice: None,
            }),
            QueryExpr::Hybrid(hybrid) => Ok(RuntimeQueryResult {
                query: query.to_string(),
                mode,
                statement,
                engine: "runtime-hybrid",
                result: execute_runtime_hybrid_query(self, &hybrid)?,
                affected_rows: 0,
                statement_type: "select",
                bookmark: None,
                notice: None,
            }),
            QueryExpr::RankOf(ref rank) => self.execute_rank_of(query, rank),
            QueryExpr::ApproxRankOf(ref rank) => self.execute_approx_rank_of(query, rank),
            QueryExpr::RankRange(ref range) => self.execute_rank_range(query, range),
            // DML execution
            QueryExpr::Insert(ref insert) if super::red_schema::is_virtual_table(&insert.table) => {
                Err(RedDBError::Query(
                    super::red_schema::READ_ONLY_ERROR.to_string(),
                ))
            }
            QueryExpr::Update(ref update) if super::red_schema::is_virtual_table(&update.table) => {
                Err(RedDBError::Query(
                    super::red_schema::READ_ONLY_ERROR.to_string(),
                ))
            }
            // The retention sweeper's scoped DELETE is the only write that may
            // reach the physical `red.control_events` ledger (issue #2900).
            QueryExpr::Delete(ref delete)
                if super::red_schema::is_virtual_table(&delete.table)
                    && !super::retention_sweeper::is_retention_delete(&delete.table) =>
            {
                Err(RedDBError::Query(
                    super::red_schema::READ_ONLY_ERROR.to_string(),
                ))
            }
            QueryExpr::Insert(_) | QueryExpr::Update(_) | QueryExpr::Delete(_)
                if super::null_comparison::matches_through_null(&expr) =>
            {
                Err(super::null_comparison::refusal())
            }
            QueryExpr::Insert(_) | QueryExpr::Update(_) | QueryExpr::Delete(_)
                if super::text_comparison::refuse_write(&self.db(), &expr).is_some() =>
            {
                Err(super::text_comparison::refuse_write(&self.db(), &expr)
                    .expect("invariant: the guard found the refusal"))
            }
            QueryExpr::Insert(ref insert) => {
                let _write = self.begin_active_write(&insert.table, rows_written_out(insert));
                self.execute_insert(query, insert)
            }
            QueryExpr::Update(ref update) if update.source.is_some() => self
                .with_active_write_collection(&update.table, || self.execute_update(query, update)),
            QueryExpr::Update(ref update) => {
                self.with_active_write_collection(&update.table, || {
                    self.with_deferred_store_wal_for_dml(
                        self.update_may_emit_events(update),
                        || self.execute_update(query, update),
                    )
                })
            }
            QueryExpr::Delete(ref delete) => self
                .with_active_write_collection(&delete.table, || {
                    self.execute_delete_statement(query, delete)
                }),
            _ if self.removal_in_transaction(&expr).is_some() => Err(self
                .removal_in_transaction(&expr)
                .expect("invariant: the guard found the refusal")),
            // DDL execution
            QueryExpr::CreateTable(ref create) => self.execute_create_table(query, create),
            QueryExpr::CreateCollection(ref create) => {
                self.execute_create_collection(query, create)
            }
            QueryExpr::CreateVector(ref create) => self.execute_create_vector(query, create),
            QueryExpr::DropTable(ref drop_tbl) => self.execute_drop_table(query, drop_tbl),
            QueryExpr::DropGraph(ref drop_graph) => self.execute_drop_graph(query, drop_graph),
            QueryExpr::DropVector(ref drop_vector) => self.execute_drop_vector(query, drop_vector),
            QueryExpr::DropDocument(ref drop_document) => {
                self.execute_drop_document(query, drop_document)
            }
            QueryExpr::DropKv(ref drop_kv) => self.execute_drop_kv(query, drop_kv),
            QueryExpr::DropCollection(ref drop_collection) => {
                self.execute_drop_collection(query, drop_collection)
            }
            QueryExpr::Truncate(ref truncate) => self.execute_truncate(query, truncate),
            QueryExpr::AlterTable(ref alter) => self.execute_alter_table(query, alter),
            QueryExpr::CreateVcsRef(ref create) => self.execute_create_vcs_ref(query, create),
            QueryExpr::DropVcsRef(ref drop_ref) => self.execute_drop_vcs_ref(query, drop_ref),
            QueryExpr::ForkStore(ref fork) => self.execute_fork_store(query, fork),
            QueryExpr::PromoteFork(ref promote_fork) => {
                self.execute_promote_fork(query, promote_fork)
            }
            QueryExpr::DropFork(ref drop_fork) => self.execute_drop_fork(query, drop_fork),
            QueryExpr::ExplainAlter(ref explain) => self.execute_explain_alter(query, explain),
            // Graph analytics commands
            QueryExpr::GraphCommand(ref cmd) => self.execute_graph_command(query, cmd),
            // Search commands
            QueryExpr::SearchCommand(ref cmd) => self.execute_search_command(query, cmd),
            // ASK: RAG query with LLM synthesis
            QueryExpr::Ask(ref ask) => self.execute_ask(query, ask),
            QueryExpr::CreateIndex(ref create_idx) => self.execute_create_index(query, create_idx),
            QueryExpr::DropIndex(ref drop_idx) => self.execute_drop_index(query, drop_idx),
            QueryExpr::ProbabilisticCommand(ref cmd) => {
                self.execute_probabilistic_command(query, cmd)
            }
            // Time-series DDL
            QueryExpr::CreateTimeSeries(ref ts) => self.execute_create_timeseries(query, ts),
            QueryExpr::CreateMetric(ref metric) => self.execute_create_metric(query, metric),
            QueryExpr::AlterMetric(ref alter) => self.execute_alter_metric(query, alter),
            QueryExpr::CreateSlo(ref slo) => self.execute_create_slo(query, slo),
            QueryExpr::DropTimeSeries(ref ts) => self.execute_drop_timeseries(query, ts),
            // Queue DDL and commands
            QueryExpr::CreateQueue(ref q) => self.execute_create_queue(query, q),
            QueryExpr::AlterQueue(ref q) => self.execute_alter_queue(query, q),
            QueryExpr::DropQueue(ref q) => self.execute_drop_queue(query, q),
            QueryExpr::QueueSelect(ref q) => self.execute_queue_select(query, q),
            QueryExpr::QueueCommand(ref cmd) => self
                .with_deferred_store_wal_if_transaction(|| self.execute_queue_command(query, cmd)),
            // Durable Stream DDL and commands (ADR 0090)
            QueryExpr::CreateStream(ref s) => self.execute_create_stream(query, s),
            QueryExpr::AlterStream(ref s) => self.execute_alter_stream(query, s),
            QueryExpr::DropStream(ref s) => self.execute_drop_stream(query, s),
            QueryExpr::StreamCommand(ref cmd) => self
                .with_deferred_store_wal_if_transaction(|| self.execute_stream_command(query, cmd)),
            QueryExpr::EventsBackfill(ref backfill) => {
                self.execute_events_backfill(query, backfill)
            }
            QueryExpr::EventsBackfillStatus { ref collection } => Err(RedDBError::Query(format!(
                "EVENTS BACKFILL STATUS for '{collection}' is not implemented in this slice"
            ))),
            QueryExpr::KvCommand(ref cmd) => self.execute_kv_command(query, cmd),
            QueryExpr::ConfigCommand(ref cmd) => self.execute_config_command(query, cmd),
            QueryExpr::CreateTree(ref tree) => self
                .with_deferred_store_wal_if_transaction(|| self.execute_create_tree(query, tree)),
            QueryExpr::DropTree(ref tree) => {
                self.with_deferred_store_wal_if_transaction(|| self.execute_drop_tree(query, tree))
            }
            QueryExpr::TreeCommand(ref cmd) => self
                .with_deferred_store_wal_if_transaction(|| self.execute_tree_command(query, cmd)),
            // SET CONFIG key = value
            QueryExpr::SetConfig { ref key, ref value } => {
                if key.starts_with("red.secret.") {
                    return Err(RedDBError::Query(
                        "red.secret.* is reserved for vault secrets; use SET SECRET".to_string(),
                    ));
                }
                if key.starts_with("red.secrets.") {
                    return Err(RedDBError::Query(
                        "red.secrets.* is reserved for vault secrets; use SET SECRET".to_string(),
                    ));
                }
                if key.starts_with("red.") {
                    return Err(RedDBError::Query(format!(
                        "config key `{key}` is invalid inside red.config: omit the redundant `red.` prefix"
                    )));
                }
                super::impl_login_protection::validate_config_key_shape(key)?;
                let json_val = config_sql_value_to_json(value)?;
                // ADR-0068 §5 clean break: reject the removed AI config keys
                // (old `default.*` provider/model and per-alias base_url shape)
                // with a didactic error naming the replacement key.
                crate::ai::validate_ai_config_key_on_write(key)?;
                // Login protection: bounds-checked here so an invalid value is
                // refused instead of being ignored at the next reload.
                let login_settings = crate::auth::login_config::setting(key).is_some();
                crate::auth::login_config::validate(key, value).map_err(RedDBError::Query)?;
                let control_events_retention = key == super::control_events_retention::CONFIG_KEY;
                if control_events_retention {
                    let raw = match value {
                        Value::Text(text) => text.to_string(),
                        other => other.to_string(),
                    };
                    super::control_events_retention::parse_retention(&raw)
                        .map_err(RedDBError::Query)?;
                }
                let durability = (key == super::durability_setting::SETTING)
                    .then(|| super::durability_setting::parse(value))
                    .transpose()?;
                let parsed_admission_reserve = if key
                    == crate::transport::execution_admission::ANALYTICS_MAX_CONCURRENCY_CONFIG_KEY
                {
                    let val = crate::transport::execution_admission::AnalyticsReservePolicy::parse_config_value(key, value)
                        .map_err(RedDBError::Query)?;
                    let admission = self.execution_admission();
                    let next = crate::transport::execution_admission::AnalyticsReservePolicy {
                        analytics_max_concurrency: val,
                        ..admission.analytics_reserve_policy()
                    };
                    next.validate_for_active_max(admission.active_max())
                        .map_err(RedDBError::Query)?;
                    Some((true, val))
                } else if key
                    == crate::transport::execution_admission::OLTP_RESERVED_SLOTS_CONFIG_KEY
                {
                    let val = crate::transport::execution_admission::AnalyticsReservePolicy::parse_config_value(key, value)
                        .map_err(RedDBError::Query)?;
                    let admission = self.execution_admission();
                    let next = crate::transport::execution_admission::AnalyticsReservePolicy {
                        oltp_reserved_slots: val,
                        ..admission.analytics_reserve_policy()
                    };
                    next.validate_for_active_max(admission.active_max())
                        .map_err(RedDBError::Query)?;
                    Some((false, val))
                } else {
                    None
                };
                let parsed_dashboard_dedupe_mode = if key
                    == super::query_exec::dashboard_dedupe::DASHBOARD_DEDUPE_MODE_CONFIG_KEY
                {
                    let mode = super::query_exec::dashboard_dedupe::DashboardDedupeMode::parse_config_value(
                        key, value,
                    )
                    .map_err(RedDBError::Query)?;
                    Some(mode)
                } else {
                    None
                };
                #[cfg(not(target_family = "wasm"))]
                let parsed_cluster_bloom_shadow_mode = if key
                    == crate::cluster::live_coordinator::CLUSTER_BLOOM_SHADOW_CONFIG_KEY
                {
                    let mode = crate::cluster::live_coordinator::ClusterBloomShadowMode::parse_config_value(
                        key, value,
                    )
                    .map_err(RedDBError::Query)?;
                    Some(mode)
                } else {
                    None
                };
                // The managed-config guardrail runs first: it owns the
                // didactic error and the `config:write` control event for
                // registry-managed keys. The generic capability gate below
                // then covers every other key.
                match self.check_managed_config_write_for_set_config(key) {
                    Err(err) => Err(err),
                    Ok(()) => {
                        self.check_config_write_privilege(key)?;
                        crate::auth::enforcement_mode::check_setting(key)
                            .map_err(RedDBError::Query)?;
                        self.check_backup_setting(key, value)?;
                        let store = self.inner.db.snapshot().store();
                        self.change_setting(key, &json_val)?;
                        update_current_config_value(key, value.clone());
                        if login_settings {
                            self.reload_login_settings();
                        }
                        let note = self.backup_settings_written(std::iter::once(key.as_str()));
                        if control_events_retention {
                            self.apply_control_events_retention()?;
                        }
                        if let Some(mode) = durability {
                            self.use_durability(mode)?;
                        }
                        if let Some((is_analytics_max, val)) = parsed_admission_reserve {
                            let admission = self.execution_admission();
                            let applied = if is_analytics_max {
                                admission.set_analytics_max_concurrency(val)
                            } else {
                                admission.set_oltp_reserved_slots(val)
                            };
                            applied.map_err(RedDBError::Query)?;
                        }
                        if let Some(dedupe_mode) = parsed_dashboard_dedupe_mode {
                            let coord =
                                super::query_exec::dashboard_dedupe::coordinator_for_store(&store);
                            coord.set_mode(dedupe_mode);
                            self.execution_admission().attach_dashboard_dedupe(coord);
                        }
                        #[cfg(not(target_family = "wasm"))]
                        if let Some(bloom_mode) = parsed_cluster_bloom_shadow_mode {
                            if let Some(coord) = self.cluster_coordinator() {
                                coord.set_cluster_bloom_shadow_mode(bloom_mode);
                            }
                        }
                        // Config changes can flip runtime behavior mid-session
                        // (auto_decrypt, auto_encrypt, etc.) — invalidate the
                        // result cache so subsequent reads re-execute against
                        // the new config.
                        self.invalidate_result_cache();
                        Ok(RuntimeQueryResult::ok_message(
                            query.to_string(),
                            &match note {
                                Some(note) => format!("config set: {key}; {note}"),
                                None => format!("config set: {key}"),
                            },
                            "set",
                        ))
                    }
                }
            }
            // SET SECRET key = value
            QueryExpr::SetSecret { ref key, ref value } => {
                if key.starts_with("red.config.") {
                    return Err(RedDBError::Query(
                        "red.config.* is reserved for config; use SET CONFIG".to_string(),
                    ));
                }
                reject_engine_internal_vault_key(key)?;
                if key.starts_with("red.secret.") {
                    self.set_internal_provider_secret(
                        key,
                        if value.is_null() {
                            None
                        } else {
                            Some(secret_sql_value_to_string(value)?)
                        },
                    )?;
                    return Ok(RuntimeQueryResult::ok_message(
                        query.to_string(),
                        &format!("secret set: {key}"),
                        "set_secret",
                    ));
                }
                let value = if value.is_null() {
                    None
                } else {
                    Some(secret_sql_value_to_string(value)?)
                };
                self.set_user_secret(key, value)?;
                Ok(RuntimeQueryResult::ok_message(
                    query.to_string(),
                    &format!("secret set: {key}"),
                    "set_secret",
                ))
            }
            // DELETE SECRET key
            QueryExpr::DeleteSecret { ref key } => {
                reject_engine_internal_vault_key(key)?;
                if key.starts_with("red.secret.") {
                    self.set_internal_provider_secret(key, None)?;
                    return Ok(RuntimeQueryResult::ok_message(
                        query.to_string(),
                        &format!("secret deleted: {key}"),
                        "delete_secret",
                    ));
                }
                self.set_user_secret(key, None)?;
                Ok(RuntimeQueryResult::ok_message(
                    query.to_string(),
                    &format!("secret deleted: {key}"),
                    "delete_secret",
                ))
            }
            // SET KV key = value — plain (non-encrypted) user KV entry (#1602)
            QueryExpr::SetKv { ref key, ref value } => {
                let auth_store = self.inner.auth_store.read().clone().ok_or_else(|| {
                    RedDBError::Query("SET KV requires an auth store".to_string())
                })?;
                self.check_kv_write_privilege(&auth_store, key)?;
                // `SET KV k = NULL` deletes, mirroring `SET SECRET`.
                if matches!(value, Value::Null) {
                    auth_store.plain_kv_delete(key);
                    update_current_kv_value(key, None);
                    self.invalidate_result_cache();
                    return Ok(RuntimeQueryResult::ok_message(
                        query.to_string(),
                        &format!("kv deleted: {key}"),
                        "delete_kv",
                    ));
                }
                let value = secret_sql_value_to_string(value)?;
                auth_store.plain_kv_set(key.clone(), value.clone());
                update_current_kv_value(key, Some(value));
                self.invalidate_result_cache();
                Ok(RuntimeQueryResult::ok_message(
                    query.to_string(),
                    &format!("kv set: {key}"),
                    "set_kv",
                ))
            }
            // DELETE KV key
            QueryExpr::DeleteKv { ref key } => {
                let auth_store = self.inner.auth_store.read().clone().ok_or_else(|| {
                    RedDBError::Query("DELETE KV requires an auth store".to_string())
                })?;
                self.check_kv_write_privilege(&auth_store, key)?;
                let deleted = auth_store.plain_kv_delete(key);
                if deleted {
                    update_current_kv_value(key, None);
                }
                self.invalidate_result_cache();
                Ok(RuntimeQueryResult::ok_message(
                    query.to_string(),
                    &format!("kv deleted: {key}"),
                    if deleted {
                        "delete_kv"
                    } else {
                        "delete_kv_not_found"
                    },
                ))
            }
            QueryExpr::Scrub { background, budget } => {
                self.execute_scrub_query(query, mode, background, budget)
            }
            // SHOW SECRET[S] [prefix]
            QueryExpr::ShowSecrets { ref prefix } => {
                let result = self.show_user_secrets(prefix.as_deref())?;
                Ok(RuntimeQueryResult {
                    query: query.to_string(),
                    mode,
                    statement: "show_secrets",
                    engine: "runtime-secret",
                    result,
                    affected_rows: 0,
                    statement_type: "select",
                    bookmark: None,
                    notice: None,
                })
            }
            // SHOW CONFIG [prefix] [AS JSON|FORMAT JSON]
            QueryExpr::ShowConfig {
                ref prefix,
                as_json,
            } => {
                if let Some(prefix) = prefix {
                    super::impl_config::validate_red_config_content_key("red.config", prefix)?;
                }
                self.check_config_read_privilege()?;
                // Login protection: the value in force and where it comes
                // from (`env`, `config` or `default`), not just what is
                // stored in red.config.
                if let Some(prefix) = prefix
                    .as_deref()
                    .filter(|p| *p == "auth.login" || p.starts_with("auth.login."))
                {
                    return Ok(self.show_login_settings(query, mode, prefix, as_json));
                }
                let store = self.inner.db.snapshot().store();
                let all_collections = store.list_collections();
                if !all_collections.contains(&"red.config".to_string()) {
                    if as_json {
                        return Ok(show_config_json_result(
                            query,
                            mode,
                            prefix,
                            crate::serde_json::Value::Object(crate::serde_json::Map::new()),
                        ));
                    }
                    let result = UnifiedResult::with_columns(vec!["key".into(), "value".into()]);
                    return Ok(RuntimeQueryResult {
                        query: query.to_string(),
                        mode,
                        statement: "show_config",
                        engine: "runtime-config",
                        result,
                        affected_rows: 0,
                        statement_type: "select",
                        bookmark: None,
                        notice: None,
                    });
                }
                let manager = store
                    .get_collection("red.config")
                    .ok_or_else(|| RedDBError::NotFound("red.config".to_string()))?;
                let mut latest = std::collections::BTreeMap::<String, (u64, Value, Value)>::new();
                // Sensitive namespaces (secret.*, backup.*, ai.*, …) show
                // redacted values to non-admins.
                let reveal = self.may_read_sensitive_config();
                let engine_keys = self.may_read_engine_config();
                // Under bounded disk residency a checkpointed row is on disk,
                // and `query_all` only walks the resident ones: a value set
                // before the last restart was missing from this listing while
                // the engine still applied it.
                manager
                    .try_scan_for_each(None, usize::MAX, |entity| {
                        let EntityData::Row(ref row) = entity.data else {
                            return true;
                        };
                        let Some(ref named) = row.named else {
                            return true;
                        };
                        let key_val = named.get("key").cloned().unwrap_or(Value::Null);
                        let key_str = match &key_val {
                            Value::Text(s) => s.as_ref(),
                            _ => return true,
                        };
                        let val = if !reveal
                            && super::impl_login_protection::is_sensitive_config_key(key_str)
                        {
                            Value::text(super::impl_login_protection::REDACTED_CONFIG_VALUE)
                        } else {
                            named.get("value").cloned().unwrap_or(Value::Null)
                        };
                        if key_str == super::function_catalog::REGISTRY_KEY
                            || (!engine_keys
                                && super::engine_config_keys::names_engine_objects(
                                    key_str,
                                    named.get("value"),
                                ))
                        {
                            return true;
                        }
                        if let Some(ref pfx) = prefix {
                            if !key_str.starts_with(pfx.as_str()) {
                                return true;
                            }
                        }
                        let entity_id = entity.id.raw();
                        match latest.get(key_str) {
                            Some((prev_id, _, _)) if *prev_id > entity_id => {}
                            _ => {
                                latest.insert(key_str.to_string(), (entity_id, key_val, val));
                            }
                        }
                        true
                    })
                    .map_err(RedDBError::from)?;
                if as_json {
                    let mut tree = crate::serde_json::Value::Object(crate::serde_json::Map::new());
                    for (key, (_, _, val)) in latest {
                        let relative = match prefix {
                            Some(pfx) if key == *pfx => "",
                            Some(pfx) => key
                                .strip_prefix(pfx.as_str())
                                .and_then(|tail| tail.strip_prefix('.'))
                                .unwrap_or(key.as_str()),
                            None => key.as_str(),
                        };
                        insert_config_json_path(&mut tree, relative, val.to_json());
                    }
                    return Ok(show_config_json_result(query, mode, prefix, tree));
                }
                let mut result = UnifiedResult::with_columns(vec!["key".into(), "value".into()]);
                for (_, key_val, val) in latest.into_values() {
                    let mut record = UnifiedRecord::new();
                    record.set("key", key_val);
                    record.set("value", val);
                    result.push(record);
                }
                Ok(RuntimeQueryResult {
                    query: query.to_string(),
                    mode,
                    statement: "show_config",
                    engine: "runtime-config",
                    result,
                    affected_rows: 0,
                    statement_type: "select",
                    bookmark: None,
                    notice: None,
                })
            }
            // Session-local multi-tenancy handle (Phase 2.5.3).
            //
            // SET TENANT 'id' / SET TENANT NULL / RESET TENANT — writes
            // the thread-local; SHOW TENANT returns it. Paired with the
            // CURRENT_TENANT() scalar for use in RLS policies.
            QueryExpr::SetTenant(ref value) => {
                self.check_set_tenant_privilege(value.as_deref())?;
                match value {
                    Some(id) => set_current_tenant(id.clone()),
                    None => clear_current_tenant(),
                }
                Ok(RuntimeQueryResult::ok_message(
                    query.to_string(),
                    &match value {
                        Some(id) => format!("tenant set: {id}"),
                        None => "tenant cleared".to_string(),
                    },
                    "set_tenant",
                ))
            }
            QueryExpr::ShowTenant => {
                let mut result = UnifiedResult::with_columns(vec!["tenant".into()]);
                let mut record = UnifiedRecord::new();
                record.set(
                    "tenant",
                    current_tenant().map(Value::text).unwrap_or(Value::Null),
                );
                result.push(record);
                Ok(RuntimeQueryResult {
                    query: query.to_string(),
                    mode,
                    statement: "show_tenant",
                    engine: "runtime-tenant",
                    result,
                    affected_rows: 0,
                    statement_type: "select",
                    bookmark: None,
                    notice: None,
                })
            }
            // Transaction control (Phase 2.3 PG parity).
            //
            // BEGIN allocates a real `Xid` and stores a `TxnContext` keyed by
            // the current connection's id. COMMIT/ROLLBACK release it through
            // the `SnapshotManager` so future snapshots see the correct set of
            // active/aborted transactions.
            //
            // Tuple stamping (xmin/xmax) and read-path visibility filtering
            // land in Phase 2.3.2 — this dispatch only manages the snapshot
            // registry. Statements running outside a TxnContext still behave
            // as autocommit (xid=0 → visible to every snapshot).
            QueryExpr::TransactionControl(ref ctl) => {
                use crate::storage::transaction::IsolationLevel;
                use reddb_rql::ast::TxnControl;

                // Phase 2.3 keys transactions by a thread-local connection id.
                // The stdio/gRPC paths wire a real per-connection id later;
                // for embedded use (one RedDBRuntime per process-ish caller)
                // we fall back to a deterministic placeholder.
                let conn_id = current_connection_id();

                let (kind, msg) = match ctl {
                    TxnControl::Begin(requested_isolation)
                    | TxnControl::BeginReadOnly(requested_isolation) => {
                        let read_only = matches!(ctl, TxnControl::BeginReadOnly(_));
                        if !self.inner.transaction_state.in_transaction(conn_id) {
                            if read_only {
                                self.checkpoint_memory_pressure_only()?;
                            } else {
                                self.checkpoint_before_statement_for(
                                    super::memory_admission::WritePaceScope::None,
                                )?;
                            }
                        }
                        let store = self.inner.db.snapshot().store();
                        let _publication = store.vault_publication_lock.lock();
                        if self.inner.transaction_state.in_transaction(conn_id) {
                            return Err(RedDBError::Query("transaction already active".into()));
                        }
                        let isolation = requested_isolation
                            .map(IsolationLevel::from)
                            .unwrap_or(IsolationLevel::SnapshotIsolation);
                        let xid = self
                            .inner
                            .transaction_state
                            .begin_with_access_mode(conn_id, isolation, read_only);
                        ("begin", format!("BEGIN — xid={xid} (snapshot isolation)"))
                    }
                    TxnControl::Commit => {
                        let has_vault_writes = self
                            .inner
                            .pending_vault_writes
                            .read()
                            .get(&conn_id)
                            .is_some_and(|writes| !writes.is_empty());
                        let mut committed_collections = Vec::new();
                        let has_store_writes = self
                            .inner
                            .pending_store_wal_actions
                            .read()
                            .get(&conn_id)
                            .is_some_and(|groups| {
                                for (xid, actions) in groups {
                                    if !self.snapshot_manager().is_aborted(*xid) {
                                        actions.touched_collections(&mut committed_collections);
                                    }
                                }
                                !groups.is_empty()
                            });
                        let had_writes = has_vault_writes || has_store_writes;
                        let store = self.inner.db.snapshot().store();
                        let has_graph_contracts = self.db().has_graph_rules();
                        let has_foreign_keys = self.db().has_foreign_keys(None);
                        // A COMMIT that fails undoes its updates while it holds the
                        // keys and the store lock.
                        let updated = self.topologies_of_updates(conn_id);
                        let updated: Vec<_> = updated.iter().map(|lock| lock.read()).collect();
                        let written_keys = self.lock_written_keys(conn_id);
                        let _vault_guard =
                            (has_vault_writes || has_graph_contracts || has_foreign_keys)
                                .then(|| store.vault_publication_lock.lock());
                        if has_foreign_keys && self.current_xid().is_some() {
                            if let Err(error) = self.validate_foreign_key_changes(None, &[], &[]) {
                                self.rollback_connection(conn_id)?;
                                return Err(error);
                            }
                        }
                        if has_graph_contracts && self.current_xid().is_some() {
                            if let Err(error) = self.validate_graph_contracts_at_commit() {
                                self.rollback_connection(conn_id)?;
                                return Err(error);
                            }
                        }
                        let context = self.inner.transaction_state.commit(conn_id, |ctx| {
                            let mut own_xids = std::collections::HashSet::new();
                            own_xids.insert(ctx.xid);
                            for (_, sub) in &ctx.savepoints {
                                own_xids.insert(*sub);
                            }
                            for sub in &ctx.released_sub_xids {
                                own_xids.insert(*sub);
                            }
                            // Autocommit publishes under this same fence. Keep it from
                            // conflict validation through WAL append and xid visibility.
                            // Undo takes index topology first and must run outside it.
                            let publication = store.vault_publication_lock.lock();
                            if let Err(err) = self
                                .check_table_row_write_conflicts(
                                    conn_id,
                                    &ctx.snapshot,
                                    &own_xids,
                                    ctx.isolation,
                                )
                                .and_then(|()| {
                                    self.check_key_write_conflicts(
                                        &written_keys,
                                        &ctx.snapshot,
                                        &own_xids,
                                    )
                                })
                            {
                                drop(publication);
                                let undo = self.revive_pending_versioned_updates(conn_id);
                                self.revive_pending_tombstones(conn_id);
                                self.discard_pending_kv_watch_events(conn_id);
                                self.discard_pending_queue_wakes(conn_id);
                                self.discard_pending_store_wal_actions(conn_id);
                                self.release_pending_claim_locks(conn_id);
                                undo?;
                                return Err(err);
                            }
                            if let Err(err) = self.check_queue_dedup_write_conflicts(
                                conn_id,
                                &ctx.snapshot,
                                &own_xids,
                            ) {
                                drop(publication);
                                let undo = self.revive_pending_versioned_updates(conn_id);
                                self.revive_pending_tombstones(conn_id);
                                self.discard_pending_queue_dedup(conn_id);
                                self.discard_pending_kv_watch_events(conn_id);
                                self.discard_pending_queue_wakes(conn_id);
                                self.discard_pending_store_wal_actions(conn_id);
                                self.release_pending_claim_locks(conn_id);
                                undo?;
                                return Err(err);
                            }
                            if let Err(err) = self
                                .prepare_pending_vault_writes(conn_id, ctx)
                                .and_then(|()| self.restore_pending_write_stamps(conn_id))
                            {
                                drop(publication);
                                let undo = self.revive_pending_versioned_updates(conn_id);
                                self.revive_pending_tombstones(conn_id);
                                self.discard_pending_queue_dedup(conn_id);
                                self.discard_pending_kv_watch_events(conn_id);
                                self.discard_pending_queue_wakes(conn_id);
                                self.discard_pending_store_wal_actions(conn_id);
                                self.release_pending_claim_locks(conn_id);
                                undo?;
                                return Err(err);
                            }
                            if let Err(err) = self.flush_pending_store_wal_actions(conn_id) {
                                drop(publication);
                                let undo = self.revive_pending_versioned_updates(conn_id);
                                self.revive_pending_tombstones(conn_id);
                                self.discard_pending_queue_dedup(conn_id);
                                self.discard_pending_kv_watch_events(conn_id);
                                self.discard_pending_queue_wakes(conn_id);
                                self.release_pending_claim_locks(conn_id);
                                undo?;
                                return Err(err);
                            }
                            self.note_pushed_keys(conn_id, ctx.xid);
                            #[cfg(test)]
                            self.index_store_ref().mutation_test_hook(
                                "",
                                super::index_store::MutationTestPhase::TransactionWalCommitted,
                            );
                            Ok(publication)
                        });
                        if context.is_err() {
                            self.discard_pending_vault_writes(conn_id)?;
                        }
                        let context = context?;
                        match context {
                            Some(ctx) => {
                                self.finalize_pending_vault_writes(conn_id);
                                self.finalize_pending_versioned_updates(conn_id);
                                self.finalize_pending_tombstones(conn_id);
                                self.finalize_pending_queue_dedup(conn_id);
                                self.finalize_pending_kv_watch_events(conn_id);
                                self.finalize_pending_queue_wakes(conn_id);
                                self.release_pending_claim_locks(conn_id);
                                self.publish_ready_outboxes_fast()
                                    .map_err(|error| self.stored_but_not_replicated(error))?;
                                drop(_vault_guard);
                                drop(written_keys);
                                drop(updated);
                                if had_writes {
                                    let pace_scope =
                                        if !has_vault_writes && !committed_collections.is_empty() {
                                            super::memory_admission::WritePaceScope::Collections(
                                                &committed_collections,
                                            )
                                        } else {
                                            super::memory_admission::WritePaceScope::Any
                                        };
                                    if let Err(err) = self.checkpoint_after_commit_for(pace_scope) {
                                        tracing::warn!(
                                            target: "reddb::checkpoint",
                                            %err,
                                            "post-commit pressure checkpoint failed"
                                        );
                                    }
                                }
                                ("commit", format!("COMMIT — xid={} committed", ctx.xid))
                            }
                            None => (
                                "commit",
                                "COMMIT outside transaction — no-op (autocommit)".to_string(),
                            ),
                        }
                    }
                    TxnControl::Rollback => match self.rollback_connection(conn_id)? {
                        Some(ctx) => ("rollback", format!("ROLLBACK — xid={} aborted", ctx.xid)),
                        None => (
                            "rollback",
                            "ROLLBACK outside transaction — no-op (autocommit)".to_string(),
                        ),
                    },
                    // Phase 2.3.2e: savepoints map onto sub-xids. Each
                    // SAVEPOINT allocates a fresh xid and pushes it
                    // onto the per-txn stack so subsequent writes can
                    // be selectively rolled back. RELEASE pops without
                    // aborting; ROLLBACK TO aborts the sub-xid (and
                    // any nested ones), revives their tombstones and starts
                    // the named savepoint again with a fresh sub-xid.
                    TxnControl::Savepoint(name) => {
                        match self.inner.transaction_state.savepoint(conn_id, name) {
                            Some(sub) => ("savepoint", format!("SAVEPOINT {name} — sub_xid={sub}")),
                            None => (
                                "savepoint",
                                "SAVEPOINT outside transaction — no-op".to_string(),
                            ),
                        }
                    }
                    TxnControl::ReleaseSavepoint(name) => {
                        match self
                            .inner
                            .transaction_state
                            .release_savepoint(conn_id, name)?
                        {
                            Some(released) => (
                                "release_savepoint",
                                format!("RELEASE SAVEPOINT {name} — {released} level(s)"),
                            ),
                            None => (
                                "release_savepoint",
                                "RELEASE outside transaction — no-op".to_string(),
                            ),
                        }
                    }
                    TxnControl::RollbackToSavepoint(name) => {
                        match self
                            .inner
                            .transaction_state
                            .restart_savepoint_with(conn_id, name, |rollback| {
                                self.rollback_vault_savepoint(conn_id, rollback.savepoint_xid);
                                let reverted_updates = self.revive_versioned_updates_since(
                                    conn_id,
                                    rollback.savepoint_xid,
                                );
                                let revived =
                                    self.revive_tombstones_since(conn_id, rollback.savepoint_xid);
                                self.inner.row_reservations.release(conn_id, rollback.savepoint_xid);
                                reverted_updates.map(|updates| (updates, revived))
                            })?
                        {
                            Some((rollback, (reverted_updates, revived))) => {
                                (
                                    "rollback_to_savepoint",
                                    format!(
                                        "ROLLBACK TO SAVEPOINT {name} — aborted {} sub_xid(s), reverted {reverted_updates} update(s), revived {revived} tombstone(s)",
                                        rollback.aborted_xids.len(),
                                    ),
                                )
                            }
                            None => (
                                "rollback_to_savepoint",
                                "ROLLBACK TO outside transaction — no-op".to_string(),
                            ),
                        }
                    }
                };
                Ok(RuntimeQueryResult::ok_message(
                    query.to_string(),
                    &msg,
                    kind,
                ))
            }
            // Schema + Sequence DDL (Phase 1.3 PG parity).
            //
            // Schemas are lightweight logical namespaces: a CREATE SCHEMA call
            // just registers the name in `red.config` under `schema.{name}`.
            // Table lookups still happen by collection name; clients using
            // `schema.table` qualified names collapse to collection `schema.table`.
            //
            // Sequences persist a 64-bit counter + metadata (start, increment)
            // in `red.config` under `sequence.{name}.*`. Scalar callers
            // `nextval('name')` / `currval('name')` arrive with the MVCC phase
            // once we have a proper mutating-function dispatch path; for now the
            // DDL just establishes the catalog entry so clients don't error.
            QueryExpr::CreateSchema(ref q) => {
                self.check_write(crate::runtime::write_gate::WriteKind::Ddl)?;
                let store = self.inner.db.snapshot().store();
                let key = format!("schema.{}", q.name);
                // `DROP SCHEMA` leaves an empty value.
                let stored = store.try_get_config(&key)?;
                if stored.is_some_and(|value| value != Value::Null) {
                    if q.if_not_exists {
                        return Ok(RuntimeQueryResult::ok_message(
                            query.to_string(),
                            &format!("schema {} already exists — skipped", q.name),
                            "create_schema",
                        ));
                    }
                    return Err(RedDBError::Query(format!(
                        "schema {} already exists",
                        q.name
                    )));
                }
                self.change_setting(&key, &crate::serde_json::Value::Bool(true))?;
                Ok(RuntimeQueryResult::ok_message(
                    query.to_string(),
                    &format!("schema {} created", q.name),
                    "create_schema",
                ))
            }
            QueryExpr::DropSchema(ref q) => {
                self.check_write(crate::runtime::write_gate::WriteKind::Drop)?;
                let store = self.inner.db.snapshot().store();
                let key = format!("schema.{}", q.name);
                let stored = store.try_get_config(&key)?;
                let existed = stored.is_some_and(|value| value != Value::Null);
                if !existed && !q.if_exists {
                    return Err(RedDBError::NotFound(format!(
                        "schema {} does not exist",
                        q.name
                    )));
                }
                // Remove marker from red.config via set to null.
                self.change_setting(&key, &crate::serde_json::Value::Null)?;
                let suffix = if q.cascade {
                    " (CASCADE accepted — tables untouched)"
                } else {
                    ""
                };
                Ok(RuntimeQueryResult::ok_message(
                    query.to_string(),
                    &format!("schema {} dropped{}", q.name, suffix),
                    "drop_schema",
                ))
            }
            QueryExpr::CreateSequence(ref q) => {
                self.check_write(crate::runtime::write_gate::WriteKind::Ddl)?;
                let store = self.inner.db.snapshot().store();
                let base = format!("sequence.{}", q.name);
                let start_key = format!("{base}.start");
                if store.get_config(&start_key).is_some() {
                    if q.if_not_exists {
                        return Ok(RuntimeQueryResult::ok_message(
                            query.to_string(),
                            &format!("sequence {} already exists — skipped", q.name),
                            "create_sequence",
                        ));
                    }
                    return Err(RedDBError::Query(format!(
                        "sequence {} already exists",
                        q.name
                    )));
                }
                // Persist start + increment, and set current so the first
                // nextval returns `start`.
                let initial_current = q.start - q.increment;
                self.change_setting(
                    &base,
                    &crate::json!({
                        "start": q.start as f64,
                        "increment": q.increment as f64,
                        "current": initial_current as f64
                    }),
                )?;
                Ok(RuntimeQueryResult::ok_message(
                    query.to_string(),
                    &format!(
                        "sequence {} created (start={}, increment={})",
                        q.name, q.start, q.increment
                    ),
                    "create_sequence",
                ))
            }
            QueryExpr::DropSequence(ref q) => {
                self.check_write(crate::runtime::write_gate::WriteKind::Drop)?;
                let store = self.inner.db.snapshot().store();
                let base = format!("sequence.{}", q.name);
                let existed = store.get_config(&format!("{base}.start")).is_some();
                if !existed && !q.if_exists {
                    return Err(RedDBError::NotFound(format!(
                        "sequence {} does not exist",
                        q.name
                    )));
                }
                for k in ["start", "increment", "current"] {
                    self.change_setting(&format!("{base}.{k}"), &crate::serde_json::Value::Null)?;
                }
                Ok(RuntimeQueryResult::ok_message(
                    query.to_string(),
                    &format!("sequence {} dropped", q.name),
                    "drop_sequence",
                ))
            }
            // Views — CREATE [MATERIALIZED] VIEW (Phase 2.1 PG parity).
            //
            // The view definition is stored in-memory on RuntimeInner, and on
            // disk for the next start. SELECTs that reference the view name will substitute
            // the stored `QueryExpr` via `resolve_view_reference` during
            // planning (same entry point used by table-name resolution).
            //
            // Materialized views additionally allocate a slot in
            // `MaterializedViewCache`; a REFRESH repopulates that slot.
            QueryExpr::CreateView(ref q) => {
                self.check_write(crate::runtime::write_gate::WriteKind::Ddl)?;
                let owner = if q.materialized {
                    self.materialized_view_owner()?
                } else {
                    None
                };
                let redefines = match self.inner.views.read().get(&q.name) {
                    Some(view) => {
                        q.or_replace && !super::masking_writes::same_body(&view.query, &q.query)
                    }
                    None => true,
                };
                if redefines {
                    self.check_masked_source_stays(&q.name)?;
                }
                let store = self.inner.db.snapshot().store();
                // Only one definition changes at a time, on disk and in memory.
                // The view may replace one with rows: the locks of their
                // table come before the store lock.
                let define = || -> RedDBResult<Option<Vec<String>>> {
                    let mut views = self.inner.views.write();
                    if views.contains_key(&q.name) && !q.or_replace {
                        if q.if_not_exists {
                            return Ok(None);
                        }
                        return Err(RedDBError::Query(format!("view {} already exists", q.name)));
                    }
                    if !q.materialized && !views.contains_key(&q.name) {
                        self.refuse_taken_view_name(&q.name)?;
                    }
                    nesting::check_new_view(q, &views).map_err(RedDBError::Query)?;
                    let dependencies = if q.materialized {
                        collect_table_refs(&q.query)
                    } else {
                        Vec::new()
                    };
                    if q.materialized {
                        self.prepare_materialized_view_backing(&q.name, query, owner.as_ref())?;
                        // Issue #593 slice 9a — persist the descriptor to
                        // the system catalog so the definition survives a
                        // restart. Upsert semantics (delete-then-insert by
                        // name) keep the catalog free of duplicate rows
                        // across `CREATE OR REPLACE` churn.
                        //
                        // Under the lock, with the insertion below: a refresh
                        // must not pair one definition with the owner of another.
                        let descriptor =
                            crate::runtime::continuous_materialized_view::MaterializedViewDescriptor {
                                name: q.name.clone(),
                                source_sql: query.to_string(),
                                source_collections: dependencies.clone(),
                                refresh_every_ms: q.refresh_every_ms,
                                retention_duration_ms: q.retention_duration_ms,
                                owner,
                            };
                        crate::runtime::continuous_materialized_view::persist_descriptor(
                            store.as_ref(),
                            &descriptor,
                        )?;
                        views.insert(q.name.clone(), Arc::new(q.clone()));
                        drop(views);
                        // It may have replaced a regular view.
                        self.forget_saved_view(&q.name)?;
                    } else {
                        drop(views);
                        self.define_view(q, query)?;
                    }
                    Ok(Some(dependencies))
                };
                let Some(dependencies) = self.with_locks_of(&q.name, define)? else {
                    return Ok(RuntimeQueryResult::ok_message(
                        query.to_string(),
                        &format!("view {} already exists — skipped", q.name),
                        "create_view",
                    ));
                };

                // Materialized view: register cache slot (data is empty until REFRESH).
                if q.materialized {
                    use crate::storage::cache::result::{MaterializedViewDef, RefreshPolicy};
                    let refresh = match q.refresh_every_ms {
                        Some(ms) => RefreshPolicy::Periodic(std::time::Duration::from_millis(ms)),
                        None => RefreshPolicy::Manual,
                    };
                    let def = MaterializedViewDef {
                        name: q.name.clone(),
                        query: format!("<parsed view {}>", q.name),
                        dependencies,
                        refresh,
                        retention_duration_ms: q.retention_duration_ms,
                    };
                    self.inner.materialized_views.write().register(def);

                    // Issue #594 slice 9b — provision a Table-shaped
                    // backing collection named after the view. The
                    // rewriter skips materialized views (see
                    // `rewrite_view_refs_inner`) so `SELECT FROM v`
                    // resolves to this collection directly. Empty
                    // until REFRESH wires through it in 9c.
                    self.ensure_materialized_view_backing(&q.name)?;
                    self.definition_changed(&q.name);
                }
                // Plan cache may have cached a plan that didn't know about this
                // view — invalidate so future references pick up the new binding.
                // Result cache gets flushed too: OR REPLACE must not serve a
                // prior execution of the obsolete body.
                self.invalidate_plan_cache();
                self.invalidate_result_cache();

                Ok(RuntimeQueryResult::ok_message(
                    query.to_string(),
                    &format!(
                        "{}view {} created",
                        if q.materialized { "materialized " } else { "" },
                        q.name
                    ),
                    "create_view",
                ))
            }
            QueryExpr::DropView(ref q) => {
                self.check_write(crate::runtime::write_gate::WriteKind::Drop)?;
                // Its rows go too: the locks of their table come before the
                // store lock.
                let existed = self.with_locks_of(&q.name, || -> RedDBResult<bool> {
                    let saved = self.forget_saved_view(&q.name)?;
                    let existed = self.inner.views.write().remove(&q.name).is_some() || saved;
                    if q.materialized || existed {
                        // Nothing happens here for a view without rows.
                        self.forget_materialized_view(&q.name)?;
                    }
                    Ok(existed)
                })?;
                // Drop any plan / result cache entries that baked the
                // view body into their QueryExpr.
                self.invalidate_plan_cache();
                self.invalidate_result_cache();
                if !existed && !q.if_exists {
                    return Err(RedDBError::NotFound(format!(
                        "view {} does not exist",
                        q.name
                    )));
                }
                self.invalidate_plan_cache();
                Ok(RuntimeQueryResult::ok_message(
                    query.to_string(),
                    &format!("view {} dropped", q.name),
                    "drop_view",
                ))
            }
            QueryExpr::RefreshMaterializedView(ref q) => {
                self.check_write(crate::runtime::write_gate::WriteKind::Maintenance)?;
                // Look up the view definition, execute its underlying query,
                // and stash the serialized result in the materialised cache.
                let (view, owner) = self.materialized_view_to_refresh(&q.name)?;
                let view = match view {
                    Some(v) => v,
                    None => {
                        return Err(RedDBError::NotFound(format!(
                            "view {} does not exist",
                            q.name
                        )))
                    }
                };
                if !view.materialized {
                    return Err(RedDBError::Query(format!(
                        "view {} is not materialized — REFRESH requires \
                         CREATE MATERIALIZED VIEW",
                        q.name
                    )));
                }
                let started = std::time::Instant::now();
                let now_ms = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map(|d| d.as_millis() as u64)
                    .unwrap_or(0);
                if !self.holds_rows_of_a_view(&q.name)? {
                    let msg = super::impl_materialized_view::rows_of_a_table(&q.name);
                    self.inner
                        .materialized_views
                        .write()
                        .record_refresh_failure(&q.name, msg.clone(), 0, now_ms);
                    return Err(RedDBError::Query(msg));
                }
                // `DROP TABLE` removes it, and without its contract the rows
                // of this refresh would stop the next one.
                self.restore_backing_of_a_view(&q.name, &view)?;
                // Execute the underlying query fresh.
                match self.run_materialized_view_body(&q.name, &view.query, owner) {
                    Ok(inner_result) => {
                        // Issue #595 slice 9c — atomically replace the
                        // backing collection's contents under a single
                        // WAL group. Concurrent SELECT from the view
                        // sees either the prior or new contents, never
                        // partial. A crash before the WAL commit lands
                        // leaves the prior contents intact on recovery.
                        let entities =
                            view_records_to_entities(&q.name, &inner_result.result.records);
                        let row_count = entities.len() as u64;
                        let store = self.inner.db.snapshot().store();
                        // The rows belong to the definition that produced
                        // them, not to one that replaced it meanwhile. `CREATE`
                        // and `DROP VIEW` take the locks in this order too.
                        let publication = store.vault_publication_lock.lock();
                        let views = self.inner.views.read();
                        let definition = match self.primary_replication() {
                            Some(_) => super::continuous_materialized_view::load(&store, &q.name)?,
                            None => None,
                        };
                        let refreshed = if views
                            .get(&q.name)
                            .is_some_and(|current| Arc::ptr_eq(current, &view))
                        {
                            store
                                .refresh_collection(&q.name, entities)
                                .map_err(|error| error.to_string())
                        } else {
                            Err("the view was replaced or dropped during the refresh".to_string())
                        };
                        drop(views);
                        drop(publication);
                        let serialized_records = match refreshed {
                            Ok(records) => records,
                            Err(msg) => {
                                let duration_ms = started.elapsed().as_millis() as u64;
                                self.inner
                                    .materialized_views
                                    .write()
                                    .record_refresh_failure(
                                        &q.name,
                                        msg.clone(),
                                        duration_ms,
                                        now_ms,
                                    );
                                return Err(RedDBError::Internal(format!(
                                    "REFRESH MATERIALIZED VIEW {}: {msg}",
                                    q.name
                                )));
                            }
                        };

                        // Issue #596 slice 9d — emit a Refresh
                        // ChangeRecord into the logical-WAL spool so
                        // replicas deterministically replay the same
                        // backing-collection contents via
                        // `LogicalChangeApplier::apply_record`.
                        if self.primary_replication().is_some() {
                            let lsn = self.inner.cdc.emit(
                                crate::replication::cdc::ChangeOperation::Refresh,
                                &q.name,
                                0,
                                "refresh",
                            );
                            self.invalidate_result_cache_for_table(&q.name);
                            let timestamp = std::time::SystemTime::now()
                                .duration_since(std::time::UNIX_EPOCH)
                                .unwrap_or_default()
                                .as_millis() as u64;
                            let mut record = ChangeRecord::for_refresh(
                                lsn,
                                timestamp,
                                q.name.clone(),
                                serialized_records,
                            )
                            .with_term(self.current_replication_term());
                            // The replica has to know which definition these
                            // rows came from, and whose they are.
                            record.metadata =
                                definition.map(|view| ::serde_json::json!({ "view": view }));
                            self.stage_or_publish_logical_record(record)?;
                        }

                        let duration_ms = started.elapsed().as_millis() as u64;
                        let serialized = format!("{:?}", inner_result.result);
                        self.inner
                            .materialized_views
                            .write()
                            .record_refresh_success(
                                &q.name,
                                serialized.into_bytes(),
                                row_count,
                                duration_ms,
                                now_ms,
                            );
                        // SELECT FROM v now reads through the rewriter
                        // skip into the backing collection — drop the
                        // result cache so prior empty-backing reads
                        // don't shadow the new contents.
                        self.invalidate_result_cache();
                        Ok(RuntimeQueryResult::ok_message(
                            query.to_string(),
                            &format!("materialized view {} refreshed", q.name),
                            "refresh_materialized_view",
                        ))
                    }
                    Err(err) => {
                        let duration_ms = started.elapsed().as_millis() as u64;
                        let msg = err.to_string();
                        self.inner
                            .materialized_views
                            .write()
                            .record_refresh_failure(&q.name, msg.clone(), duration_ms, now_ms);
                        Err(err)
                    }
                }
            }
            // Row-level security DDL publishes the durable definition before
            // replacing or removing the runtime predicate.
            QueryExpr::CreatePolicy(ref q) => {
                if q.name.eq_ignore_ascii_case("__tenant_iso") {
                    return Err(RedDBError::Query("reserved tenant policy name".into()));
                }
                if let Some(refusal) = super::text_comparison::refuse_policy(&self.db(), q, true) {
                    return Err(refusal);
                }
                let _answers = self.forget_answers_after();
                self.store_rls_policy(q)?;
                // Issue #120 — surface policy names in the
                // schema-vocabulary so AskPipeline (#121) can resolve
                // a policy reference back to its table.
                self.schema_vocabulary_apply(
                    crate::runtime::schema_vocabulary::DdlEvent::CreatePolicy {
                        collection: q.table.clone(),
                        policy: q.name.clone(),
                    },
                );
                Ok(RuntimeQueryResult::ok_message(
                    query.to_string(),
                    &format!("policy {} on {} created", q.name, q.table),
                    "create_policy",
                ))
            }
            QueryExpr::DropPolicy(ref q) => {
                if q.name.eq_ignore_ascii_case("__tenant_iso") {
                    return Err(RedDBError::Query("reserved tenant policy name".into()));
                }
                let _answers = self.forget_answers_after();
                let removed = self.remove_rls_policy(&q.table, &q.name)?;
                if !removed && !q.if_exists {
                    return Err(RedDBError::NotFound(format!(
                        "policy {} on {} does not exist",
                        q.name, q.table
                    )));
                }
                // Issue #120 — keep the schema-vocabulary policy
                // entry in sync.
                self.schema_vocabulary_apply(
                    crate::runtime::schema_vocabulary::DdlEvent::DropPolicy {
                        collection: q.table.clone(),
                        policy: q.name.clone(),
                    },
                );
                Ok(RuntimeQueryResult::ok_message(
                    query.to_string(),
                    &format!("policy {} on {} dropped", q.name, q.table),
                    "drop_policy",
                ))
            }
            // Foreign Data Wrappers (Phase 3.2 PG parity).
            //
            // CREATE SERVER / CREATE FOREIGN TABLE register into the shared
            // `ForeignTableRegistry`. The read path consults that registry
            // before dispatching a SELECT — when the table name matches a
            // registered foreign table, we forward the scan to the wrapper
            // and skip the normal collection lookup.
            //
            // Phase 3.2 is in-memory only; persistence across restarts is a
            // 3.2.2 follow-up that mirrors the view registry pattern.
            QueryExpr::CreateServer(ref q) => {
                use crate::storage::fdw::FdwOptions;
                let registry = Arc::clone(&self.inner.foreign_tables);
                if registry.server(&q.name).is_some() {
                    if q.if_not_exists {
                        return Ok(RuntimeQueryResult::ok_message(
                            query.to_string(),
                            &format!("server {} already exists — skipped", q.name),
                            "create_server",
                        ));
                    }
                    return Err(RedDBError::Query(format!(
                        "server {} already exists",
                        q.name
                    )));
                }
                let mut opts = FdwOptions::new();
                for (k, v) in &q.options {
                    opts.values.insert(k.clone(), v.clone());
                }
                registry
                    .create_server(&q.name, &q.wrapper, opts)
                    .map_err(RedDBError::from)?;
                Ok(RuntimeQueryResult::ok_message(
                    query.to_string(),
                    &format!("server {} created (wrapper {})", q.name, q.wrapper),
                    "create_server",
                ))
            }
            QueryExpr::DropServer(ref q) => {
                let existed = self.inner.foreign_tables.drop_server(&q.name);
                if !existed && !q.if_exists {
                    return Err(RedDBError::NotFound(format!(
                        "server {} does not exist",
                        q.name
                    )));
                }
                Ok(RuntimeQueryResult::ok_message(
                    query.to_string(),
                    &format!(
                        "server {} dropped{}",
                        q.name,
                        if q.cascade { " (cascade)" } else { "" }
                    ),
                    "drop_server",
                ))
            }
            QueryExpr::CreateForeignTable(ref q) => {
                use crate::storage::fdw::{FdwOptions, ForeignColumn, ForeignTable};
                let registry = Arc::clone(&self.inner.foreign_tables);
                if registry.foreign_table(&q.name).is_some() {
                    if q.if_not_exists {
                        return Ok(RuntimeQueryResult::ok_message(
                            query.to_string(),
                            &format!("foreign table {} already exists — skipped", q.name),
                            "create_foreign_table",
                        ));
                    }
                    return Err(RedDBError::Query(format!(
                        "foreign table {} already exists",
                        q.name
                    )));
                }
                let mut opts = FdwOptions::new();
                for (k, v) in &q.options {
                    opts.values.insert(k.clone(), v.clone());
                }
                let columns: Vec<ForeignColumn> = q
                    .columns
                    .iter()
                    .map(|c| ForeignColumn {
                        name: c.name.clone(),
                        data_type: c.data_type.clone(),
                        not_null: c.not_null,
                    })
                    .collect();
                registry
                    .create_foreign_table(ForeignTable {
                        name: q.name.clone(),
                        server_name: q.server.clone(),
                        columns,
                        options: opts,
                    })
                    .map_err(RedDBError::from)?;
                self.invalidate_plan_cache();
                Ok(RuntimeQueryResult::ok_message(
                    query.to_string(),
                    &format!("foreign table {} created (server {})", q.name, q.server),
                    "create_foreign_table",
                ))
            }
            QueryExpr::DropForeignTable(ref q) => {
                let existed = self.inner.foreign_tables.drop_foreign_table(&q.name);
                if !existed && !q.if_exists {
                    return Err(RedDBError::NotFound(format!(
                        "foreign table {} does not exist",
                        q.name
                    )));
                }
                self.invalidate_plan_cache();
                Ok(RuntimeQueryResult::ok_message(
                    query.to_string(),
                    &format!("foreign table {} dropped", q.name),
                    "drop_foreign_table",
                ))
            }
            QueryExpr::CopyFrom(ref copy) => {
                self.check_copy_from_privilege(&copy.table)?;
                confine_copy_from_path(&copy.path)?;
                self.execute_copy_from(query, copy)
            }
            // Maintenance commands (Phase 1.2 PG parity).
            //
            // - VACUUM [FULL] [table]: refreshes planner stats for the target
            //   collection(s) and — when FULL — triggers a full pager persist
            //   (flushes dirty pages + fsync). Also invalidates the result cache
            //   so subsequent reads re-execute against the freshly compacted
            //   storage. RedDB's segment/btree GC runs continuously via the
            //   background lifecycle; explicit space reclamation for sealed
            //   segments arrives with Phase 2.3 (MVCC + dead-tuple reclamation).
            // - ANALYZE [table]: reruns `analyze_collection` +
            //   `persist_table_stats` via `refresh_table_planner_stats` so the
            //   planner has fresh histograms, distinct estimates, null counts.
            //
            // Both commands accept an optional target; omitting the target
            // iterates every collection in the store.
            QueryExpr::MaintenanceCommand(ref cmd) => {
                use reddb_rql::ast::MaintenanceCommand as Mc;
                let store = self.inner.db.snapshot().store();
                let (kind, msg) = match cmd {
                    Mc::Analyze { target } => {
                        let targets: Vec<String> = match target {
                            Some(t) => vec![t.clone()],
                            None => store.list_collections(),
                        };
                        for t in &targets {
                            self.refresh_table_planner_stats(t);
                        }
                        (
                            "analyze",
                            format!("ANALYZE refreshed stats for {} table(s)", targets.len()),
                        )
                    }
                    Mc::Vacuum { target, full } => {
                        let targets: Vec<String> = match target {
                            Some(t) => vec![t.clone()],
                            None => store.list_collections(),
                        };
                        let mut vacuum_stats =
                            crate::storage::unified::store::MvccVacuumStats::default();
                        // Segments that a running query reads keep their deleted rows.
                        let mut segments_left = 0;
                        for t in &targets {
                            let cutoff_xid = self.mvcc_vacuum_cutoff_xid_for(t)?;
                            let stats = if *full && store.pager().is_some() {
                                store.vacuum_mvcc_history_for_full_compaction(t, cutoff_xid)
                            } else {
                                store.vacuum_mvcc_history(t, cutoff_xid)
                            }
                            .map_err(|e| {
                                RedDBError::Internal(format!(
                                    "VACUUM MVCC history failed for {t}: {e}"
                                ))
                            })?;
                            // Compact tombstones in place (preserving
                            // checkpoint_dirty for the paged VACUUM FULL
                            // pass below) so runtime index rebuild and
                            // planner stats scan only live contiguous rows.
                            // An earlier VACUUM can have left some behind.
                            if let Some(mgr) = store.get_collection(t) {
                                if stats.reclaimed_versions > 0 || mgr.has_deleted_rows() {
                                    segments_left += mgr.compact_resident_tombstones(false);
                                }
                            }
                            if stats.reclaimed_versions > 0 {
                                self.rebuild_runtime_indexes_for_table(t)?;
                            }
                            vacuum_stats.add(&stats);
                        }
                        // The cutoff protects snapshots, not physical references.
                        // Aborted inserts can remain in this or another collection;
                        // forgetting their outcome would make them visible again.
                        // Stats refresh covers every target (same as ANALYZE),
                        // batched into a single WAL commit instead of one commit
                        // per column stat row.
                        let _ = store.with_batched_config_seed(|| {
                            for t in &targets {
                                self.refresh_table_planner_stats(t);
                            }
                        });
                        // FULL forces durable compaction and physical file shrink:
                        // paged stores run 2-pass shadow-page compaction + tail
                        // truncation; embedded single-file stores flush a fresh
                        // compact RER3 snapshot via `checkpoint()`; in-memory
                        // stores succeed cleanly after reclaiming MVCC versions.
                        let (persisted, reclaimed_pages) = if *full {
                            // The passes below visit every segment again.
                            segments_left = 0;
                            if store.pager().is_some() {
                                match store.vacuum_full_compact(target.as_deref()) {
                                    Ok(pages) => {
                                        for t in &targets {
                                            if let Some(mgr) = store.get_collection(t) {
                                                segments_left +=
                                                    mgr.compact_resident_tombstones(true);
                                            }
                                        }
                                        (true, pages)
                                    }
                                    Err(e) => {
                                        return Err(RedDBError::Internal(format!(
                                            "VACUUM FULL persist failed: {e:?}"
                                        )));
                                    }
                                }
                            } else if self.inner.db.snapshot().path().is_some() {
                                for t in &targets {
                                    if let Some(mgr) = store.get_collection(t) {
                                        segments_left += mgr.compact_resident_tombstones(true);
                                    }
                                }
                                if !self.inner.db.snapshot().compact_embedded_snapshot()? {
                                    self.checkpoint()?;
                                }
                                (true, 0)
                            } else {
                                for t in &targets {
                                    if let Some(mgr) = store.get_collection(t) {
                                        segments_left += mgr.compact_resident_tombstones(true);
                                    }
                                }
                                (false, 0)
                            }
                        } else {
                            (false, 0)
                        };
                        // Result cache depended on pre-vacuum state.
                        self.invalidate_result_cache();
                        let disk_suffix = if persisted {
                            if reclaimed_pages > 0 {
                                format!(
                                    " (pages flushed to disk, reclaimed_pages={reclaimed_pages})"
                                )
                            } else {
                                " (pages flushed to disk)".to_string()
                            }
                        } else {
                            String::new()
                        };
                        let left_suffix = if segments_left > 0 {
                            tracing::warn!(
                                segments = segments_left,
                                "VACUUM kept deleted rows because running queries read their segments: run it again after them"
                            );
                            format!(
                                "; {segments_left} segment(s) keep deleted rows because running queries read them, run VACUUM again after them"
                            )
                        } else {
                            String::new()
                        };
                        (
                            "vacuum",
                            format!(
                                "VACUUM{} processed {} table(s): scanned_versions={}, retained_versions={}, reclaimed_versions={}, retained_history_versions={}, reclaimed_history_versions={}, retained_tombstones={}, reclaimed_tombstones={}{}{}",
                                if *full { " FULL" } else { "" },
                                targets.len(),
                                vacuum_stats.scanned_versions,
                                vacuum_stats.retained_versions,
                                vacuum_stats.reclaimed_versions,
                                vacuum_stats.retained_history_versions,
                                vacuum_stats.reclaimed_history_versions,
                                vacuum_stats.retained_tombstones,
                                vacuum_stats.reclaimed_tombstones,
                                disk_suffix,
                                left_suffix
                            ),
                        )
                    }
                };
                Ok(RuntimeQueryResult::ok_message(
                    query.to_string(),
                    &msg,
                    kind,
                ))
            }
            // GRANT / REVOKE / ALTER USER (RBAC milestone).
            //
            // These hit the AuthStore directly. The statement frame /
            // privilege gate has already decided whether the caller may
            // even run the statement; here we just translate the AST into
            // AuthStore calls.
            QueryExpr::Grant(ref g) => self.execute_grant_statement(query, g),
            QueryExpr::Revoke(ref r) => self.execute_revoke_statement(query, r),
            QueryExpr::AlterUser(ref a) => self.execute_alter_user_statement(query, a),
            QueryExpr::CreateUser(ref u) => self.execute_create_user_statement(query, u),
            QueryExpr::CreateIamPolicy { ref id, ref json } => {
                self.execute_create_iam_policy(query, id, json)
            }
            QueryExpr::DropIamPolicy { ref id } => self.execute_drop_iam_policy(query, id),
            QueryExpr::AttachPolicy {
                ref policy_id,
                ref principal,
            } => self.execute_attach_policy(query, policy_id, principal),
            QueryExpr::DetachPolicy {
                ref policy_id,
                ref principal,
            } => self.execute_detach_policy(query, policy_id, principal),
            QueryExpr::ShowPolicies { ref filter } => {
                self.execute_show_policies(query, filter.as_ref())
            }
            QueryExpr::ShowEffectivePermissions {
                ref user,
                ref resource,
            } => self.execute_show_effective_permissions(query, user, resource.as_ref()),
            QueryExpr::SimulatePolicy {
                ref user,
                ref action,
                ref resource,
            } => self.execute_simulate_policy(query, user, action, resource),
            QueryExpr::LintPolicy { ref source } => self.execute_lint_policy(query, source),
            QueryExpr::MigratePolicyMode {
                ref target,
                dry_run,
            } => self.execute_migrate_policy_mode(query, target, dry_run),
            QueryExpr::CreateMigration(ref q) => self.execute_create_migration(query, q),
            QueryExpr::ApplyMigration(ref q) => self.execute_apply_migration(query, q),
            QueryExpr::RollbackMigration(ref q) => self.execute_rollback_migration(query, q),
            QueryExpr::ExplainMigration(ref q) => self.execute_explain_migration(query, q),
            QueryExpr::Explain(ref explain) => {
                let inner_sql = strip_explain_prefix(query).unwrap_or(query);
                let inner_mode = detect_mode(inner_sql);
                let explained = self.explain_query_expr(
                    inner_sql,
                    inner_mode,
                    explain.inner.as_ref().clone(),
                    Vec::new(),
                )?;
                self.explain_as_rows_from_explain(query, explained)
            }
            _ => Err(RedDBError::Query(
                "unsupported command in runtime dispatcher".to_string(),
            )),
        };
        if changes_accounts {
            if let (Ok(result), Some(store)) = (&mut query_result, self.auth_store()) {
                result.notice = crate::auth::unsaved_accounts::unsaved_change_warning(&store)
                    .map(str::to_string);
            }
        }

        if _query_budget.is_some() {
            super::query_budget::charge(0)?;
        }
        if !control_event_specs.is_empty() {
            let (outcome, reason) = match &query_result {
                Ok(_) => (crate::runtime::control_events::Outcome::Allowed, None),
                Err(err) => (control_event_outcome_for_error(err), Some(err.to_string())),
            };
            for spec in &control_event_specs {
                self.emit_control_event(
                    spec.kind,
                    outcome,
                    spec.action,
                    spec.resource.clone(),
                    reason.clone(),
                    spec.fields.clone(),
                )?;
            }
        }

        if let (Some(plan), Ok(result)) = (&query_audit_plan, &query_result) {
            self.emit_query_audit(
                query,
                plan,
                query_audit_started.elapsed().as_millis() as u64,
                result,
            );
        }

        // Cache SELECT results for 30s.
        // Skip: pre-serialized JSON (large clone), and result sets > 5 rows.
        // Large multi-row results (range scans, filtered scans) are rarely
        // repeated with the same literal values so the cache hit rate is near
        // zero while the clone cost (100 records × ~16 fields each) is high.
        // Aggregations (1 row) and point lookups (1 row) still benefit.
        if let Ok(ref result) = query_result {
            frame.write_result_cache_for_query(
                self,
                result,
                result_cache_scopes,
                result_cache_range,
            );
        }

        query_result
    }

    /// Execute a pre-parsed `QueryExpr` that has no accompanying SQL text,
    /// bypassing SQL parsing and the plan cache.
    ///
    /// Prefer [`Self::execute_prepared_query`] or
    /// [`Self::execute_query_with_params`]: they carry the statement text, so
    /// the frame's snapshot (including `AS OF`), coarse privilege class, lock
    /// intent, and result-cache key all describe the statement that actually
    /// runs. This entry exists for the nested in-statement callers — the CTE
    /// prelude, materialized-view refresh, and the inline graph TVF — which
    /// hold an expression the outer statement already parsed.
    ///
    /// Cost: this is no longer a "zero overhead" path. It builds and installs
    /// a full `StatementExecutionFrame` (tenant / config / secret / KV guards
    /// plus an MVCC snapshot), which is what buys it the same snapshot
    /// isolation as textual SQL. Nested calls inherit the enclosing
    /// statement's snapshot rather than minting a new one, and the frame opts
    /// out of the result cache because there is no stable text key.
    ///
    /// Keeps secret SELECT results masked, identical to `execute_query`.
    pub fn execute_query_expr(&self, expr: QueryExpr) -> RedDBResult<RuntimeQueryResult> {
        let frame = super::statement_frame::StatementExecutionFrame::build(
            self,
            super::statement_frame::StatementIdentity::Expr(&expr),
        )?;
        let _frame_guards = frame.install(self);
        // View rewrite (Phase 2.1): substitute any `QueryExpr::Table(tq)`
        // whose `tq.table` matches a registered view with the view's
        // underlying query. Safe to call even when no views are registered.
        let expr = self.rewrite_view_refs(expr)?;

        self.validate_model_operations_before_auth(&expr)?;
        // Granular RBAC privilege check. Runs before dispatch so a
        // denied caller never reaches storage. Fail-closed: any error
        // resolving the action / resource produces PermissionDenied.
        if let Err(err) = self.check_query_privilege(&expr) {
            return Err(RedDBError::Query(format!("permission denied: {err}")));
        }

        frame.release_snapshot_for_maintenance(&expr);
        let statement = query_expr_name(&expr);
        let mode = detect_mode(statement);
        let query_str = statement;

        self.dispatch_expr(expr, query_str, mode)
    }

    pub(super) fn validate_model_operations_before_auth(
        &self,
        expr: &QueryExpr,
    ) -> RedDBResult<()> {
        // Transaction control and SQL reads share the existing transaction
        // snapshot. Require a write transaction for other runtime operations.
        if !matches!(
            expr,
            QueryExpr::Table(_)
                | QueryExpr::Join(_)
                | QueryExpr::TransactionControl(_)
                | QueryExpr::Explain(_)
                | QueryExpr::ExplainAlter(_)
        ) {
            self.check_transaction_write()?;
        }
        self.validate_vault_table_access(expr)?;
        use crate::catalog::CollectionModel;
        use crate::runtime::ddl::polymorphic_resolver;
        use reddb_rql::ast::KvCommand;

        let system_schema_target = match expr {
            QueryExpr::DropTable(q) => Some(q.name.as_str()),
            QueryExpr::DropGraph(q) => Some(q.name.as_str()),
            QueryExpr::DropVector(q) => Some(q.name.as_str()),
            QueryExpr::DropDocument(q) => Some(q.name.as_str()),
            QueryExpr::DropKv(q) => Some(q.name.as_str()),
            QueryExpr::DropCollection(q) => Some(q.name.as_str()),
            QueryExpr::Truncate(q) => Some(q.name.as_str()),
            _ => None,
        };
        if system_schema_target.is_some_and(crate::runtime::impl_ddl::is_system_schema_name) {
            return Err(RedDBError::Query("system schema is read-only".to_string()));
        }

        let expected = match expr {
            QueryExpr::DropTable(q) => Some((q.name.as_str(), CollectionModel::TABLE)),
            QueryExpr::DropGraph(q) => Some((q.name.as_str(), CollectionModel::GRAPH)),
            QueryExpr::DropVector(q) => Some((q.name.as_str(), CollectionModel::Vector)),
            QueryExpr::DropDocument(q) => Some((q.name.as_str(), CollectionModel::Document)),
            QueryExpr::DropKv(q) => Some((q.name.as_str(), q.model)),
            QueryExpr::DropCollection(q) => q.model.map(|model| (q.name.as_str(), model)),
            QueryExpr::Truncate(q) => q.model.map(|model| (q.name.as_str(), model)),
            QueryExpr::KvCommand(cmd) => {
                let (collection, model) = match cmd {
                    KvCommand::Put {
                        collection, model, ..
                    }
                    | KvCommand::Get {
                        collection, model, ..
                    }
                    | KvCommand::Incr {
                        collection, model, ..
                    }
                    | KvCommand::Cas {
                        collection, model, ..
                    }
                    | KvCommand::List {
                        collection, model, ..
                    }
                    | KvCommand::Delete {
                        collection, model, ..
                    } => (collection.as_str(), *model),
                    KvCommand::Rotate { collection, .. }
                    | KvCommand::History { collection, .. }
                    | KvCommand::Purge { collection, .. } => {
                        (collection.as_str(), CollectionModel::VAULT)
                    }
                    KvCommand::InvalidateTags { collection, .. } => {
                        (collection.as_str(), CollectionModel::KV)
                    }
                    KvCommand::Watch {
                        collection, model, ..
                    } => (collection.as_str(), *model),
                    KvCommand::Reveal { collection, .. } => {
                        (collection.as_str(), CollectionModel::VAULT)
                    }
                };
                Some((collection, model))
            }
            QueryExpr::ConfigCommand(cmd) => {
                self.validate_config_command_before_auth(cmd)?;
                None
            }
            _ => None,
        };

        let Some((name, expected_model)) = expected else {
            return Ok(());
        };
        // Declared models are authoritative in the catalog snapshot. Resolve
        // just this contract instead of observing every row in every collection
        // for a point command. Keep the snapshot fallback for undeclared legacy
        // collections and orphaned contracts, preserving their inference rules.
        if let Some(contract) = self.inner.db.snapshot().collection_contract_arc(name) {
            if self
                .inner
                .db
                .snapshot()
                .store()
                .get_collection(name)
                .is_some()
            {
                return polymorphic_resolver::ensure_model_match(
                    expected_model,
                    contract.declared_model,
                );
            }
        }
        let Some(mut actual_model) = self.inner.db.snapshot().collection_model(name) else {
            return Ok(());
        };
        if actual_model != expected_model {
            // Another client may just be creating it, with the store lock.
            let store = self.inner.db.snapshot().store();
            let _created = (!publication_fence::held_by_current_thread())
                .then(|| store.vault_publication_lock.lock());
            if let Some(contract) = self.inner.db.snapshot().collection_contract_arc(name) {
                actual_model = contract.declared_model;
            }
        }
        polymorphic_resolver::ensure_model_match(expected_model, actual_model)
    }

    /// Whether any statement can still grow by a view it names.
    pub fn has_views(&self) -> bool {
        let views = self.inner.views.read();
        views.values().any(|view| !view.materialized)
    }

    /// Walk a `QueryExpr` and replace `QueryExpr::Table(tq)` nodes whose
    /// `tq.table` matches a registered view name with the view's stored
    /// body. Recurses through joins so `SELECT ... FROM t JOIN myview ...`
    /// resolves correctly. Pure operation — no side effects.
    ///
    /// Every statement passes here before its rights are checked, so this is
    /// also where a write gets the declared names of its keyword columns.
    pub(super) fn rewrite_view_refs(&self, expr: QueryExpr) -> RedDBResult<QueryExpr> {
        let expr = self.resolve_keyword_columns(expr);
        self.refuse_lifetime_fields(&expr)?;
        let views = self.inner.views.read();
        // Fast path: no views registered → return original expression.
        if views.is_empty() {
            return Ok(expr);
        }
        // Under the same lock as the rewrite: a view replaced in between could
        // make it endless.
        nesting::check_views(&expr, &views).map_err(RedDBError::Query)?;
        Ok(self.rewrite_view_refs_inner(&views, expr))
    }

    /// `join` is `statement` or a join inside it.
    fn replace_views_in_join(
        &self,
        views: &nesting::Views,
        join: &mut reddb_rql::ast::JoinQuery,
        statement: &QueryExpr,
    ) {
        for side in [&mut join.left, &mut join.right] {
            let body = match side.as_mut() {
                QueryExpr::Join(inner) => {
                    self.replace_views_in_join(views, inner, statement);
                    continue;
                }
                QueryExpr::Table(table)
                    if matches!(table.source, None | Some(TableSource::Name(_))) =>
                {
                    self.view_body(views, &table.table)
                }
                _ => None,
            };
            **side = match ((**side).clone(), body) {
                (QueryExpr::Table(table), Some(body)) => super::view_select::join_view(
                    table,
                    body,
                    statement,
                    &|nested| self.names_from_around(nested),
                    &|table, name| self.may_have_column(table, name),
                ),
                (other, _) => self.rewrite_view_refs_inner(views, other),
            };
        }
    }

    /// The SELECT of the view `name`, with the views it reads replaced too.
    fn view_body(&self, views: &nesting::Views, name: &str) -> Option<QueryExpr> {
        let view = views.get(name)?;
        // Issue #594 slice 9b — materialized views are read
        // from their backing collection, not by substituting
        // the body: the normal table-read path resolves
        // `SELECT FROM v` against the collection provisioned at
        // CREATE time.
        if view.materialized {
            return None;
        }
        Some(self.rewrite_view_refs_inner(views, (*view.query).clone()))
    }

    /// The SELECT of the view `name`, also of a materialized one, with the
    /// views it reads replaced.
    pub(super) fn view_select(&self, name: &str) -> RedDBResult<Option<QueryExpr>> {
        let views = self.inner.views.read();
        let Some(view) = views.get(name) else {
            return Ok(None);
        };
        nesting::check_views(&view.query, &views).map_err(RedDBError::Query)?;
        Ok(Some(
            self.rewrite_view_refs_inner(&views, (*view.query).clone()),
        ))
    }

    fn rewrite_view_refs_inner(&self, views: &nesting::Views, expr: QueryExpr) -> QueryExpr {
        use reddb_rql::ast::TableSource;
        match expr {
            QueryExpr::Table(mut tq) => {
                // 1. If the TableSource is a subquery, recurse into it so
                //    `SELECT ... FROM (SELECT ... FROM myview) t` expands.
                //    The legacy `table` field (set to a synthetic
                //    "__subq_NNNN" sentinel) stays as-is so callers that
                //    read it keep compiling.
                if let Some(TableSource::Subquery(body)) = &mut tq.source {
                    **body = self.rewrite_view_refs_inner(views, (**body).clone());
                    return QueryExpr::Table(tq);
                }
                if let Some(TableSource::SetOperation { left, right, .. }) = &mut tq.source {
                    **left = self.rewrite_view_refs_inner(views, (**left).clone());
                    **right = self.rewrite_view_refs_inner(views, (**right).clone());
                    return QueryExpr::Table(tq);
                }
                if matches!(
                    tq.source,
                    Some(
                        TableSource::Values { .. }
                            | TableSource::Recursive { .. }
                            | TableSource::Unnest { .. }
                    )
                ) {
                    return QueryExpr::Table(tq);
                }

                // 2. Restore the source field (took it above for match).
                // When the source was `None` or `TableSource::Name(_)`, the
                // real lookup key is `tq.table` — check the view registry.
                match self.view_body(views, &tq.table) {
                    Some(body) => super::view_select::select_from_view(tq, body, &|nested| {
                        self.names_from_around(nested)
                    }),
                    None => QueryExpr::Table(tq),
                }
            }
            QueryExpr::Join(mut jq) => {
                let statement = QueryExpr::Join(jq.clone());
                self.replace_views_in_join(views, &mut jq, &statement);
                QueryExpr::Join(jq)
            }
            // Other variants don't carry nested QueryExpr that can reference
            // a view by table name. Return as-is.
            other => other,
        }
    }

    fn resolve_table_expr_subqueries(
        &self,
        mut table: TableQuery,
        frame: &dyn super::statement_frame::ReadFrame,
    ) -> RedDBResult<TableQuery> {
        // Only a `Subquery` source needs recursive resolution. `.take()`
        // would otherwise drop a `Name` / `Function` source on the floor
        // (the `if let` skips the body but the take already cleared it),
        // which silently broke `SELECT * FROM components(g)` — the TVF
        // dispatch downstream keys off `TableSource::Function` and never
        // fired. Restore any non-subquery source unchanged (issue #795).
        super::view_select::name_columns(&mut table, false);
        match table.source.take() {
            Some(TableSource::Subquery(inner))
                if self.runs_as_statement(&inner) || self.reads_row_in_subquery(&table) =>
            {
                table.source = Some(self.materialize_subquery(*inner)?);
            }
            Some(TableSource::Subquery(inner)) => {
                let inner = self.resolve_select_expr_subqueries(*inner, frame)?;
                table.source = Some(TableSource::Subquery(Box::new(inner)));
            }
            Some(TableSource::Recursive {
                name,
                columns,
                anchor,
                term,
            }) => {
                table.source = Some(self.materialize_recursive_cte(name, columns, *anchor, *term)?);
            }
            Some(TableSource::SetOperation {
                left,
                right,
                operator,
            }) => {
                let (columns, rows) = self.materialize_sql_set_operation(
                    *left,
                    *right,
                    operator,
                    &mut table.order_by,
                )?;
                // Preserve the left operand's positional schema, including
                // when the compound returns no rows.
                table.columns = columns
                    .iter()
                    .map(|column| {
                        Projection::Field(
                            FieldRef::TableColumn {
                                table: String::new(),
                                column: column.clone(),
                            },
                            None,
                        )
                    })
                    .collect();
                table.source = Some(TableSource::Values { columns, rows });
            }
            Some(TableSource::Unnest {
                column,
                array,
                ordinality,
            }) => {
                table.source = Some(self.materialize_unnest(column, *array, ordinality)?);
            }
            other => table.source = other,
        }

        if matches!(table.source, Some(TableSource::Values { .. }))
            && self.reads_row_in_subquery(&table)
        {
            self.filter_values_by_row(&mut table, frame)?;
            if self.reads_row_in_subquery(&table) {
                return self.project_values_by_row(&table, frame);
            }
        }
        let outer = QueryExpr::Table(table.clone());
        let outer_scopes = OuterScope::of([&outer]);
        for item in &mut table.select_items {
            if let reddb_rql::ast::SelectItem::Expr { expr, .. } = item {
                self.qualify_scalar_predicate_columns(&table.table, table.alias.as_deref(), expr)?;
                if !super::correlated_scalar::is_correlated(expr, &outer_scopes.names) {
                    *expr = self.resolve_expr_subqueries(expr.clone(), &outer_scopes, frame)?;
                }
            }
        }
        if let Some(where_expr) = table.where_expr.take() {
            table.where_expr =
                Some(self.resolve_where_subqueries(where_expr, &outer_scopes, frame)?);
            table.filter = None;
        }
        if let Some(having_expr) = table.having_expr.take() {
            table.having_expr =
                Some(self.resolve_expr_subqueries(having_expr, &outer_scopes, frame)?);
            table.having = None;
        }
        for expr in table
            .group_by_exprs
            .iter_mut()
            .chain(table.distinct_on.iter_mut())
            .chain(table.grouping_sets.iter_mut().flatten())
        {
            *expr = self.resolve_expr_subqueries(expr.clone(), &outer_scopes, frame)?;
        }
        for clause in &mut table.order_by {
            if let Some(expr) = clause.expr.take() {
                clause.expr = Some(self.resolve_expr_subqueries(expr, &outer_scopes, frame)?);
            }
        }
        Ok(table)
    }

    /// A SELECT in FROM runs on the table scan, which has no joins, `EXISTS`,
    /// correlated subqueries, virtual columns or `red.*` tables.
    pub(super) fn runs_as_statement(&self, query: &QueryExpr) -> bool {
        let QueryExpr::Table(table) = query else {
            return true;
        };
        let mut nested = false;
        super::having_exists::visit_table_exists(table, |_| nested = true);
        for item in &table.select_items {
            if let reddb_rql::ast::SelectItem::Expr { expr, .. } = item {
                reddb_engine::query::parameters::visit_expr(expr, &mut |part| {
                    nested |= matches!(part, reddb_rql::ast::Expr::Subquery { .. });
                });
            }
        }
        nested
            || super::red_schema::is_virtual_table(&table.table)
            || self
                .db()
                .collection_contract_arc(&table.table)
                .is_some_and(|contract| {
                    super::virtual_columns::contract_has_virtual_generated_columns(&contract)
                })
    }

    /// Runs a SELECT in FROM on its own, with its rights and row policies.
    fn materialize_subquery(&self, query: QueryExpr) -> RedDBResult<TableSource> {
        let result = self.execute_query_expr(query)?.result;
        super::materialization_limit::guard(&self.db(), "subquery", result.records.len())?;
        super::query_budget::charge(u64::try_from(result.records.len()).unwrap_or(u64::MAX))?;
        let columns = result.columns.clone();
        let rows = recursive_cte_values(result, columns.len())?;
        Ok(TableSource::Values { columns, rows })
    }

    fn materialize_unnest(
        &self,
        column: String,
        array: reddb_rql::ast::Expr,
        ordinality: Option<String>,
    ) -> RedDBResult<TableSource> {
        if !super::query_exec::expr_is_source_free(&array) {
            return Err(RedDBError::Query(
                "UNNEST requires a source-free array expression".into(),
            ));
        }
        let empty_row = |_: &reddb_rql::ast::FieldRef| None;
        let elements =
            match super::expr_eval::evaluate_typed_expr_with_secret_literals(&array, &empty_row)
                .map_err(|error| RedDBError::Query(error.to_string()))?
            {
                Value::Array(elements) => elements,
                Value::Null => Vec::new(),
                _ => {
                    return Err(RedDBError::Query(
                        "array function requires an array argument".into(),
                    ))
                }
            };
        if elements
            .iter()
            .any(|element| matches!(element, Value::Array(_)))
        {
            return Err(RedDBError::Query(
                "multidimensional arrays are unsupported".into(),
            ));
        }
        super::materialization_limit::guard(&self.db(), "UNNEST", elements.len())?;
        super::query_budget::charge(u64::try_from(elements.len()).unwrap_or(u64::MAX))?;
        let with_ordinality = ordinality.is_some();
        let columns = std::iter::once(column).chain(ordinality).collect();
        let rows = elements
            .into_iter()
            .enumerate()
            .map(|(index, element)| {
                let mut row = vec![reddb_rql::ast::Expr::lit(element)];
                if with_ordinality {
                    row.push(reddb_rql::ast::Expr::lit(Value::BigInt((index + 1) as i64)));
                }
                row
            })
            .collect();
        Ok(TableSource::Values { columns, rows })
    }

    fn materialize_recursive_cte(
        &self,
        name: String,
        mut columns: Vec<String>,
        anchor: QueryExpr,
        term: QueryExpr,
    ) -> RedDBResult<TableSource> {
        use crate::storage::query::executors::cte::{
            rewrite, MAX_RECURSION_DEPTH, MAX_RECURSIVE_ROWS,
        };
        let anchor = self.execute_query_expr(anchor)?.result;
        if columns.is_empty() {
            columns = anchor.columns.clone();
        }
        let mut memory = super::memory_admission::MutationMemoryReservations::new(self);
        let mut working = recursive_cte_values(anchor, columns.len())?;
        let mut rows = Vec::new();
        for _ in 0..MAX_RECURSION_DEPTH {
            if working.is_empty() {
                return Ok(TableSource::Values { columns, rows });
            }
            if rows.len() + working.len() > MAX_RECURSIVE_ROWS {
                return Err(RedDBError::Query(format!(
                    "recursive CTE {name:?} exceeded {MAX_RECURSIVE_ROWS} rows"
                )));
            }
            super::query_budget::charge(working.len() as u64)?;
            let estimated_bytes = working
                .iter()
                .flatten()
                .map(|expr| match expr {
                    reddb_rql::ast::Expr::Literal { value, .. } => {
                        crate::storage::unified::memory_size::value_heap_bytes(value)
                    }
                    _ => 0,
                })
                .sum::<usize>();
            memory.admit_growth(
                (estimated_bytes + std::mem::size_of::<Vec<reddb_rql::ast::Expr>>() * working.len())
                    as u64,
                "recursive CTE",
            )?;
            rows.extend(working.iter().cloned());
            let mut relation = TableQuery::new("__subq_working");
            relation.source = Some(TableSource::Values {
                columns: columns.clone(),
                rows: working,
            });
            let mut iteration = term.clone();
            rewrite(
                &mut iteration,
                &[(name.clone(), QueryExpr::Table(relation))].into(),
            );
            working =
                recursive_cte_values(self.execute_query_expr(iteration)?.result, columns.len())?;
        }
        if working.is_empty() {
            Ok(TableSource::Values { columns, rows })
        } else {
            Err(RedDBError::Query(format!(
                "recursive CTE {name:?} exceeded {MAX_RECURSION_DEPTH} iterations"
            )))
        }
    }

    /// Whether a nested SELECT in WHERE or in the select list depends on the row.
    fn reads_row_in_subquery(&self, table: &TableQuery) -> bool {
        let scopes = table_scopes(table);
        table
            .where_expr
            .iter()
            .chain(table.select_items.iter().filter_map(|item| match item {
                reddb_rql::ast::SelectItem::Expr { expr, .. } => Some(expr),
                reddb_rql::ast::SelectItem::Wildcard => None,
            }))
            .any(|expr| self.reads_outer_row(expr, &scopes))
    }

    /// Applies a WHERE with nested SELECTs that depend on the row.
    fn filter_values_by_row(
        &self,
        table: &mut TableQuery,
        frame: &dyn super::statement_frame::ReadFrame,
    ) -> RedDBResult<()> {
        let relation = table.alias.clone().unwrap_or_else(|| table.table.clone());
        let mut one_row = TableQuery::new(&table.table);
        one_row.alias = table.alias.clone();
        let Some(TableSource::Values { columns, rows }) = &mut table.source else {
            return Ok(());
        };
        let Some(predicate) = &table.where_expr else {
            return Ok(());
        };
        let outer = derived_row(&relation, columns);
        let outer = OuterScope::of([&outer]);
        let mut kept = Vec::new();
        for row in std::mem::take(rows) {
            let mut predicate = predicate.clone();
            self.bind_outer_row(&mut predicate, &relation, columns, &row, frame)?;
            one_row.where_expr = Some(self.resolve_where_subqueries(predicate, &outer, frame)?);
            one_row.source = Some(TableSource::Values {
                columns: columns.clone(),
                rows: vec![row.clone()],
            });
            let result = execute_runtime_table_query(
                &self.inner.db.snapshot(),
                &one_row,
                Some(&self.inner.index_store),
            )?;
            if !result.records.is_empty() {
                kept.push(row);
            }
        }
        *rows = kept;
        table.where_expr = None;
        table.filter = None;
        Ok(())
    }

    /// Runs a select list with nested SELECTs that depend on the row.
    fn project_values_by_row(
        &self,
        table: &TableQuery,
        frame: &dyn super::statement_frame::ReadFrame,
    ) -> RedDBResult<TableQuery> {
        use reddb_rql::ast::{Expr, SelectItem};
        let Some(TableSource::Values { columns, rows }) = &table.source else {
            return Ok(table.clone());
        };
        if !table.group_by.is_empty()
            || !table.grouping_sets.is_empty()
            || !table.distinct_on.is_empty()
            || table.having.is_some()
            || !table.order_by.is_empty()
            || reddb_engine::query::runtime::aggregation::has_aggregate_projections(
                &reddb_rql::sql_lowering::effective_table_projections(table),
            )
        {
            return Err(RedDBError::Query(
                "aggregates, GROUP BY, HAVING and ORDER BY are unsupported with correlated VALUES projections"
                    .into(),
            ));
        }
        let mut output_columns = Vec::new();
        for item in &table.select_items {
            match item {
                SelectItem::Wildcard => output_columns.extend(columns.iter().cloned()),
                SelectItem::Expr { expr, alias } => {
                    output_columns.push(alias.clone().unwrap_or_else(|| match expr {
                        Expr::Column {
                            field: FieldRef::TableColumn { column, .. },
                            ..
                        } => column.clone(),
                        _ => reddb_rql::sql_lowering::render_expr_label(expr),
                    }))
                }
            }
        }

        let mut template = table.clone();
        template.source = None;
        template.limit = None;
        template.offset = None;
        template.distinct = false;
        let relation = table.alias.clone().unwrap_or_else(|| table.table.clone());
        let outer = derived_row(&relation, columns);
        let outer = OuterScope::of([&outer]);
        let mut output_rows = Vec::new();
        for row in rows {
            let mut current = template.clone();
            current.source = Some(TableSource::Values {
                columns: columns.clone(),
                rows: vec![row.clone()],
            });
            for (item, name) in current.select_items.iter_mut().zip(&output_columns) {
                if let SelectItem::Expr { expr, alias } = item {
                    self.bind_outer_row(expr, &relation, columns, row, frame)?;
                    *expr = self.resolve_expr_subqueries(expr.clone(), &outer, frame)?;
                    *alias = Some(name.clone());
                }
            }
            current.columns.clear();
            let result = execute_runtime_table_query(
                &self.inner.db.snapshot(),
                &current,
                Some(&self.inner.index_store),
            )?;
            output_rows.extend(result.records.iter().map(|record| {
                output_columns
                    .iter()
                    .map(|name| Expr::lit(record.get(name).cloned().unwrap_or(Value::Null)))
                    .collect()
            }));
        }
        let mut output = TableQuery::new(&table.table);
        output.alias = table.alias.clone();
        output.source = Some(TableSource::Values {
            columns: output_columns,
            rows: output_rows,
        });
        output.limit = table.limit;
        output.offset = table.offset;
        output.distinct = table.distinct;
        Ok(output)
    }

    pub(super) fn resolve_select_expr_subqueries(
        &self,
        expr: QueryExpr,
        frame: &dyn super::statement_frame::ReadFrame,
    ) -> RedDBResult<QueryExpr> {
        match expr {
            QueryExpr::Table(table) => {
                let table = self.resolve_table_expr_subqueries(table, frame)?;
                let mut has_exists = false;
                super::having_exists::visit_exists(table.where_expr.as_ref(), |_| {
                    has_exists = true;
                });
                // The scan of a nested SELECT has no EXISTS and would keep no row.
                if has_exists {
                    return Err(RedDBError::Query(
                        "NOT_YET_SUPPORTED: EXISTS in the WHERE of a nested SELECT; use IN (SELECT ...) there"
                            .to_string(),
                    ));
                }
                Ok(QueryExpr::Table(table))
            }
            QueryExpr::Join(mut join) => {
                self.refuse_outer_names_in_joined_selects(&join)?;
                super::where_subquery::name_join_sides(&mut join);
                join.left = Box::new(self.resolve_select_expr_subqueries(*join.left, frame)?);
                join.right = Box::new(self.resolve_select_expr_subqueries(*join.right, frame)?);
                self.resolve_join_subqueries(&mut join, frame)?;
                Ok(QueryExpr::Join(join))
            }
            other => Ok(other),
        }
    }

    pub(super) fn resolve_expr_subqueries(
        &self,
        expr: reddb_rql::ast::Expr,
        outer_scopes: &OuterScope<'_>,
        frame: &dyn super::statement_frame::ReadFrame,
    ) -> RedDBResult<reddb_rql::ast::Expr> {
        use reddb_rql::ast::Expr;

        match expr {
            Expr::Subquery { query, span } => {
                let values = self.execute_expr_subquery_values(query, outer_scopes, frame)?;
                if values.len() > 1 {
                    return Err(RedDBError::Query(
                        "scalar subquery returned more than one row".to_string(),
                    ));
                }
                Ok(Expr::Literal {
                    value: values.into_iter().next().unwrap_or(Value::Null),
                    span,
                })
            }
            Expr::BinaryOp { op, lhs, rhs, span } => Ok(Expr::BinaryOp {
                op,
                lhs: Box::new(self.resolve_expr_subqueries(*lhs, outer_scopes, frame)?),
                rhs: Box::new(self.resolve_expr_subqueries(*rhs, outer_scopes, frame)?),
                span,
            }),
            Expr::UnaryOp { op, operand, span } => Ok(Expr::UnaryOp {
                op,
                operand: Box::new(self.resolve_expr_subqueries(*operand, outer_scopes, frame)?),
                span,
            }),
            Expr::Cast {
                inner,
                target,
                span,
            } => Ok(Expr::Cast {
                inner: Box::new(self.resolve_expr_subqueries(*inner, outer_scopes, frame)?),
                target,
                span,
            }),
            Expr::FunctionCall { ref name, .. } if name == reddb_rql::ast::EXISTS_EXPR => Ok(expr),
            Expr::FunctionCall { name, args, span } => {
                let args = args
                    .into_iter()
                    .map(|arg| self.resolve_expr_subqueries(arg, outer_scopes, frame))
                    .collect::<RedDBResult<Vec<_>>>()?;
                Ok(Expr::FunctionCall { name, args, span })
            }
            Expr::WindowFunctionCall {
                name,
                args,
                mut window,
                span,
            } => {
                let args = args
                    .into_iter()
                    .map(|arg| self.resolve_expr_subqueries(arg, outer_scopes, frame))
                    .collect::<RedDBResult<Vec<_>>>()?;
                for expr in &mut window.partition_by {
                    *expr = self.resolve_expr_subqueries(expr.clone(), outer_scopes, frame)?;
                }
                for clause in &mut window.order_by {
                    clause.expr =
                        self.resolve_expr_subqueries(clause.expr.clone(), outer_scopes, frame)?;
                }
                Ok(Expr::WindowFunctionCall {
                    name,
                    args,
                    window,
                    span,
                })
            }
            Expr::Case {
                branches,
                else_,
                span,
            } => {
                let branches = branches
                    .into_iter()
                    .map(|(cond, value)| {
                        Ok((
                            self.resolve_expr_subqueries(cond, outer_scopes, frame)?,
                            self.resolve_expr_subqueries(value, outer_scopes, frame)?,
                        ))
                    })
                    .collect::<RedDBResult<Vec<_>>>()?;
                let else_ = else_
                    .map(|expr| self.resolve_expr_subqueries(*expr, outer_scopes, frame))
                    .transpose()?
                    .map(Box::new);
                Ok(Expr::Case {
                    branches,
                    else_,
                    span,
                })
            }
            Expr::IsNull {
                operand,
                negated,
                span,
            } => Ok(Expr::IsNull {
                operand: Box::new(self.resolve_expr_subqueries(*operand, outer_scopes, frame)?),
                negated,
                span,
            }),
            Expr::InList {
                target,
                values,
                negated,
                span,
            } => {
                let target =
                    Box::new(self.resolve_expr_subqueries(*target, outer_scopes, frame)?);
                let mut resolved = Vec::new();
                for value in values {
                    if let Expr::Subquery { query, .. } = value {
                        resolved.extend(
                            self.execute_expr_subquery_values(query, outer_scopes, frame)?
                                .into_iter()
                                .map(Expr::lit),
                        );
                    } else {
                        resolved.push(self.resolve_expr_subqueries(value, outer_scopes, frame)?);
                    }
                }
                Ok(Expr::InList {
                    target,
                    values: resolved,
                    negated,
                    span,
                })
            }
            Expr::Between {
                target,
                low,
                high,
                negated,
                span,
            } => Ok(Expr::Between {
                target: Box::new(self.resolve_expr_subqueries(*target, outer_scopes, frame)?),
                low: Box::new(self.resolve_expr_subqueries(*low, outer_scopes, frame)?),
                high: Box::new(self.resolve_expr_subqueries(*high, outer_scopes, frame)?),
                negated,
                span,
            }),
            other => Ok(other),
        }
    }

    pub(super) fn execute_expr_subquery_values(
        &self,
        subquery: reddb_rql::ast::ExprSubquery,
        outer_scopes: &OuterScope<'_>,
        frame: &dyn super::statement_frame::ReadFrame,
    ) -> RedDBResult<Vec<Value>> {
        let query = *subquery.query;
        // A SELECT inside this one that depends on its rows runs with them.
        if names_outer_scope(&query, &outer_scopes.names) {
            return Err(RedDBError::Query(
                "NOT_YET_SUPPORTED: correlated subqueries are not supported yet; track follow-up issue #470-correlated-subqueries".to_string(),
            ));
        }
        let query = self.rewrite_view_refs(query)?;
        self.refuse_unqualified_outer_columns(&query, outer_scopes, &[])?;
        if matches!(query, QueryExpr::Table(_)) && self.runs_as_statement(&query) {
            return first_column_values(self.execute_query_expr(query)?.result);
        }
        let query = self.resolve_select_expr_subqueries(query, frame)?;
        let query = self.authorize_relational_select_expr(query, frame)?;
        let result = match query {
            QueryExpr::Table(table) => execute_runtime_table_query(
                &self.inner.db.snapshot(),
                &table,
                Some(&self.inner.index_store),
            )?,
            QueryExpr::Join(join) => execute_runtime_join_query(self, &join)?,
            other => {
                return Err(RedDBError::Query(format!(
                    "expression subquery must be a SELECT query, got {}",
                    query_expr_name(&other)
                )))
            }
        };
        first_column_values(result)
    }

    fn execute_materialized_graph(
        &self,
        query: &str,
        mode: QueryMode,
        statement: &'static str,
        expr: &QueryExpr,
    ) -> RedDBResult<RuntimeQueryResult> {
        if let QueryExpr::Graph(graph) = expr {
            use reddb_rql::sql_lowering::{effective_graph_filter, filter_to_expr};
            if effective_graph_filter(graph).is_some_and(|filter| {
                super::where_subquery::contains_subquery(&filter_to_expr(&filter))
            }) {
                return Err(RedDBError::Query(
                    "MATCH does not support a subquery in WHERE; run it first and pass its values"
                        .to_string(),
                ));
            }
        }
        // Apply MVCC visibility + RLS gate while materialising the
        // graph: every node entity is screened against the source
        // collection's policy chain (basic and `Nodes`-targeted)
        // and dropped when the caller's tenant / role doesn't
        // admit it. Edges are pruned automatically because the
        // graph builder skips edges whose endpoints aren't in
        // `allowed_nodes`.
        let (graph, node_properties, edge_properties) = self.materialize_graph_with_rls()?;
        let result =
            crate::storage::query::unified::UnifiedExecutor::execute_on_with_graph_properties_checked(
                &graph,
                expr,
                node_properties,
                edge_properties,
                super::function_budget::graph_work_check(),
            )
            .map_err(|err| RedDBError::Query(err.to_string()))?;

        Ok(RuntimeQueryResult {
            query: query.to_string(),
            mode,
            statement,
            engine: "materialized-graph",
            result,
            affected_rows: 0,
            statement_type: "select",
            bookmark: None,
            notice: None,
        })
    }

    fn dispatch_expr(
        &self,
        expr: QueryExpr,
        query_str: &str,
        mode: QueryMode,
    ) -> RedDBResult<RuntimeQueryResult> {
        // Typed read plans only: mutation/transaction cleanup must never fail
        // because a read result or cooperative deadline budget was exhausted.
        let is_read = super::query_budget::is_materialized_read(&expr);
        let _budget = if is_read {
            Some(super::query_budget::Scope::enter(
                self.resource_limits(),
                &self.inner.query_budget_slots,
            )?)
        } else {
            None
        };
        let result = self.dispatch_expr_inner(expr, query_str, mode);
        if is_read {
            super::query_budget::charge(0)?;
        }
        let result = result?;
        super::query_budget::check_result(self.resource_limits(), &result)?;
        if is_read {
            super::query_budget::charge(0)?;
        }
        Ok(result)
    }

    fn dispatch_expr_inner(
        &self,
        expr: QueryExpr,
        query_str: &str,
        mode: QueryMode,
    ) -> RedDBResult<RuntimeQueryResult> {
        let statement = query_expr_name(&expr);
        super::statement_values::prepare(&expr)?;
        self.refuse_enum_lists(&expr)?;
        match expr {
            QueryExpr::Function(command) => self.execute_function(query_str, &command),
            QueryExpr::Graph(_) | QueryExpr::Path(_) => {
                self.execute_materialized_graph(query_str, mode, statement, &expr)
            }
            QueryExpr::Table(table) => {
                let scope = self.ai_scope();
                let table = self.resolve_table_expr_subqueries(
                    table,
                    &scope as &dyn super::statement_frame::ReadFrame,
                )?;
                if let Some(refusal) = super::text_comparison::refuse_read(&self.db(), &table) {
                    return Err(refusal);
                }
                // Table-valued functions (e.g. components(g)) dispatch to a
                // read-only executor before any catalog/virtual-table routing
                // (issue #795).
                if let Some(TableSource::Function {
                    name,
                    args,
                    named_args,
                }) = table.source.clone()
                {
                    return Ok(RuntimeQueryResult {
                        query: query_str.to_string(),
                        mode,
                        statement,
                        engine: "runtime-graph-tvf",
                        result: self.execute_table_function(&table, &name, &args, &named_args)?,
                        affected_rows: 0,
                        statement_type: "select",
                        bookmark: None,
                        notice: None,
                    });
                }
                // Inline-graph TVF (issue #799) on the prepared-statement /
                // direct-expr path. Result caching is wired on the
                // `execute_query_inner` path; here we just compute and return.
                if let Some(TableSource::InlineGraphFunction {
                    name,
                    nodes,
                    edges,
                    named_args,
                }) = table.source.clone()
                {
                    return Ok(RuntimeQueryResult {
                        query: query_str.to_string(),
                        mode,
                        statement,
                        engine: "runtime-graph-tvf-inline",
                        result: self.execute_inline_graph_function(
                            &name,
                            &nodes,
                            &edges,
                            &named_args,
                        )?,
                        affected_rows: 0,
                        statement_type: "select",
                        bookmark: None,
                        notice: None,
                    });
                }
                if super::red_schema::is_virtual_table(&table.table) {
                    return Ok(RuntimeQueryResult {
                        query: query_str.to_string(),
                        mode,
                        statement,
                        engine: "runtime-red-schema",
                        result: super::red_schema::red_query(
                            self,
                            &table.table,
                            &table,
                            &scope as &dyn super::statement_frame::ReadFrame,
                        )?,
                        affected_rows: 0,
                        statement_type: "select",
                        bookmark: None,
                        notice: None,
                    });
                }
                // `<graph>.<output>` analytics virtual view (issue #800).
                if let Some(view_result) = self.try_resolve_analytics_view(
                    &table,
                    &scope as &dyn super::statement_frame::ReadFrame,
                )? {
                    return Ok(RuntimeQueryResult {
                        query: query_str.to_string(),
                        mode,
                        statement,
                        engine: "runtime-graph-analytics-view",
                        result: view_result,
                        affected_rows: 0,
                        statement_type: "select",
                        bookmark: None,
                        notice: None,
                    });
                }
                let Some(table_with_rls) = self.authorize_relational_table_select(
                    table,
                    &scope as &dyn super::statement_frame::ReadFrame,
                )?
                else {
                    return Ok(RuntimeQueryResult {
                        query: query_str.to_string(),
                        mode,
                        statement,
                        engine: "runtime-table-rls",
                        result: crate::storage::query::unified::UnifiedResult::empty(),
                        affected_rows: 0,
                        statement_type: "select",
                        bookmark: None,
                        notice: None,
                    });
                };
                super::rest_read_cache::authorized(
                    self,
                    table_with_rls,
                    query_str,
                    |table_with_rls| {
                        let _dedupe_scope =
                            super::query_exec::dashboard_dedupe::enter_runtime_scope(
                                self,
                                &table_with_rls.table,
                                query_str,
                            );
                        Ok(RuntimeQueryResult {
                            query: query_str.to_string(),
                            mode,
                            statement,
                            engine: "runtime-table",
                            result: self.execute_table_with_exists(table_with_rls, &scope, None)?,
                            affected_rows: 0,
                            statement_type: "select",
                            bookmark: None,
                            notice: None,
                        })
                    },
                )
            }
            QueryExpr::Join(mut join) => {
                let scope = self.ai_scope();
                self.resolve_join_subqueries(&mut join, &scope)?;
                let Some(join_with_rls) = self.authorize_relational_join_select(
                    join,
                    &scope as &dyn super::statement_frame::ReadFrame,
                )?
                else {
                    return Ok(RuntimeQueryResult {
                        query: query_str.to_string(),
                        mode,
                        statement,
                        engine: "runtime-join-rls",
                        result: crate::storage::query::unified::UnifiedResult::empty(),
                        affected_rows: 0,
                        statement_type: "select",
                        bookmark: None,
                        notice: None,
                    });
                };
                Ok(RuntimeQueryResult {
                    query: query_str.to_string(),
                    mode,
                    statement,
                    engine: "runtime-join",
                    result: execute_runtime_join_query(self, &join_with_rls)?,
                    affected_rows: 0,
                    statement_type: "select",
                    bookmark: None,
                    notice: None,
                })
            }
            QueryExpr::Vector(vector) => Ok(RuntimeQueryResult {
                query: query_str.to_string(),
                mode,
                statement,
                engine: "runtime-vector",
                result: execute_runtime_vector_query(self, &vector)?,
                affected_rows: 0,
                statement_type: "select",
                bookmark: None,
                notice: None,
            }),
            QueryExpr::Hybrid(hybrid) => Ok(RuntimeQueryResult {
                query: query_str.to_string(),
                mode,
                statement,
                engine: "runtime-hybrid",
                result: execute_runtime_hybrid_query(self, &hybrid)?,
                affected_rows: 0,
                statement_type: "select",
                bookmark: None,
                notice: None,
            }),
            QueryExpr::Insert(ref insert) if super::red_schema::is_virtual_table(&insert.table) => {
                Err(RedDBError::Query(
                    super::red_schema::READ_ONLY_ERROR.to_string(),
                ))
            }
            QueryExpr::Update(ref update) if super::red_schema::is_virtual_table(&update.table) => {
                Err(RedDBError::Query(
                    super::red_schema::READ_ONLY_ERROR.to_string(),
                ))
            }
            QueryExpr::Delete(ref delete) if super::red_schema::is_virtual_table(&delete.table) => {
                Err(RedDBError::Query(
                    super::red_schema::READ_ONLY_ERROR.to_string(),
                ))
            }
            QueryExpr::Insert(_) | QueryExpr::Update(_) | QueryExpr::Delete(_)
                if super::null_comparison::matches_through_null(&expr) =>
            {
                Err(super::null_comparison::refusal())
            }
            QueryExpr::Insert(_) | QueryExpr::Update(_) | QueryExpr::Delete(_)
                if super::text_comparison::refuse_write(&self.db(), &expr).is_some() =>
            {
                Err(super::text_comparison::refuse_write(&self.db(), &expr)
                    .expect("invariant: the guard found the refusal"))
            }
            QueryExpr::Insert(ref insert) => {
                let _write = self.begin_active_write(&insert.table, rows_written_out(insert));
                self.execute_insert(query_str, insert)
            }
            QueryExpr::Update(ref update) if update.source.is_some() => self
                .with_active_write_collection(&update.table, || {
                    self.execute_update(query_str, update)
                }),
            QueryExpr::Update(ref update) => {
                self.with_active_write_collection(&update.table, || {
                    self.with_deferred_store_wal_for_dml(
                        self.update_may_emit_events(update),
                        || self.execute_update(query_str, update),
                    )
                })
            }
            QueryExpr::Delete(ref delete) => self
                .with_active_write_collection(&delete.table, || {
                    self.execute_delete_statement(query_str, delete)
                }),
            QueryExpr::QueueCommand(ref cmd) => self.with_deferred_store_wal_if_transaction(|| {
                self.execute_queue_command(query_str, cmd)
            }),
            QueryExpr::StreamCommand(ref cmd) => {
                self.with_deferred_store_wal_if_transaction(|| {
                    self.execute_stream_command(query_str, cmd)
                })
            }
            QueryExpr::QueueSelect(ref q) => self.execute_queue_select(query_str, q),
            QueryExpr::KvCommand(ref cmd) => self.execute_kv_command(query_str, cmd),
            QueryExpr::ConfigCommand(ref cmd) => self.execute_config_command(query_str, cmd),
            QueryExpr::ProbabilisticCommand(ref cmd) => {
                self.execute_probabilistic_command(query_str, cmd)
            }
            QueryExpr::SearchCommand(ref cmd) => self.execute_search_command(query_str, cmd),
            QueryExpr::Ask(ref ask) => self.execute_ask(query_str, ask),
            QueryExpr::Explain(ref explain) => {
                let inner_sql = strip_explain_prefix(query_str).unwrap_or(query_str);
                let inner_mode = detect_mode(inner_sql);
                let explained = self.explain_query_expr(
                    inner_sql,
                    inner_mode,
                    explain.inner.as_ref().clone(),
                    Vec::new(),
                )?;
                self.explain_as_rows_from_explain(query_str, explained)
            }
            _ => Err(RedDBError::Query(format!(
                "prepared-statement execution does not support {statement} statements"
            ))),
        }
    }

    /// Dispatch a graph-collection table-valued function call in FROM
    /// position (e.g. `SELECT * FROM components(g)`).
    ///
    /// Validates the function name and arity here, materializes the whole
    /// active graph read-only, then runs the algorithm via the shared
    /// `dispatch_graph_algorithm` path. Never mutates the catalog or store.
    fn execute_table_function(
        &self,
        table: &TableQuery,
        name: &str,
        args: &[String],
        named_args: &[(String, f64)],
    ) -> RedDBResult<crate::storage::query::unified::UnifiedResult> {
        if name.eq_ignore_ascii_case("directed_path_edges") {
            return self.directed_path_edges(table, args, named_args);
        }
        if name.eq_ignore_ascii_case("red.diff") {
            return self.execute_vcs_diff_tvf(args, named_args);
        }
        if !is_graph_tvf_name(name) {
            return Err(RedDBError::Query(format!("unknown table function: {name}")));
        }
        // Every graph-collection TVF takes exactly one graph argument.
        if args.len() != 1 {
            return Err(RedDBError::Query(format!(
                "table function '{name}' takes exactly 1 graph argument, got {}",
                args.len()
            )));
        }

        // Read-only materialization of the full active graph. Passing `None`
        // for the projection uses the full graph store. Like #795/#796, the
        // v0 form runs over the whole graph store regardless of the collection
        // argument value. Materialization never mutates any store.
        let (nodes, edges) = self.materialize_whole_graph_abstract()?;
        self.dispatch_graph_algorithm(name, nodes, edges, named_args)
    }

    pub(crate) fn revive_versioned_updates_since(
        &self,
        conn_id: u64,
        stamper_xid: u64,
    ) -> RedDBResult<usize> {
        // Snapshot undo identities without retaining the journal while waiting
        // for topology. Writers take topology before recording their undo entry.
        let candidates = {
            let guard = self.inner.pending_versioned_updates.read();
            let Some(pending) = guard.get(&conn_id) else {
                return Ok(0);
            };
            pending
                .iter()
                .rev()
                .filter(|entry| entry.3 >= stamper_xid)
                .cloned()
                .collect::<Vec<_>>()
        };
        let mut reverted = 0usize;
        let store = self.db().store();
        for candidate in candidates {
            let (collection, old_id, new_id, xid, previous_xmax, _) = &candidate;
            let topology_lock = self.index_store_ref().collection_topology_lock(collection);
            #[cfg(test)]
            self.index_store_ref().mutation_test_hook(
                collection,
                super::index_store::MutationTestPhase::BeforeUndoTopology,
            );
            let topology_guard = topology_lock.read();
            // Commit takes publication before reading this journal. Keep that
            // order while revalidating and undoing a savepoint entry, too.
            let _publication = store.vault_publication_lock.lock();
            let mut guard = self.inner.pending_versioned_updates.write();
            let Some(pending) = guard.get_mut(&conn_id) else {
                continue;
            };
            // Revalidate after waiting. Remove only successfully restored entries;
            // an error leaves this entry and the remaining undo journal intact.
            let Some(position) = pending.iter().rposition(|entry| entry == &candidate) else {
                continue;
            };
            self.revive_versioned_update(
                collection,
                *old_id,
                *new_id,
                *xid,
                *previous_xmax,
                topology_guard,
            )?;
            pending.remove(position);
            reverted += 1;
            if pending.is_empty() {
                guard.remove(&conn_id);
            }
        }
        Ok(reverted)
    }

    /// Wrap the planner's `RuntimeQueryExplain` as rows on a
    /// `RuntimeQueryResult` so callers over the SQL interface see the
    /// plan tree in the same shape a SELECT produces.
    ///
    /// Columns: `op`, `source`, `estimated_rows`, `estimated_cost`, `depth`.
    /// Nodes are walked depth-first; `depth` counts from 0 at the
    /// root so a text renderer can indent without re-walking.
    fn explain_as_rows(&self, raw_query: &str, inner_sql: &str) -> RedDBResult<RuntimeQueryResult> {
        let explain = self.explain_query(inner_sql)?;
        self.explain_as_rows_from_explain(raw_query, explain)
    }

    fn explain_with_params_as_rows(
        &self,
        raw_query: &str,
        inner_sql: &str,
        params: &[Value],
    ) -> RedDBResult<RuntimeQueryResult> {
        let explain = self.explain_query_with_params(inner_sql, params)?;
        self.explain_as_rows_from_explain(raw_query, explain)
    }

    fn explain_as_rows_from_explain(
        &self,
        raw_query: &str,
        explain: RuntimeQueryExplain,
    ) -> RedDBResult<RuntimeQueryResult> {
        let mut columns = vec![
            "op".to_string(),
            "source".to_string(),
            "estimated_rows".to_string(),
            "estimated_cost".to_string(),
            "depth".to_string(),
        ];

        let vector_details = explain.statement == "vector";
        let include_index = !vector_details && plan_node_has_index(&explain.logical_plan.root);
        if vector_details {
            columns.extend(["access_path_reason".to_string(), "index_hint".to_string()]);
        } else if include_index {
            columns.push("index".to_string());
        }

        let mut records: Vec<crate::storage::query::unified::UnifiedRecord> = Vec::new();

        // Prepend `CteScan` markers when the query carried a leading
        // WITH clause. The CTE bodies are already inlined into the
        // main plan tree, but operators reading EXPLAIN need to see
        // which named CTEs were resolved — without this row the plan
        // would look indistinguishable from a hand-inlined query.
        for name in &explain.cte_materializations {
            use std::sync::Arc;
            let mut rec = crate::storage::query::unified::UnifiedRecord::default();
            rec.set_arc(Arc::from("op"), Value::text("CteScan".to_string()));
            rec.set_arc(Arc::from("source"), Value::text(name.clone()));
            rec.set_arc(Arc::from("estimated_rows"), Value::Float(0.0));
            rec.set_arc(Arc::from("estimated_cost"), Value::Float(0.0));
            rec.set_arc(Arc::from("depth"), Value::Integer(0));
            if include_index {
                rec.set_arc(Arc::from("index"), Value::Null);
            }
            records.push(rec);
        }

        walk_plan_node(
            &explain.logical_plan.root,
            0,
            &mut records,
            vector_details,
            include_index,
        );

        let result = crate::storage::query::unified::UnifiedResult {
            columns,
            records,
            stats: Default::default(),
            pre_serialized_json: None,
        };

        Ok(RuntimeQueryResult {
            query: raw_query.to_string(),
            mode: explain.mode,
            statement: "explain",
            engine: "runtime-explain",
            result,
            affected_rows: 0,
            statement_type: "select",
            bookmark: None,
            notice: None,
        })
    }

    fn explain_analyze_vector_as_rows(
        &self,
        raw_query: &str,
        expr: QueryExpr,
    ) -> RedDBResult<RuntimeQueryResult> {
        let QueryExpr::Vector(query) = &expr else {
            return Err(RedDBError::Internal(
                "expected vector analysis target".to_string(),
            ));
        };
        let source = query.collection.clone();
        // The typed entry installs the full statement frame and privilege gate,
        // and cannot serve an earlier result-cache measurement as a fresh run.
        let execution = self.execute_query_expr(expr)?;
        let stats = execution.result.stats;
        let vector = stats.vector.as_ref().ok_or_else(|| {
            RedDBError::Internal("vector executor did not provide measurements".to_string())
        })?;
        let fields = vec![
            ("op", Value::text(vector.access_path.clone())),
            ("source", Value::text(source)),
            ("index_used", Value::Boolean(vector.index_used)),
            ("mode_requested", Value::text(vector.mode_requested.clone())),
            ("mode_executed", Value::text(vector.mode_executed.clone())),
            (
                "fallback_reason",
                vector
                    .fallback_reason
                    .as_ref()
                    .map_or(Value::Null, |reason| Value::text(reason.clone())),
            ),
            (
                "approximate_distance_evaluations",
                Value::UnsignedInteger(vector.approximate_distance_evaluations),
            ),
            (
                "peak_topk_entries",
                Value::UnsignedInteger(vector.peak_topk_entries),
            ),
            (
                "candidates_examined",
                Value::UnsignedInteger(vector.candidates_examined),
            ),
            (
                "metadata_rejected",
                Value::UnsignedInteger(vector.metadata_rejected),
            ),
            ("rls_rejected", Value::UnsignedInteger(vector.rls_rejected)),
            (
                "visibility_rejected",
                Value::UnsignedInteger(vector.visibility_rejected),
            ),
            (
                "exact_distance_evaluations",
                Value::UnsignedInteger(vector.exact_distance_evaluations),
            ),
            ("actual_rows", Value::UnsignedInteger(vector.rows_returned)),
            (
                "actual_ms",
                Value::Float(stats.exec_time_us as f64 / 1000.0),
            ),
            ("metrics_scope", Value::text("vector_pipeline")),
            (
                "operators",
                Value::Json(vector.operators_json().to_string().into_bytes()),
            ),
        ];
        let columns = fields.iter().map(|(name, _)| name.to_string()).collect();
        let mut record = crate::storage::query::unified::UnifiedRecord::default();
        for (name, value) in fields {
            record.set_owned(name.to_string(), value);
        }
        Ok(RuntimeQueryResult {
            query: raw_query.to_string(),
            mode: execution.mode,
            statement: "explain_analyze",
            engine: "runtime-explain-analyze",
            result: crate::storage::query::unified::UnifiedResult {
                columns,
                records: vec![record],
                stats,
                pre_serialized_json: None,
            },
            affected_rows: 0,
            statement_type: "select",
            bookmark: None,
            notice: None,
        })
    }

    fn is_document_source(&self, source: &str) -> bool {
        self.db()
            .collection_contract_arc(source)
            .is_some_and(|contract| contract.declared_model == CollectionModel::Document)
    }

    fn explain_analyze_count_as_rows(
        &self,
        raw_query: &str,
        table: reddb_rql::ast::TableQuery,
    ) -> RedDBResult<RuntimeQueryResult> {
        if !super::query_exec::table_scan::explainable(&table) {
            return Err(RedDBError::Query(
                "EXPLAIN ANALYZE SELECT currently supports scalar COUNT and SUM".into(),
            ));
        }
        let source = table.table.clone();
        let document_source = self.is_document_source(&source);
        // Physical work can include rows hidden from a scoped caller.
        let show_storage = current_tenant().is_none()
            && !self.is_rls_enabled(&source)
            && current_auth_identity().is_none_or(|(_, role)| role == crate::auth::Role::Admin);
        let started = std::time::Instant::now();
        let ((execution, metrics), projection) = super::query_exec::table_scan::observe(|| {
            reddb_engine::storage::scan_metrics::capture(|| {
                self.execute_query_expr(QueryExpr::Table(table))
            })
        });
        let mut execution = execution?;
        let rows = execution.result.records.len() as u64;
        let scan = metrics.count_scan.filter(|_| show_storage);
        let document_scan = metrics
            .document_scan
            .filter(|_| document_source && show_storage);
        let storage_rows = scan.filter(|_| document_scan.is_none());
        let examined = document_scan
            .map(|s| s.scanned)
            .or_else(|| storage_rows.map(|s| s.resident + s.decoded));
        let page_count = |count| {
            if show_storage {
                Value::UnsignedInteger(count)
            } else {
                Value::Null
            }
        };
        let fields = [
            ("source", Value::text(source)),
            ("metrics_scope", Value::text("statement_thread")),
            (
                "table_scan",
                if show_storage {
                    Value::text(projection.plan)
                } else {
                    Value::Null
                },
            ),
            (
                "fallback_reason",
                if show_storage {
                    Value::text(projection.reason)
                } else {
                    Value::Null
                },
            ),
            (
                "column_pages_bytes",
                if show_storage {
                    Value::text(::serde_json::to_string(&projection.columns).unwrap_or_default())
                } else {
                    Value::Null
                },
            ),
            ("columnar_rows", page_count(projection.rows as u64)),
            ("columnar_batches", page_count(projection.batches as u64)),
            (
                "columnar_groups_skipped",
                page_count(projection.skipped as u64),
            ),
            (
                "page_size_bytes",
                if self.db().is_paged() {
                    Value::UnsignedInteger(reddb_file::PAGED_PAGE_SIZE as u64)
                } else {
                    Value::Null
                },
            ),
            ("actual_rows", Value::UnsignedInteger(rows)),
            (
                "actual_ms",
                Value::Float(started.elapsed().as_secs_f64() * 1000.0),
            ),
            (
                "rows_examined",
                examined.map_or(Value::Null, Value::UnsignedInteger),
            ),
            (
                "rows_matched",
                scan.map_or(Value::Null, |s| Value::UnsignedInteger(s.matched)),
            ),
            (
                "resident_rows",
                storage_rows.map_or(Value::Null, |s| Value::UnsignedInteger(s.resident)),
            ),
            (
                "decoded_rows",
                storage_rows.map_or(Value::Null, |s| Value::UnsignedInteger(s.decoded)),
            ),
            ("logical_page_reads", page_count(metrics.logical_page_reads)),
            ("page_cache_hits", page_count(metrics.page_cache_hits)),
            ("file_page_reads", page_count(metrics.file_page_reads)),
            ("sealed_rows_pruned", page_count(metrics.sealed_rows_pruned)),
            (
                "sealed_block_decompressions",
                page_count(metrics.sealed_block_decompressions),
            ),
        ];
        let mut record = crate::storage::query::unified::UnifiedRecord::default();
        execution.result.columns = fields.iter().map(|(name, _)| name.to_string()).collect();
        for (name, value) in fields {
            record.set_owned(name.to_string(), value);
        }
        execution.result.records = vec![record];
        if document_source {
            append_document_scan_metrics(
                &mut execution.result.columns,
                &mut execution.result.records,
                document_scan,
            );
        }
        execution.result.pre_serialized_json = None;
        execution.query = raw_query.to_string();
        execution.statement = "explain_analyze";
        execution.engine = "runtime-explain-analyze";
        Ok(execution)
    }

    fn explain_analyze_select_as_rows(
        &self,
        raw_query: &str,
        inner_sql: &str,
        expr: QueryExpr,
    ) -> RedDBResult<RuntimeQueryResult> {
        let explain = self.explain_query(inner_sql)?;
        self.explain_analyze_select_with_explain_as_rows(raw_query, explain, expr)
    }

    fn explain_analyze_select_with_explain_as_rows(
        &self,
        raw_query: &str,
        explain: RuntimeQueryExplain,
        expr: QueryExpr,
    ) -> RedDBResult<RuntimeQueryResult> {
        let source = match &expr {
            QueryExpr::Table(t) => Some(t.table.as_str()),
            _ => None,
        };
        let document_source = source.is_some_and(|s| self.is_document_source(s));
        let show_storage = current_tenant().is_none()
            && source.is_none_or(|s| !self.is_rls_enabled(s))
            && current_auth_identity().is_none_or(|(_, role)| role == crate::auth::Role::Admin);
        let started = std::time::Instant::now();
        let (execution, metrics) =
            reddb_engine::storage::scan_metrics::capture(|| self.execute_query_expr(expr));
        let execution = execution?;
        let elapsed_ms = started.elapsed().as_secs_f64() * 1000.0;
        let actual_rows = execution.result.records.len() as u64;

        let mut columns = vec![
            "op".to_string(),
            "source".to_string(),
            "estimated_rows".to_string(),
            "estimated_cost".to_string(),
            "actual_rows".to_string(),
            "actual_ms".to_string(),
            "depth".to_string(),
            "logical_page_reads".to_string(),
            "page_cache_hits".to_string(),
            "file_page_reads".to_string(),
            "sealed_rows_pruned".to_string(),
            "sealed_block_decompressions".to_string(),
        ];
        let mut records = Vec::new();
        walk_analyze_plan_node(
            &explain.logical_plan.root,
            0,
            actual_rows,
            elapsed_ms,
            &mut records,
        );
        let page_count = |count| {
            if show_storage {
                Value::UnsignedInteger(count)
            } else {
                Value::Null
            }
        };
        for (idx, rec) in records.iter_mut().enumerate() {
            if idx == 0 {
                rec.set_owned(
                    "logical_page_reads".to_string(),
                    page_count(metrics.logical_page_reads),
                );
                rec.set_owned(
                    "page_cache_hits".to_string(),
                    page_count(metrics.page_cache_hits),
                );
                rec.set_owned(
                    "file_page_reads".to_string(),
                    page_count(metrics.file_page_reads),
                );
                rec.set_owned(
                    "sealed_rows_pruned".to_string(),
                    page_count(metrics.sealed_rows_pruned),
                );
                rec.set_owned(
                    "sealed_block_decompressions".to_string(),
                    page_count(metrics.sealed_block_decompressions),
                );
            } else {
                for key in [
                    "logical_page_reads",
                    "page_cache_hits",
                    "file_page_reads",
                    "sealed_rows_pruned",
                    "sealed_block_decompressions",
                ] {
                    rec.set_owned(key.to_string(), Value::Null);
                }
            }
        }

        if document_source {
            append_document_scan_metrics(
                &mut columns,
                &mut records,
                metrics.document_scan.filter(|_| show_storage),
            );
        }

        Ok(RuntimeQueryResult {
            query: raw_query.to_string(),
            mode: explain.mode,
            statement: "explain_analyze",
            engine: "runtime-explain-analyze",
            result: crate::storage::query::unified::UnifiedResult {
                columns,
                records,
                stats: execution.result.stats,
                pre_serialized_json: None,
            },
            affected_rows: 0,
            statement_type: "select",
            bookmark: None,
            notice: None,
        })
    }

    fn explain_analyze_with_params_as_rows(
        &self,
        raw_query: &str,
        inner_sql: &str,
        params: &[Value],
    ) -> RedDBResult<RuntimeQueryResult> {
        if params.is_empty() {
            return self.explain_analyze_as_rows(raw_query, inner_sql);
        }
        if strip_keyword_ci(inner_sql.trim_start(), "SELECT").is_some() {
            let (parsed, vectors) = self.parameterized_query_ast(inner_sql)?;
            let bound =
                crate::storage::query::user_params::bind_with_vectors(&parsed, &vectors, params)
                    .map_err(|err| RedDBError::Validation {
                        message: err.to_string(),
                        validation: crate::json!({
                            "code": "INVALID_PARAMS",
                            "surface": "query.params",
                        }),
                    })?;
            if let QueryExpr::Table(table) = bound {
                if super::query_exec::table_scan::explainable(&table) {
                    return self.explain_analyze_count_as_rows(raw_query, table);
                }
                let bound = QueryExpr::Table(table);
                let explain = self.explain_query_expr(
                    inner_sql,
                    detect_mode(inner_sql),
                    bound.clone(),
                    Vec::new(),
                )?;
                return self.explain_analyze_select_with_explain_as_rows(raw_query, explain, bound);
            }
            let explain = self.explain_query_expr(
                inner_sql,
                detect_mode(inner_sql),
                bound.clone(),
                Vec::new(),
            )?;
            return self.explain_analyze_select_with_explain_as_rows(raw_query, explain, bound);
        }
        Err(RedDBError::Query(
            "EXPLAIN ANALYZE with parameters currently supports SELECT".to_string(),
        ))
    }

    fn explain_analyze_as_rows(
        &self,
        raw_query: &str,
        inner_sql: &str,
    ) -> RedDBResult<RuntimeQueryResult> {
        if strip_keyword_ci(inner_sql.trim_start(), "SELECT").is_some() {
            let expr = parse_multi(inner_sql).map_err(|err| RedDBError::Query(err.to_string()))?;
            if let QueryExpr::Table(ref table) = expr {
                if super::query_exec::table_scan::explainable(table) {
                    if let QueryExpr::Table(table) = expr {
                        return self.explain_analyze_count_as_rows(raw_query, table);
                    }
                }
            }
            return self.explain_analyze_select_as_rows(raw_query, inner_sql, expr);
        }
        if strip_keyword_ci(inner_sql.trim_start(), "VECTOR").is_some() {
            let expr = parse_multi(inner_sql).map_err(|err| RedDBError::Query(err.to_string()))?;
            if matches!(&expr, QueryExpr::Vector(_)) {
                return self.explain_analyze_vector_as_rows(raw_query, expr);
            }
        }
        if !starts_with_dml_keyword(inner_sql) {
            return Err(RedDBError::Query(
                "EXPLAIN ANALYZE currently supports scalar SELECT COUNT(*), INSERT, UPDATE, DELETE, and VECTOR SEARCH"
                    .to_string(),
            ));
        }

        self.check_transaction_write()?;
        let explain = self.explain_query(inner_sql)?;
        let conn_id = current_connection_id();
        if self.inner.transaction_state.in_transaction(conn_id) {
            return Err(RedDBError::Query(
                "EXPLAIN ANALYZE requires no active transaction".to_string(),
            ));
        }

        self.execute_query_inner("BEGIN")?;
        let started = std::time::Instant::now();
        let execution = self.execute_query_inner(inner_sql);
        let elapsed_ms = started.elapsed().as_secs_f64() * 1000.0;
        let rollback = self.execute_query_inner("ROLLBACK");

        let affected_rows = match execution {
            Ok(result) => result.affected_rows,
            Err(err) => {
                rollback?;
                return Err(err);
            }
        };
        rollback?;

        let columns = vec![
            "op".to_string(),
            "source".to_string(),
            "estimated_rows".to_string(),
            "estimated_cost".to_string(),
            "actual_rows".to_string(),
            "actual_ms".to_string(),
            "depth".to_string(),
        ];
        let mut records = Vec::new();
        walk_analyze_plan_node(
            &explain.logical_plan.root,
            0,
            affected_rows,
            elapsed_ms,
            &mut records,
        );

        let result = crate::storage::query::unified::UnifiedResult {
            columns,
            records,
            stats: Default::default(),
            pre_serialized_json: None,
        };

        Ok(RuntimeQueryResult {
            query: raw_query.to_string(),
            mode: explain.mode,
            statement: "explain_analyze",
            engine: "runtime-explain-analyze",
            result,
            affected_rows: 0,
            statement_type: "select",
            bookmark: None,
            notice: None,
        })
    }
}

/// Cap SQL strings retained by `SlowQueryStore` (`DEFAULT_CAP = 10_000`) so
/// large bulk `INSERT` statements (~500 KiB each) cannot pin hundreds of MiB
/// of raw SQL text in heap memory (`B-46b`).
const SLOW_LOG_SQL_MAX_BYTES: usize = 2048;

fn truncate_sql_for_slow_log(query: &str) -> String {
    if query.len() <= SLOW_LOG_SQL_MAX_BYTES {
        return query.to_string();
    }
    let mut end = SLOW_LOG_SQL_MAX_BYTES;
    while end > 0 && !query.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}... [truncated, {} bytes]", &query[..end], query.len())
}

/// `PASSWORD('x')`, `VERIFY_PASSWORD(pw, 'x')`, `SECRET('x')` and so on. Text
/// between the name and the parenthesis can only be a space or a comment.
pub(super) fn calls_password_function(query: &str) -> bool {
    let bytes = query.as_bytes();
    let is_call = |mut rest: &[u8]| loop {
        rest = rest.trim_ascii_start();
        if rest.starts_with(b"(") {
            return true;
        }
        let end: &[u8] = match rest {
            [b'/', b'*', ..] => b"*/",
            [b'-', b'-', ..] => b"\n",
            _ => return false,
        };
        match rest.windows(end.len()).position(|part| part == end) {
            Some(at) => rest = &rest[at + end.len()..],
            None => return false,
        }
    };
    ["password", "secret"].iter().any(|name| {
        bytes.windows(name.len()).enumerate().any(|(at, part)| {
            part.eq_ignore_ascii_case(name.as_bytes()) && is_call(&bytes[at + name.len()..])
        })
    })
}

fn redact_sql_for_slow_log(query: &str) -> String {
    let contains = |word: &[u8]| contains_ascii_ci(query.as_bytes(), word);
    if contains(b"secret") || contains(b"vault") {
        return "secret statement (SQL redacted)".to_string();
    }
    if !contains(b"password") {
        return truncate_sql_for_slow_log(query);
    }
    if calls_password_function(query) {
        return "credential statement (SQL redacted)".to_string();
    }
    let credential_candidate = contains(b"user") && (contains(b"create") || contains(b"alter"));
    if !credential_candidate {
        return truncate_sql_for_slow_log(query);
    }
    match parse_multi(query) {
        Ok(QueryExpr::CreateUser(stmt)) => {
            let target = UserId::from_parts(stmt.tenant.as_deref(), &stmt.username);
            format!("CREATE USER {target} PASSWORD '***' ROLE {}", stmt.role)
        }
        Ok(QueryExpr::AlterUser(stmt))
            if stmt
                .attributes
                .iter()
                .any(|attr| matches!(attr, reddb_rql::ast::AlterUserAttribute::Password(_))) =>
        {
            let target = UserId::from_parts(stmt.tenant.as_deref(), &stmt.username);
            format!("ALTER USER {target} PASSWORD '***'")
        }
        Ok(_) => "credential statement (SQL redacted)".to_string(),
        Err(_) => "credential statement (SQL redacted)".to_string(),
    }
}

fn strip_explain_analyze_prefix(sql: &str) -> Option<&str> {
    let rest = strip_keyword_ci(sql.trim_start(), "EXPLAIN")?.trim_start();
    Some(strip_keyword_ci(rest, "ANALYZE")?.trim_start()).filter(|inner| !inner.is_empty())
}

fn strip_keyword_ci<'a>(sql: &'a str, keyword: &str) -> Option<&'a str> {
    // `get` is None past the end or inside a multi-byte character, where
    // `split_at` would panic (and a release build aborts on panic).
    let head = sql.get(..keyword.len())?;
    let rest = &sql[keyword.len()..];
    if !head.eq_ignore_ascii_case(keyword) {
        return None;
    }
    if rest
        .chars()
        .next()
        .is_some_and(|ch| !ch.is_ascii_whitespace())
    {
        return None;
    }
    Some(rest)
}

fn starts_with_dml_keyword(sql: &str) -> bool {
    let trimmed = sql.trim_start();
    let head_end = trimmed
        .find(|ch: char| ch.is_ascii_whitespace())
        .unwrap_or(trimmed.len());
    let head = &trimmed[..head_end];
    head.eq_ignore_ascii_case("INSERT")
        || head.eq_ignore_ascii_case("UPDATE")
        || head.eq_ignore_ascii_case("DELETE")
}

/// An estimate of a plan, or NULL when it was left out for the caller.
fn estimate_value(estimate: f64) -> Value {
    if estimate.is_nan() {
        return Value::Null;
    }
    Value::Float(estimate)
}

fn plan_node_index_name(
    node: &crate::storage::query::planner::CanonicalLogicalNode,
) -> Option<&str> {
    node.details
        .get("index")
        .or_else(|| node.details.get("index_hint"))
        .map(String::as_str)
}

fn plan_node_has_index(node: &crate::storage::query::planner::CanonicalLogicalNode) -> bool {
    plan_node_index_name(node).is_some() || node.children.iter().any(plan_node_has_index)
}

fn walk_plan_node(
    node: &crate::storage::query::planner::CanonicalLogicalNode,
    depth: usize,
    out: &mut Vec<crate::storage::query::unified::UnifiedRecord>,
    vector_details: bool,
    include_index: bool,
) {
    use std::sync::Arc;
    let mut rec = crate::storage::query::unified::UnifiedRecord::default();
    rec.set_arc(Arc::from("op"), Value::text(node.operator.clone()));
    rec.set_arc(
        Arc::from("source"),
        node.source.clone().map(Value::text).unwrap_or(Value::Null),
    );
    rec.set_arc(
        Arc::from("estimated_rows"),
        estimate_value(node.estimated_rows),
    );
    rec.set_arc(
        Arc::from("estimated_cost"),
        estimate_value(node.operator_cost),
    );
    rec.set_arc(Arc::from("depth"), Value::Integer(depth as i64));
    if vector_details {
        for name in ["access_path_reason", "index_hint"] {
            rec.set_owned(
                name.to_string(),
                node.details
                    .get(name)
                    .cloned()
                    .map(Value::text)
                    .unwrap_or(Value::Null),
            );
        }
    } else if include_index {
        rec.set_arc(
            Arc::from("index"),
            plan_node_index_name(node)
                .map(|name| Value::text(name.to_string()))
                .unwrap_or(Value::Null),
        );
    }
    out.push(rec);
    for child in &node.children {
        walk_plan_node(child, depth + 1, out, vector_details, include_index);
    }
}

fn append_document_scan_metrics(
    columns: &mut Vec<String>,
    records: &mut [crate::storage::query::unified::UnifiedRecord],
    scan: Option<reddb_engine::storage::scan_metrics::DocumentScan>,
) {
    let fields = [
        (
            "borrowed_document_scan",
            scan.map(|s| Value::Boolean(s.borrowed)),
        ),
        (
            "documents_scanned",
            scan.map(|s| Value::UnsignedInteger(s.scanned)),
        ),
        (
            "documents_materialized",
            scan.map(|s| Value::UnsignedInteger(s.materialized)),
        ),
        (
            "documents_fully_decoded",
            scan.and_then(|s| s.fully_decoded)
                .map(Value::UnsignedInteger),
        ),
        (
            "documents_rejected_before_materialization",
            scan.map(|s| Value::UnsignedInteger(s.rejected_before_materialization)),
        ),
    ];
    for (name, mut value) in fields {
        columns.push(name.to_string());
        for record in records.iter_mut() {
            record.set_owned(name.to_string(), value.take().unwrap_or(Value::Null));
        }
    }
}

fn walk_analyze_plan_node(
    node: &crate::storage::query::planner::CanonicalLogicalNode,
    depth: usize,
    affected_rows: u64,
    elapsed_ms: f64,
    out: &mut Vec<crate::storage::query::unified::UnifiedRecord>,
) {
    use std::sync::Arc;
    let mut rec = crate::storage::query::unified::UnifiedRecord::default();
    rec.set_arc(Arc::from("op"), Value::text(node.operator.clone()));
    rec.set_arc(
        Arc::from("source"),
        node.source.clone().map(Value::text).unwrap_or(Value::Null),
    );
    rec.set_arc(
        Arc::from("estimated_rows"),
        estimate_value(node.estimated_rows),
    );
    rec.set_arc(
        Arc::from("estimated_cost"),
        estimate_value(node.operator_cost),
    );
    rec.set_arc(
        Arc::from("actual_rows"),
        Value::UnsignedInteger(if depth == 0 { affected_rows } else { 0 }),
    );
    rec.set_arc(
        Arc::from("actual_ms"),
        Value::Float(if depth == 0 { elapsed_ms } else { 0.0 }),
    );
    rec.set_arc(Arc::from("depth"), Value::Integer(depth as i64));
    out.push(rec);

    for child in &node.children {
        walk_analyze_plan_node(child, depth + 1, 0, 0.0, out);
    }
}

#[cfg(test)]
mod declared_model_validation_tests {
    use super::*;
    use crate::catalog::CollectionModel;
    use crate::storage::no_malloc_hot_paths::measure_allocations;
    use reddb_rql::ast::KvCommand;

    fn get(collection: &str) -> QueryExpr {
        QueryExpr::KvCommand(KvCommand::Get {
            model: CollectionModel::KV,
            collection: collection.into(),
            key: "item".into(),
        })
    }

    #[test]
    fn declared_model_validation_keeps_mismatches_and_observes_contract_changes() {
        let runtime = RedDBRuntime::in_memory().expect("runtime");
        runtime
            .execute_query("KV PUT declared.item = 1")
            .expect("seed");
        runtime
            .validate_model_operations_before_auth(&get("declared"))
            .expect("KV contract");
        let db = runtime.db();
        for (model, name) in [
            (CollectionModel::TABLE, "table"),
            (CollectionModel::Document, "document"),
        ] {
            let mut contract = db.collection_contract("declared").expect("contract");
            contract.declared_model = model;
            db.save_collection_contract(contract)
                .expect("replace contract");
            let error = runtime
                .validate_model_operations_before_auth(&get("declared"))
                .expect_err("mismatch");
            assert_eq!(
                error.to_string(),
                format!("INVALID_OPERATION: model mismatch: expected kv, got {name}")
            );
        }
    }

    #[test]
    fn declared_model_validation_preserves_legacy_inference_and_missing_collections() {
        let runtime = RedDBRuntime::in_memory().expect("runtime");
        let db = runtime.db();
        let store = db.store();
        store
            .create_collection("legacy")
            .expect("legacy collection");
        store
            .get_collection("legacy")
            .expect("manager")
            .insert(crate::storage::UnifiedEntity::table_row(
                crate::storage::EntityId::new(1),
                "legacy",
                1,
                Vec::new(),
            ))
            .expect("uncontracted table row");
        assert!(db.collection_contract("legacy").is_none());
        let error = runtime
            .validate_model_operations_before_auth(&get("legacy"))
            .expect_err("inferred table");
        assert!(error
            .to_string()
            .contains("model mismatch: expected kv, got table"));
        runtime
            .validate_model_operations_before_auth(&get("missing"))
            .expect("missing stays deferred to execution");
    }

    #[test]
    fn declared_model_validation_does_not_treat_orphan_contracts_as_collections() {
        let runtime = RedDBRuntime::in_memory().expect("runtime");
        runtime
            .execute_query("KV PUT declared.item = 1")
            .expect("seed");
        let db = runtime.db();
        let mut contract = db.collection_contract("declared").expect("contract");
        contract.name = "orphan".into();
        contract.declared_model = CollectionModel::TABLE;
        db.save_collection_contract(contract)
            .expect("orphan contract");
        assert!(db.store().get_collection("orphan").is_none());
        runtime
            .validate_model_operations_before_auth(&get("orphan"))
            .expect("no physical collection to validate");
    }

    #[test]
    fn declared_model_validation_allocates_nothing_with_unrelated_collections() {
        let runtime = RedDBRuntime::in_memory().expect("runtime");
        runtime
            .execute_query("KV PUT declared.item = 1")
            .expect("seed");
        let expr = get("declared");
        for unrelated in [0, 64] {
            let db = runtime.db();
            let store = db.store();
            for index in 0..unrelated {
                let name = format!("unrelated_{index}");
                store
                    .create_collection(&name)
                    .expect("unrelated collection");
            }
            runtime
                .validate_model_operations_before_auth(&expr)
                .expect("warm contract cache");
            let (result, count) =
                measure_allocations(|| runtime.validate_model_operations_before_auth(&expr));
            result.expect("declared KV");
            assert_eq!(
                count.allocs, 0,
                "validation must only borrow the target contract"
            );
        }
    }
}

#[cfg(test)]
mod multibyte_sql_tests {
    use super::*;

    #[test]
    fn explain_analyze_prefix_ignores_multibyte_text_at_the_keyword_boundary() {
        // `strip_keyword_ci` used `split_at(keyword.len())`, which panics when
        // that byte offset is inside a multi-byte character.
        for pad in 0..16 {
            for wide in ["é", "日", "😀"] {
                let sql = format!("{}{wide}llo", "a".repeat(pad));
                assert_eq!(strip_explain_analyze_prefix(&sql), None, "{sql:?}");
            }
        }
        assert_eq!(
            strip_explain_analyze_prefix("explain  analyze DELETE FROM t"),
            Some("DELETE FROM t")
        );
    }

    /// One malformed or unusual statement must never take the process down:
    /// release builds abort on panic, so any panic reachable from
    /// `execute_query` is a remote denial of service. Put a multi-byte
    /// character at every byte offset a keyword matcher might slice at.
    #[test]
    fn multibyte_sql_never_panics_execute_query() {
        let rt = RedDBRuntime::in_memory().expect("in-memory runtime");
        let seeds = [
            "",
            "SELECT ",
            "SELECT '",
            "EXPLAIN ",
            "EXPLAIN ANALYZE ",
            "CHECKPOINT ",
            "CHECKOUT ",
            "RESET ",
            "MERGE ",
            "CHERRY PICK ",
            "REVERT ",
            "RESOLVE CONFLICT ",
            "INSERT INTO t VALUES ('",
        ];
        let mut panicked = Vec::new();
        for seed in seeds {
            for pad in 0..16 {
                for wide in ["é", "日", "😀"] {
                    let sql = format!("{seed}{}{wide}llo", "a".repeat(pad));
                    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        let _ = rt.execute_query(&sql);
                    }));
                    if outcome.is_err() {
                        panicked.push(sql);
                    }
                }
            }
        }
        assert!(
            panicked.is_empty(),
            "execute_query panicked on {} statement(s), first: {:?}",
            panicked.len(),
            panicked.first()
        );
    }
}

#[cfg(test)]
mod inline_graph_tvf_tests {
    use super::*;

    fn scopes_for(sql: &str) -> HashSet<String> {
        let expr = reddb_rql::parser::parse(sql).expect("parse").query;
        query_expr_result_cache_scopes(&expr)
    }

    #[test]
    fn inline_tvf_cache_scopes_include_source_collections() {
        // The result-cache key for the inline form must derive from the
        // `nodes`/`edges` source collections so a write to either invalidates
        // the cached result (issue #799).
        let scopes = scopes_for(
            "SELECT * FROM components(nodes => (SELECT id FROM hosts), edges => (SELECT src, dst FROM links))",
        );
        assert!(scopes.contains("hosts"), "nodes source scoped: {scopes:?}");
        assert!(scopes.contains("links"), "edges source scoped: {scopes:?}");
    }

    #[test]
    fn graph_collection_tvf_cache_scope_is_graph_argument() {
        // The graph-collection form materializes the active graph, so a write
        // to any collection must invalidate cached TVF rows.
        let scopes = scopes_for("SELECT * FROM components(g)");
        assert!(scopes.contains("g"), "collection form scoped: {scopes:?}");
        assert!(scopes.contains("\0any"), "every graph scoped: {scopes:?}");
    }

    #[test]
    fn universal_source_scopes_every_collection() {
        for sql in [
            "SELECT * FROM any",
            "SELECT * FROM any a JOIN t b ON a.id = b.id",
            "SELECT * FROM t WHERE id IN (SELECT id FROM any)",
        ] {
            let scopes = scopes_for(sql);
            assert!(scopes.contains("\0any"), "{sql}: {scopes:?}");
        }
        assert!(scopes_for("SELECT 1").is_empty());
        assert!(scopes_for("SELECT CURRENT_TENANT()").is_empty());
    }

    #[test]
    fn abstract_degree_centrality_counts_undirected_endpoints() {
        let nodes = vec!["a".to_string(), "b".to_string(), "c".to_string()];
        let edges = vec![
            ("a".to_string(), "b".to_string(), 1.0_f32),
            ("b".to_string(), "c".to_string(), 1.0_f32),
        ];
        let degrees = abstract_degree_centrality(&nodes, &edges);
        assert_eq!(
            degrees,
            vec![
                ("a".to_string(), 1),
                ("b".to_string(), 2),
                ("c".to_string(), 1),
            ]
        );
    }
}

/// Vault keys the engine itself owns. `SET SECRET` / `DELETE SECRET` share
/// the vault KV space with the IAM policy blobs, the attachment tables and
/// the `SECRET()` column master key; letting a principal with `secret:write`
/// overwrite them is an escalation (allow-all policy after restart) or a
/// permanent data loss (rotated AES key). Provider credentials under
/// `red.secret.ai.*` stay writable — that is the documented use.
fn reject_engine_internal_vault_key(key: &str) -> RedDBResult<()> {
    let lowered = key.to_ascii_lowercase();
    let internal = lowered == "red.secret.aes_key"
        || lowered.starts_with("red.iam.")
        || lowered.starts_with("red.acl.")
        || lowered.starts_with("red.vault.");
    if internal {
        return Err(RedDBError::Query(format!(
            "`{key}` is an engine-internal vault key and cannot be set or deleted through SET/DELETE SECRET"
        )));
    }
    Ok(())
}

/// Optional confinement for `COPY … FROM '<path>'`. When
/// `REDDB_COPY_IMPORT_ROOT` is set, the (canonicalised) source path must live
/// under that directory; otherwise the statement is refused. Unset keeps the
/// historical behaviour (any readable file, admin-only via the privilege
/// gate).
fn confine_copy_from_path(path: &str) -> RedDBResult<()> {
    let Ok(root) = std::env::var("REDDB_COPY_IMPORT_ROOT") else {
        return Ok(());
    };
    let root = std::fs::canonicalize(&root).map_err(|e| {
        RedDBError::Query(format!(
            "REDDB_COPY_IMPORT_ROOT `{root}` is not usable: {e}"
        ))
    })?;
    let resolved = std::fs::canonicalize(path)
        .map_err(|e| RedDBError::Query(format!("COPY FROM `{path}`: {e}")))?;
    if !resolved.starts_with(&root) || !resolved.is_file() {
        return Err(RedDBError::Query(format!(
            "COPY FROM `{path}` is outside the configured import root"
        )));
    }
    Ok(())
}

#[cfg(test)]
mod query_lifecycle_telemetry_tests {
    use super::*;

    #[test]
    fn failed_queries_do_not_enter_the_select_histogram() {
        let runtime = RedDBRuntime::in_memory().expect("runtime");
        runtime
            .execute_query("CREATE TABLE latency_probe (id INT, n INT)")
            .expect("create probe table");
        let count = |kind| {
            runtime
                .query_latency_snapshot()
                .into_iter()
                .find(|histogram| histogram.kind == kind)
                .map_or(0, |histogram| histogram.count)
        };
        let before_select = count("select");
        let before_internal = count("internal");

        assert!(runtime.execute_query("INSERT INTO").is_err());
        assert!(runtime
            .execute_query_with_params("UPDATE latency_probe SET n = $2", &[Value::Integer(1)])
            .is_err());
        assert_eq!(count("select"), before_select);
        assert_eq!(count("internal"), before_internal + 2);

        runtime
            .execute_query("SELECT n FROM latency_probe")
            .expect("select probe table");
        assert_eq!(count("select"), before_select + 1);
    }
}

#[cfg(test)]
mod result_cache_execution_tests {
    use super::*;

    const QUERY: &str = "SELECT SUM(n) AS n FROM result_cache_probe";

    fn runtime_with_rows(cache_enabled: bool) -> RedDBRuntime {
        let runtime = RedDBRuntime::in_memory().expect("runtime");
        runtime
            .execute_query("CREATE TABLE result_cache_probe (id INT, n INT)")
            .expect("create table");
        runtime
            .execute_query(
                "INSERT INTO result_cache_probe (id, n) VALUES (1, 10), (2, 20), (3, 30)",
            )
            .expect("seed rows");
        runtime
            .execute_query(&format!(
                "SET CONFIG runtime.result_cache.enabled = {cache_enabled}"
            ))
            .expect("configure result cache");
        runtime
    }

    fn aggregate_value(runtime: &RedDBRuntime) -> i64 {
        let result = runtime.execute_query(QUERY).expect("aggregate query");
        match result.result.records[0].get("n") {
            Some(reddb_types::Value::Integer(value)) => *value,
            other => panic!("expected integer aggregate, got {other:?}"),
        }
    }

    #[test]
    fn hot_hit_bypasses_query_execution_pipeline() {
        let runtime = runtime_with_rows(true);
        reset_result_cache_miss_executions();
        let before = runtime.result_cache_metrics();

        assert_eq!(aggregate_value(&runtime), 60);
        assert_eq!(result_cache_miss_executions(), 1);
        assert_eq!(aggregate_value(&runtime), 60);

        let after = runtime.result_cache_metrics();
        assert_eq!(
            result_cache_miss_executions(),
            1,
            "hit re-entered the executor"
        );
        assert_eq!(after.0 - before.0, 1, "second read must be a cache hit");
        assert_eq!(after.1 - before.1, 1, "first read must populate the cache");
    }

    #[test]
    fn disabled_cache_executes_every_read() {
        let runtime = runtime_with_rows(false);
        reset_result_cache_miss_executions();
        let before = runtime.result_cache_metrics();

        assert_eq!(aggregate_value(&runtime), 60);
        assert_eq!(aggregate_value(&runtime), 60);

        assert_eq!(result_cache_miss_executions(), 2);
        assert_eq!(
            runtime.result_cache_metrics(),
            before,
            "disabled cache must not report lookups"
        );
    }

    #[test]
    fn table_write_forces_one_reexecution_then_hits_again() {
        let runtime = runtime_with_rows(true);
        assert_eq!(aggregate_value(&runtime), 60);
        assert_eq!(aggregate_value(&runtime), 60);
        runtime
            .execute_query("INSERT INTO result_cache_probe (id, n) VALUES (4, 40)")
            .expect("mutate cached table");
        reset_result_cache_miss_executions();
        let before = runtime.result_cache_metrics();

        assert_eq!(aggregate_value(&runtime), 100);
        assert_eq!(result_cache_miss_executions(), 1);
        assert_eq!(aggregate_value(&runtime), 100);

        let after = runtime.result_cache_metrics();
        assert_eq!(result_cache_miss_executions(), 1);
        assert_eq!(after.0 - before.0, 1, "post-write result must become hot");
        assert_eq!(
            after.1 - before.1,
            1,
            "write must invalidate the old result"
        );
    }
}

#[cfg(test)]
mod security_gate_tests {
    use super::*;
    use crate::auth::store::AuthStore;
    use crate::auth::{AuthConfig, Role};

    /// Clears the thread-local identity on drop so one test's principal
    /// never leaks into the next on a shared thread.
    struct IdentityGuard;

    impl IdentityGuard {
        fn install(username: &str, role: Role) -> Self {
            set_current_auth_identity(username.to_string(), role);
            Self
        }
    }

    impl Drop for IdentityGuard {
        fn drop(&mut self) {
            clear_current_auth_identity();
        }
    }

    struct ScopedIdentityGuard;

    impl ScopedIdentityGuard {
        fn install(tenant: &str, username: &str, role: Role) -> Self {
            crate::runtime::execution_context::set_current_auth_principal(
                crate::auth::UserId::scoped(tenant, username),
                role,
            );
            set_current_tenant(tenant.to_string());
            Self
        }
    }

    impl Drop for ScopedIdentityGuard {
        fn drop(&mut self) {
            clear_current_auth_identity();
            clear_current_tenant();
        }
    }

    fn runtime_with_user(username: &str, role: Role) -> RedDBRuntime {
        let store = std::sync::Arc::new(AuthStore::new(AuthConfig {
            enabled: true,
            session_ttl_secs: 60,
            require_auth: true,
            auto_encrypt_storage: false,
            vault_enabled: false,
            cert: Default::default(),
            oauth: Default::default(),
        }));
        store.create_user(username, "pw", role).expect("user");
        let runtime =
            RedDBRuntime::with_options(crate::api::RedDBOptions::in_memory()).expect("runtime");
        runtime.set_auth_store(store);
        runtime
    }

    fn runtime_with_store(username: &str, role: Role) -> (RedDBRuntime, std::sync::Arc<AuthStore>) {
        let store = std::sync::Arc::new(AuthStore::new(AuthConfig {
            enabled: true,
            session_ttl_secs: 60,
            require_auth: true,
            auto_encrypt_storage: false,
            vault_enabled: false,
            cert: Default::default(),
            oauth: Default::default(),
        }));
        store.create_user(username, "pw", role).expect("user");
        let runtime =
            RedDBRuntime::with_options(crate::api::RedDBOptions::in_memory()).expect("runtime");
        runtime.set_auth_store(std::sync::Arc::clone(&store));
        (runtime, store)
    }

    #[test]
    fn tenant_credential_cannot_override_credential_scope() {
        use crate::runtime::within_clause::{FieldOverride, ScopeOverride};

        let store = std::sync::Arc::new(AuthStore::new(AuthConfig {
            enabled: true,
            require_auth: true,
            ..AuthConfig::default()
        }));
        store
            .create_user_in_tenant(Some("acme"), "admin", "pw", Role::Admin)
            .expect("tenant admin");
        let runtime =
            RedDBRuntime::with_options(crate::api::RedDBOptions::in_memory()).expect("runtime");
        runtime.set_auth_store(store);
        let _identity = ScopedIdentityGuard::install("acme", "admin", Role::Admin);

        runtime
            .execute_query("WITHIN TENANT 'acme' SELECT 1")
            .expect("own tenant remains valid");
        for sql in [
            "WITHIN TENANT 'globex' SELECT 1",
            "WITHIN TENANT NULL SELECT 1",
            "WITHIN TENANT 'acme' USER 'other' SELECT 1",
            "WITHIN TENANT 'acme' AS ROLE 'read' SELECT 1",
        ] {
            assert!(runtime.execute_query(sql).is_err(), "must reject {sql}");
        }
        assert!(runtime
            .execute_query_with_scope(
                "SELECT 1",
                ScopeOverride {
                    tenant: FieldOverride::Set("globex".to_string()),
                    ..ScopeOverride::default()
                },
            )
            .is_err());

        set_current_connection_id(44_201);
        runtime.execute_query("BEGIN").expect("begin");
        assert!(runtime.execute_query("SET LOCAL TENANT 'globex'").is_err());
        runtime.execute_query("ROLLBACK").expect("rollback");
        clear_current_connection_id();
    }

    #[test]
    fn tenant_admin_sql_user_lifecycle_is_tenant_bounded() {
        let store = std::sync::Arc::new(AuthStore::new(AuthConfig {
            enabled: true,
            require_auth: true,
            ..AuthConfig::default()
        }));
        store
            .create_user_in_tenant(Some("acme"), "admin", "pw", Role::Admin)
            .expect("tenant admin");
        let runtime =
            RedDBRuntime::with_options(crate::api::RedDBOptions::in_memory()).expect("runtime");
        runtime.set_auth_store(std::sync::Arc::clone(&store));
        let _identity = ScopedIdentityGuard::install("acme", "admin", Role::Admin);

        runtime
            .execute_query("CREATE USER acme.alice PASSWORD 'pw' ROLE read")
            .expect("same-tenant create");
        assert!(runtime
            .execute_query("CREATE USER globex.alice PASSWORD 'pw' ROLE read")
            .is_err());
        assert!(runtime
            .execute_query("ALTER USER globex.alice PASSWORD 'owned'")
            .is_err());
        let cross_tenant_allow = crate::auth::policies::Policy::from_json_str(
            r#"{
                "id":"tenant-cross-user",
                "version":1,
                "statements":[{
                    "effect":"allow",
                    "actions":["user:create","user:password:change"],
                    "resources":["user:tenant/globex/*"]
                }]
            }"#,
        )
        .expect("cross-tenant policy");
        store.put_policy(cross_tenant_allow).expect("put policy");
        store
            .attach_policy(
                crate::auth::store::PrincipalRef::User(crate::auth::UserId::scoped(
                    "acme", "admin",
                )),
                "tenant-cross-user",
            )
            .expect("attach policy");
        assert!(runtime
            .execute_query("CREATE USER globex.bob PASSWORD 'pw' ROLE read")
            .is_err());
        assert!(store.get_user(Some("globex"), "alice").is_none());
        assert!(store.get_user(Some("globex"), "bob").is_none());
    }

    #[test]
    fn slow_log_redacts_user_password_statements() {
        for sql in [
            "CREATE USER alice PASSWORD 'super-secret' ROLE admin",
            "CREATE USER acme.alice PASSWORD 'super-secret' ROLE read",
            "ALTER USER alice PASSWORD 'super-secret'",
            "AlTeR UsEr acme.alice PaSsWoRd 'super-secret'",
            "EXPLAIN CREATE USER alice PASSWORD 'super-secret' ROLE read",
            "EXPLAIN ALTER USER alice PASSWORD 'super-secret'",
            "ALTER USER alice PASSWORD 'unterminated",
            "INSERT INTO accounts (id, pw) VALUES (1, PASSWORD('super-secret'))",
            "UPDATE accounts SET pw = password ('super-secret') WHERE id = 1",
            "INSERT INTO accounts (pw) VALUES (PASSWORD /* why */ ('super-secret'))",
            "INSERT INTO accounts (pw) VALUES (PASSWORD -- why\n ('super-secret'))",
            "SELECT id FROM accounts WHERE VERIFY_PASSWORD(pw, 'super-secret') = TRUE",
        ] {
            let redacted = redact_sql_for_slow_log(sql);
            assert!(!redacted.contains("super-secret"), "leaked from {sql}");
            assert!(!redacted.contains("unterminated"), "leaked from {sql}");
        }
        assert_eq!(
            redact_sql_for_slow_log("SELECT password FROM accounts"),
            "SELECT password FROM accounts"
        );
        let columns = "INSERT INTO accounts (id, password) VALUES (1, $1)";
        assert_eq!(redact_sql_for_slow_log(columns), columns);

        // `B-46b`: oversized bulk mutation SQL is truncated without leaking
        // hundreds of KiB into `SlowQueryStore`, while preserving valid UTF-8.
        let huge = format!(
            "INSERT INTO bench_kv KV (key, value) VALUES ('k', '{}é{}')",
            "a".repeat(2000),
            "b".repeat(520_000)
        );
        let truncated = redact_sql_for_slow_log(&huge);
        assert!(
            truncated.len() <= SLOW_LOG_SQL_MAX_BYTES + 48,
            "oversized SQL must be capped, got {} bytes",
            truncated.len()
        );
        assert!(truncated.ends_with(&format!("... [truncated, {} bytes]", huge.len())));

        // Even an oversized statement containing a secret/vault keyword is
        // still fully redacted rather than truncated.
        let huge_secret = format!(
            "VAULT PUT secrets.k = '{}'",
            "x".repeat(SLOW_LOG_SQL_MAX_BYTES * 2)
        );
        assert_eq!(
            redact_sql_for_slow_log(&huge_secret),
            "secret statement (SQL redacted)"
        );
    }

    #[test]
    fn b46b_parameterized_query_ast_bypasses_plan_cache_for_kv_and_large_mutations() {
        let runtime = RedDBRuntime::in_memory().expect("runtime");
        runtime
            .execute_query("CREATE KV IF NOT EXISTS kv_param_bypass")
            .expect("create kv");
        runtime
            .execute_query("CREATE TABLE tbl_param_bypass (id INTEGER PRIMARY KEY, body TEXT)")
            .expect("create table");

        // Keyed KV DSL bypasses plan cache on parameterized AST path.
        runtime
            .parameterized_query_ast("KV PUT kv_param_bypass.k1 = 'v1'")
            .expect("kv put ast");
        assert_eq!(runtime.inner.query_cache.read().stats().size, 0);

        // Large parameterized mutation (> 2 KiB SQL text) bypasses plan cache.
        let padding = "x".repeat(2100);
        let large_insert =
            format!("INSERT INTO tbl_param_bypass (id, body) VALUES ($1, '{padding}')");
        runtime
            .execute_query_with_params(&large_insert, &[Value::Integer(1)])
            .expect("large parameterized insert");
        assert_eq!(runtime.inner.query_cache.read().stats().size, 0);

        // Small parameterized SELECT still populates plan cache normally.
        runtime
            .parameterized_query_ast("SELECT body FROM tbl_param_bypass WHERE id = $1")
            .expect("small parameterized select ast");
        assert_eq!(runtime.inner.query_cache.read().stats().size, 1);
    }

    #[test]
    fn nested_reads_need_select_on_the_inner_table() {
        use crate::auth::privileges::{Action, GrantPrincipal, Resource};
        use crate::auth::UserId;
        let (runtime, store) = runtime_with_store("ro", Role::Read);
        runtime
            .execute_query("CREATE TABLE gate_open (a INTEGER)")
            .expect("create");
        runtime
            .execute_query("CREATE TABLE gate_closed (b INTEGER)")
            .expect("create");
        // One explicit grant switches the legacy fallback off, so `ro`
        // may read exactly `gate_open`.
        store
            .grant(
                &UserId::from_parts(None, "admin"),
                Role::Admin,
                GrantPrincipal::User(UserId::from_parts(None, "ro")),
                Resource::table_from_name("gate_open"),
                vec![Action::Select],
                false,
                None,
            )
            .expect("grant");
        let _identity = IdentityGuard::install("ro", Role::Read);
        runtime
            .execute_query("SELECT * FROM (SELECT a FROM gate_open) s")
            .expect("derived table over a granted table is fine");
        // The outer statement names only the synthetic subquery table, so
        // the inner table used to be read with no check at all.
        for sql in [
            "SELECT * FROM (SELECT b FROM gate_closed) s",
            "SELECT a FROM gate_open WHERE a IN (SELECT b FROM gate_closed)",
        ] {
            let err = runtime
                .execute_query(sql)
                .expect_err("nested read of an ungranted table must be refused");
            assert!(
                err.to_string().contains("permission denied"),
                "{sql}: unexpected error: {err}"
            );
        }
    }

    #[test]
    fn policy_listings_are_self_or_policy_management() {
        let (runtime, store) = runtime_with_store("ro", Role::Read);
        store.create_user("other", "pw", Role::Read).expect("user");
        let _identity = IdentityGuard::install("ro", Role::Read);
        runtime
            .execute_query("SHOW EFFECTIVE PERMISSIONS FOR ro")
            .expect("a principal may inspect its own permissions");
        let err = runtime
            .execute_query("SHOW EFFECTIVE PERMISSIONS FOR other")
            .expect_err("inspecting another principal is policy management");
        assert!(
            err.to_string().contains("permission denied"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn secret_columns_stay_masked_for_readers_without_secret_read() {
        use reddb_types::Value;
        let (runtime, store) = runtime_with_store("ro", Role::Read);
        store.create_user("root", "pw", Role::Admin).expect("admin");
        store.ensure_vault_secret_key();
        runtime
            .execute_query(
                "INSERT INTO creds_gate (name, token) VALUES ('stripe', SECRET('sk_live_abc'))",
            )
            .expect("insert");

        let token_for = |username: &str, role: Role| {
            let _identity = IdentityGuard::install(username, role);
            let result = runtime
                .execute_query("SELECT name, token FROM creds_gate")
                .expect("select");
            result.result.records[0]
                .get("token")
                .cloned()
                .expect("token column")
        };
        // Ordinary SELECT stays masked for every role. Plaintext retrieval
        // requires an explicit reveal operation.
        assert!(
            matches!(token_for("ro", Role::Read), Value::Secret(_)),
            "a read-role principal must see the column masked"
        );
        assert!(matches!(token_for("root", Role::Admin), Value::Secret(_)));
    }

    #[test]
    fn store_wide_operations_need_the_admin_tier() {
        let runtime = runtime_with_user("bob", Role::Write);
        let _identity = IdentityGuard::install("bob", Role::Write);
        // These fell through the gate's wildcard arm, so a write-role
        // principal could scrub or vacuum the store.
        for sql in ["VACUUM", "SCRUB"] {
            let err = runtime
                .execute_query(sql)
                .expect_err("store-wide operation must be refused for a non-admin");
            assert!(
                err.to_string().contains("permission denied"),
                "{sql}: unexpected error: {err}"
            );
        }
    }

    #[test]
    fn explain_needs_the_privilege_of_the_statement_it_plans() {
        let runtime = runtime_with_user("ro", Role::Read);
        let _identity = IdentityGuard::install("ro", Role::Read);
        runtime
            .execute_query("EXPLAIN SELECT 1 AS one")
            .expect("planning a read is a read");
        // EXPLAIN used to bypass the gate entirely, so a read-only
        // principal could plan any write and read the schema back.
        let err = runtime
            .execute_query("EXPLAIN INSERT INTO gate_t (a) VALUES (1)")
            .expect_err("planning a write needs the write privilege");
        assert!(
            err.to_string().contains("permission denied"),
            "unexpected EXPLAIN error: {err}"
        );
    }

    #[test]
    fn copy_from_a_server_path_is_admin_only() {
        let runtime = runtime_with_user("bob", Role::Write);
        let _identity = IdentityGuard::install("bob", Role::Write);
        // `COPY … FROM '<path>'` opens a file on the *server*, so a
        // write-role principal used to be able to read /proc/self/environ
        // (admin token, vault certificate, cloud keys) into a table.
        let err = runtime
            .execute_query("COPY leak FROM '/etc/hostname'")
            .expect_err("COPY FROM must be refused for a non-admin");
        assert!(
            err.to_string().contains("permission denied"),
            "unexpected COPY error: {err}"
        );
    }

    #[test]
    fn vcs_history_rewrites_are_admin_only() {
        let runtime = runtime_with_user("bob", Role::Write);
        let _identity = IdentityGuard::install("bob", Role::Write);
        // VCS commands were dispatched before the statement frame was built,
        // so `RESET HARD TO` ran with no privilege check at all.
        let err = runtime
            .execute_query("RESET HARD TO 'deadbeef'")
            .expect_err("RESET must be refused for a non-admin");
        assert!(
            err.to_string().contains("permission denied"),
            "unexpected RESET error: {err}"
        );
    }

    #[test]
    fn ai_provider_config_writes_are_admin_only() {
        let runtime = runtime_with_user("bob", Role::Write);
        let _identity = IdentityGuard::install("bob", Role::Write);
        // This namespace decides which vault secret is sent, as a bearer, to
        // which host — the exfiltration primitive behind the SET CONFIG gap.
        let err = runtime
            .execute_query(
                "SET CONFIG ai.providers.openai.tokens.default.secret_ref = 'red.secret.aes_key'",
            )
            .expect_err("AI provider config must be refused for a non-admin");
        assert!(
            err.to_string().contains("permission denied"),
            "unexpected SET CONFIG error: {err}"
        );
    }

    #[test]
    fn engine_internal_vault_keys_are_not_writable_through_set_secret() {
        let runtime = runtime_with_user("root", Role::Admin);
        let _identity = IdentityGuard::install("root", Role::Admin);
        // Even an admin must not overwrite the IAM policy blob (an allow-all
        // policy would survive a restart) or the `SECRET()` master key
        // (rotating it destroys every encrypted column value).
        for key in [
            "red.iam.policies",
            "red.iam.attachments.users",
            "red.secret.aes_key",
        ] {
            let err = runtime
                .execute_query(&format!("SET SECRET {key} = 'x'"))
                .expect_err("engine-internal vault key must be refused");
            assert!(
                err.to_string().contains("engine-internal"),
                "unexpected error for {key}: {err}"
            );
        }
    }
}
