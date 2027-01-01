pub(crate) use super::authz::policy_columns::*;
use super::*;
use crate::application::vcs::AsOfSpec;
use crate::auth::UserId;
use crate::catalog::CollectionModel;
#[cfg(all(feature = "server", not(target_family = "wasm")))]
use crate::cluster::live_coordinator::ClusterBloomShadowMode;
use crate::replication::cdc::{ChangeOperation, ChangeRecord};
use crate::replication::swap_db::RebootstrapInProgress;
use crate::replication::CausalBookmark;
use crate::runtime::continuous_materialized_view::MaterializedViewDescriptor;
use crate::runtime::control_events::Outcome;
use crate::runtime::schema_vocabulary::DdlEvent;
use crate::runtime::write_gate::WriteKind;
use crate::runtime::CausalSession;
use crate::storage::query::nesting;
use crate::storage::query::planner::CanonicalLogicalNode;
use crate::storage::query::unified::UnifiedExecutor;
use crate::storage::unified::store::{publication_fence, MvccVacuumStats};
use crate::telemetry::slow_query_logger::QueryKind;
use crate::utils::contains_ascii_ci;
use reddb_engine::storage::scan_metrics::DocumentScan;
use reddb_rql::ast::{AsOfClause, Expr as RqlExpr, SelectItem, TableSource};
use reddb_rql::parser::VectorBindings;
use std::time::{Duration, Instant};

pub(crate) use super::graph_tvf::{abstract_degree_centrality, is_graph_tvf_name};
pub(crate) use super::rls_injection::{
    apply_foreign_table_filters, inject_rls_filters, inject_rls_into_join, rls_is_enabled,
    rls_policy_filter, rls_policy_filter_for_kind,
};
pub(crate) use super::vcs_command::{
    parse_runtime_vcs_command, strip_explain_prefix, walk_collections,
};

pub(crate) use super::impl_audit_control::{
    control_event_outcome_for_error, query_audit_plan, query_control_event_specs,
    QueryControlEventSpec,
};
pub(crate) use super::impl_config_secret::{
    config_sql_value_to_json, insert_config_json_path, secret_sql_value_to_string,
    seed_storage_deploy_config, show_config_json_result,
};
pub(super) use super::impl_core_outer_scope::{
    derived_row, first_column_values, names_outer_scope, table_scopes, OuterScope,
};
pub(crate) use super::impl_core_result_cache_scopes::collect_table_refs;
pub(super) use super::impl_core_result_cache_scopes::query_expr_result_cache_scopes;

pub(crate) use super::impl_lifecycle::view_records_to_entities;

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

fn recursive_cte_values(result: UnifiedResult, width: usize) -> RedDBResult<Vec<Vec<RqlExpr>>> {
    crate::bail_if!(
        result.columns.len() != width && !result.records.is_empty(),
        RedDBError::query("recursive CTE queries must have the same column count")
    );
    Ok(result
        .records
        .iter()
        .map(|rec| {
            result
                .columns
                .iter()
                .map(|c| RqlExpr::lit(rec.get(c).cloned().unwrap_or(Value::Null)))
                .collect()
        })
        .collect())
}

pub(super) use reddb_rql::modes::detect::has_with_prefix;

pub(super) fn parse_for_binding(sql: &str) -> RedDBResult<(QueryExpr, VectorBindings)> {
    if has_with_prefix(sql) {
        let (parsed, vectors) =
            reddb_rql::parser::parse_for_binding(sql).map_err(RedDBError::query)?;
        let query =
            crate::storage::query::executors::inline_ctes(parsed).map_err(RedDBError::query)?;
        Ok((query, vectors))
    } else {
        reddb_rql::modes::parse_multi_for_binding(sql).map_err(RedDBError::query)
    }
}

fn may_have_as_of(sql: &str) -> bool {
    let text = sql.as_bytes();
    (2..text.len()).any(|at| {
        if !text[at..]
            .get(..2)
            .is_some_and(|w| w.eq_ignore_ascii_case(b"of"))
            || text
                .get(at + 2)
                .is_some_and(|b| b.is_ascii_alphanumeric() || *b == b'_')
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
            || (space.contains(&b'\n')
                && before
                    .rsplit(|b| *b == b'\n')
                    .next()
                    .is_some_and(|line| line.windows(2).any(|w| w == b"--")))
    })
}

pub(super) fn refuse_nested_as_of(sql: &str) -> RedDBResult<()> {
    if !may_have_as_of(sql) {
        return Ok(());
    }
    let Ok(parsed) = reddb_rql::parser::parse(sql) else {
        return Ok(());
    };
    nesting::check_versions(&parsed).map_err(RedDBError::Query)
}

pub(super) fn peek_top_level_as_of_with_table(sql: &str) -> Option<(AsOfSpec, Option<String>)> {
    if !may_have_as_of(sql) {
        return None;
    }
    let QueryExpr::Table(table) = reddb_rql::parser::parse(sql).ok()?.query else {
        return None;
    };
    let spec = match table.as_of? {
        AsOfClause::Commit(h) => AsOfSpec::Commit(h),
        AsOfClause::Branch(b) => AsOfSpec::Branch(b),
        AsOfClause::Tag(t) => AsOfSpec::Tag(t),
        AsOfClause::TimestampMs(ts) => AsOfSpec::TimestampMs(ts),
        AsOfClause::Snapshot(x) => AsOfSpec::Snapshot(x),
        AsOfClause::SystemTime(expr) => AsOfSpec::SystemTime(expr),
    };
    let name = (!table.table.is_empty() && table.table != "any").then_some(table.table);
    Some((spec, name))
}

pub(super) fn query_has_volatile_builtin(sql: &str) -> bool {
    const VOLATILE_TOKENS: &[&[u8]] = &[
        b"pg_advisory_lock",
        b"pg_try_advisory_lock",
        b"pg_advisory_unlock",
        b"random()",
        b"uuidv7(",
        b"uuid_v7(",
        b"gen_random_uuid(",
        b"$config",
        b"$secret",
        b"$red.secret",
        b"$kv",
        b"semantic_cache_",
    ];
    let bytes = sql.as_bytes();
    let (has_dollar, has_paren, has_underscore) = (
        bytes.contains(&b'$'),
        bytes.contains(&b'('),
        bytes.contains(&b'_'),
    );
    if !has_dollar && !has_paren && !has_underscore {
        return false;
    }
    VOLATILE_TOKENS.iter().any(|needle| {
        let gate = if needle[0] == b'$' {
            has_dollar
        } else if needle.contains(&b'(') {
            has_paren
        } else {
            has_underscore
        };
        gate && contains_ascii_ci(bytes, needle)
    })
}

pub(super) fn query_is_ask_statement(sql: &str) -> bool {
    let trimmed = sql.trim_start();
    let end = trimmed
        .find(|c: char| c.is_whitespace() || c == '(' || c == ';')
        .unwrap_or(trimmed.len());
    trimmed[..end].eq_ignore_ascii_case("ASK")
}

pub(super) fn intent_lock_modes_for(
    expr: &QueryExpr,
) -> Option<(
    crate::runtime::lock_manager::LockMode,
    crate::runtime::lock_manager::LockMode,
)> {
    use crate::runtime::lock_manager::LockMode::{Exclusive, IntentExclusive, IntentShared};
    use QueryExpr as Q;
    let is = Some((IntentShared, IntentShared));
    let ix = Some((IntentExclusive, IntentExclusive));
    let ex = Some((IntentExclusive, Exclusive));
    match expr {
        Q::Table(_)
        | Q::Join(_)
        | Q::Vector(_)
        | Q::Hybrid(_)
        | Q::Graph(_)
        | Q::Path(_)
        | Q::Ask(_)
        | Q::SearchCommand(_)
        | Q::GraphCommand(_)
        | Q::RankOf(_)
        | Q::ApproxRankOf(_)
        | Q::RankRange(_)
        | Q::QueueSelect(_) => is,
        Q::Insert(_) | Q::Update(_) | Q::Delete(_) | Q::QueueCommand(QueueCommand::Move { .. }) => {
            ix
        }
        Q::QueueCommand(_) => is,
        Q::StreamCommand(
            StreamCommand::Read {
                auto_commit: false, ..
            }
            | StreamCommand::GetOffset { .. }
            | StreamCommand::Len { .. },
        ) => is,
        Q::StreamCommand(_) => ix,
        Q::CreateIndex(q) if q.concurrently => ix,
        Q::CreateTable(_)
        | Q::CreateCollection(_)
        | Q::CreateVector(_)
        | Q::DropTable(_)
        | Q::DropGraph(_)
        | Q::DropVector(_)
        | Q::DropDocument(_)
        | Q::DropKv(_)
        | Q::DropCollection(_)
        | Q::Truncate(_)
        | Q::AlterTable(_)
        | Q::CreateIndex(_)
        | Q::DropIndex(_)
        | Q::CreateTimeSeries(_)
        | Q::CreateMetric(_)
        | Q::AlterMetric(_)
        | Q::CreateSlo(_)
        | Q::DropTimeSeries(_)
        | Q::CreateQueue(_)
        | Q::AlterQueue(_)
        | Q::DropQueue(_)
        | Q::CreateStream(_)
        | Q::AlterStream(_)
        | Q::DropStream(_)
        | Q::CreateTree(_)
        | Q::DropTree(_)
        | Q::CreatePolicy(_)
        | Q::DropPolicy(_)
        | Q::CreateView(_)
        | Q::DropView(_)
        | Q::RefreshMaterializedView(_)
        | Q::CreateSchema(_)
        | Q::DropSchema(_)
        | Q::CreateSequence(_)
        | Q::DropSequence(_)
        | Q::CreateServer(_)
        | Q::DropServer(_)
        | Q::CreateForeignTable(_)
        | Q::DropForeignTable(_) => ex,
        _ => None,
    }
}

pub(super) fn collections_referenced(expr: &QueryExpr) -> Vec<String> {
    let mut out = Vec::new();
    walk_collections(expr, &mut out);
    out.sort();
    out.dedup();
    out
}

fn rows_written_out(insert: &InsertQuery) -> usize {
    insert.values.len().max(insert.value_exprs.len())
}

enum CommonDispatch {
    Done(RedDBResult<RuntimeQueryResult>),
    EarlyReturn(RedDBResult<RuntimeQueryResult>),
    Unhandled(Box<QueryExpr>),
}

macro_rules! try_early {
    ($expr:expr) => {
        match $expr {
            Ok(val) => val,
            Err(err) => return CommonDispatch::EarlyReturn(Err(err.into())),
        }
    };
}

macro_rules! bail_early {
    ($cond:expr, $err:expr) => {
        if $cond {
            return CommonDispatch::EarlyReturn(Err($err));
        }
    };
}

impl RedDBRuntime {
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
    #[cfg(test)]
    #[track_caller]
    pub(crate) fn exec(&self, query: &str) -> RuntimeQueryResult {
        self.execute_query(query)
            .unwrap_or_else(|err| panic!("{query} {err:?}"))
    }
    #[cfg(test)]
    #[track_caller]
    pub(crate) fn exec_params(&self, query: &str, params: &[Value]) -> RuntimeQueryResult {
        self.execute_query_with_params(query, params)
            .unwrap_or_else(|err| panic!("query failed: {query}\nerror: {err:?}"))
    }
    #[cfg(test)]
    #[track_caller]
    pub(crate) fn exec_err(&self, query: &str) -> RedDBError {
        match self.execute_query(query) {
            Err(err) => err,
            Ok(res) => panic!("{query} {res:?}"),
        }
    }
    #[cfg(test)]
    #[track_caller]
    pub(crate) fn rows(&self, query: &str) -> Vec<UnifiedRecord> {
        self.exec(query).result.records
    }
    #[cfg(test)]
    #[track_caller]
    pub(crate) fn mem() -> Self {
        Self::in_memory().unwrap()
    }
    #[cfg(test)]
    #[track_caller]
    pub(crate) fn temp_persistent(file: &str) -> (tempfile::TempDir, Self) {
        let dir = tempfile::tempdir().unwrap();
        let rt = Self::with_options(RedDBOptions::persistent(dir.path().join(file))).unwrap();
        (dir, rt)
    }
    pub fn execute_query_with_params(
        &self,
        query: &str,
        params: &[Value],
    ) -> RedDBResult<RuntimeQueryResult> {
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
    pub fn execute_prepared_query(
        &self,
        query: &str,
        expr: QueryExpr,
    ) -> RedDBResult<RuntimeQueryResult> {
        self.execute_prepared(query, expr, None)
    }
    pub(super) fn execute_prepared(
        &self,
        query: &str,
        expr: QueryExpr,
        values: Option<&[Value]>,
    ) -> RedDBResult<RuntimeQueryResult> {
        let started = std::time::Instant::now();
        self.inner.node_load_telemetry.query_start();
        let receipt = super::transactional_replication::CommitReceiptScope::begin(self);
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
    pub(super) fn execute_prepared_lazy(
        &self,
        query: &str,
        values: Option<&[Value]>,
        bind: impl Fn() -> RedDBResult<QueryExpr>,
    ) -> RedDBResult<RuntimeQueryResult> {
        let started = std::time::Instant::now();
        self.inner.node_load_telemetry.query_start();
        let receipt = super::transactional_replication::CommitReceiptScope::begin(self);
        let result = self.again_after_locked_rows(query, || {
            self.with_definitions(|| {
                self.in_statement_scope(query, |query| {
                    if let Some(result) =
                        values.and_then(|values| self.take_short_way(query, values))
                    {
                        return result;
                    }
                    let expr = bind()?;
                    self.execute_bound_query_expr_in_frame(query, expr)
                })
            })
        });
        self.finish_query_lifecycle(query, started, result, receipt.lsn())
    }
    fn take_short_way(
        &self,
        query: &str,
        values: &[Value],
    ) -> Option<RedDBResult<RuntimeQueryResult>> {
        if values.is_empty() {
            if self.inner.query_audit.has_rules() {
                return None;
            }
            if let Some(result) = self.try_fast_literal_indexed_lookup(query) {
                return Some(result);
            }
            if self
                .inner
                .transaction_state
                .in_transaction(current_connection_id())
            {
                return None;
            }
            return self
                .try_fast_literal_batch_insert(query)
                .or_else(|| self.try_fast_literal_point_update(query));
        }
        self.try_fast_param_indexed_lookup(query, values)
            .or_else(|| self.try_fast_param_range_limit_lookup(query, values))
            .or_else(|| self.try_fast_param_insert(query, values))
            .or_else(|| self.try_fast_param_update(query, values))
    }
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
        result = result.and_then(|mut value| {
            if value.statement_type == "select" {
                self.filter_integrity_tombstoned(&mut value.result)?;
            }
            super::query_budget::check_result(self.resource_limits(), &value)?;
            Ok(value)
        });
        #[cfg(feature = "ai")]
        self.finish_collection_description_transaction(&result);
        let kind = match result.as_ref().map(|r| r.statement_type) {
            Ok("select") => QueryKind::Select,
            Ok("insert") => QueryKind::Insert,
            Ok("update") => QueryKind::Update,
            Ok("delete") => QueryKind::Delete,
            _ => QueryKind::Internal,
        };
        self.finish_query_telemetry(query, started, kind, result.is_err());
        if let Ok(ref mut qr) = result {
            if matches!(qr.statement_type, "insert" | "update" | "delete" | "commit")
                || (qr.statement_type == "create" && commit_lsn.is_some())
            {
                let lsn = if self.primary_replication().is_some() {
                    commit_lsn
                } else {
                    self.current_xid().is_none().then(|| self.cdc_current_lsn())
                };
                qr.bookmark = lsn
                    .map(|lsn| CausalBookmark::new(self.current_replication_term(), lsn).encode());
            }
        }
        result
    }
    pub(super) fn finish_query_telemetry(
        &self,
        query: &str,
        started: std::time::Instant,
        kind: QueryKind,
        failed: bool,
    ) {
        let elapsed = started.elapsed();
        self.inner
            .slow_query_logger
            .record_lazy(kind, elapsed.as_millis() as u64, || {
                (redact_sql_for_slow_log(query), self.ai_scope())
            });
        self.inner
            .query_latency_telemetry
            .observe(kind, elapsed.as_secs_f64());
        if failed {
            self.inner.node_load_telemetry.record_query_failure();
        }
        self.inner.node_load_telemetry.query_finish();
    }
    fn bind_query_params(&self, query: &str, params: &[Value]) -> RedDBResult<QueryExpr> {
        let (parsed, vectors) = self.parameterized_query_ast(query)?;
        crate::storage::query::user_params::bind_with_vectors(&parsed, &vectors, params).map_err(
            |err| RedDBError::Validation {
                message: err.to_string(),
                validation: crate::json!({ "code": "INVALID_PARAMS", "surface": "query.params" }),
            },
        )
    }
    fn emit_control_events(
        &self,
        specs: &[QueryControlEventSpec],
        outcome: Outcome,
        reason: Option<String>,
    ) -> RedDBResult<()> {
        for s in specs {
            self.emit_control_event(
                s.kind,
                outcome,
                s.action,
                s.resource.clone(),
                reason.clone(),
                s.fields.clone(),
            )?;
        }
        Ok(())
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
        let bound = self.bind_query_params(query, params)?;
        self.execute_bound_query_expr_in_frame(query, bound)
    }
    fn parameterized_query_ast(&self, query: &str) -> RedDBResult<(QueryExpr, VectorBindings)> {
        use crate::storage::query::planner::{CachedPlan, QueryPlan};
        let word = reddb_rql::modes::detect::split_command_word(query).0;
        let is_keyed_dsl = word.eq_ignore_ascii_case("KV") || word.eq_ignore_ascii_case("VAULT");
        let is_large_mutation = query.len() > 2048
            && (word.eq_ignore_ascii_case("INSERT")
                || word.eq_ignore_ascii_case("UPDATE")
                || word.eq_ignore_ascii_case("PUT"));
        if is_keyed_dsl || is_large_mutation {
            return parse_for_binding(query);
        }
        let key = format!("\0parameters\0{query}");
        if let Some(parsed) = self
            .inner
            .query_cache
            .read()
            .peek(&key)
            .filter(|e| e.matches_exact_query(query))
            .map(|e| (e.plan.original.clone(), e.vector_bindings.clone()))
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
        use super::statement_frame as sf;
        let rewritten = super::red_schema::rewrite_virtual_names(query);
        let exec_sql = rewritten.as_deref().unwrap_or(query);
        let frame =
            sf::StatementExecutionFrame::build(self, sf::StatementIdentity::Text(exec_sql))?;
        let _frame_guards = frame.install(self);
        let _log_span = crate::telemetry::span::query_span().entered();
        let expr = self.rewrite_view_refs(expr)?;
        let mode = detect_mode(exec_sql);
        let control_specs = query_control_event_specs(&expr);
        let _lock_guard = match frame.prepare_dispatch(self, query, &expr) {
            Ok(sf::DispatchPreparation::Proceed(guard)) => guard,
            Ok(sf::DispatchPreparation::ShortCircuit(result)) => return Ok(result),
            Err(err) => {
                self.emit_control_events(
                    &control_specs,
                    control_event_outcome_for_error(&err),
                    Some(err.to_string()),
                )?;
                return Err(err);
            }
        };
        self.dispatch_expr(expr, query, mode)
    }
    pub fn causal_session(&self) -> CausalSession {
        CausalSession {
            runtime: self.clone(),
            bookmark: None,
            wait_timeout: Duration::from_secs(5),
        }
    }
    pub fn wait_for_bookmark(
        &self,
        bookmark: &CausalBookmark,
        timeout: Duration,
    ) -> RedDBResult<()> {
        self.wait_for_causal_replay(bookmark, timeout)?
            .map_err(RedDBError::invalid_op)
    }
    pub fn wait_for_lsn(
        &self,
        target_lsn: u64,
        timeout: Duration,
    ) -> RedDBResult<Result<(), crate::replication::logical::BookmarkWaitError>> {
        let bookmark = CausalBookmark::new(self.current_replication_term(), target_lsn);
        self.wait_for_causal_replay(&bookmark, timeout)
    }
    pub(crate) fn wait_for_causal_replay(
        &self,
        bookmark: &CausalBookmark,
        timeout: Duration,
    ) -> RedDBResult<Result<(), crate::replication::logical::BookmarkWaitError>> {
        use super::impl_replica_loop::ReplicaReplayWatermark;
        use crate::replication::logical::BookmarkWaitError as Bwe;
        use crate::replication::lsn_wait::{LsnWatermark, WaitParkOutcome};
        let check_rebootstrap = || -> RedDBResult<()> {
            crate::bail_if!(
                self.is_rebootstrapping(),
                RedDBError::InvalidOperation(RebootstrapInProgress.to_string())
            );
            Ok(())
        };
        check_rebootstrap()?;
        let from_wm = |wm: LsnWatermark| ReplicaReplayWatermark {
            term: wm.term,
            first_lsn: wm.first_lsn,
            last_lsn: wm.last_lsn,
        };
        let eval = |applied: Option<ReplicaReplayWatermark>, is_replica: bool| {
            let a = applied?;
            if a.term == bookmark.term() {
                if bookmark.commit_lsn() < a.first_lsn {
                    return Some(Err(Bwe::BeforeVerifiedReplay {
                        target_lsn: bookmark.commit_lsn(),
                        first_lsn: a.first_lsn,
                        term: a.term,
                    }));
                }
                if a.last_lsn >= bookmark.commit_lsn() {
                    return Some(Ok(()));
                }
            }
            if a.term > bookmark.term() || (!is_replica && a.term != bookmark.term()) {
                return Some(Err(Bwe::TermMismatch {
                    target_term: bookmark.term(),
                    applied_term: a.term,
                }));
            }
            None
        };
        let deadline = Instant::now() + timeout;
        let registry = &self.inner.replica_watermark_signal;
        loop {
            check_rebootstrap()?;
            let replica = self.is_replica();
            let applied = if !replica {
                Some(ReplicaReplayWatermark {
                    term: self.current_replication_term(),
                    first_lsn: 0,
                    last_lsn: self.replication_commit_lsn(),
                })
            } else if let Some(wm) = registry.current().map(from_wm) {
                Some(wm)
            } else {
                let db = self.db();
                let store = db.store();
                let wm = if let Some(_publication) = store.vault_publication_lock.try_lock() {
                    self.replica_replay_watermark()?
                } else {
                    None
                };
                wm
            };
            if let Some(outcome) = eval(applied, replica) {
                return Ok(outcome);
            }
            let now = Instant::now();
            if now >= deadline {
                return Ok(Err(Bwe::Timeout {
                    target_lsn: bookmark.commit_lsn(),
                    applied_lsn: applied.map_or(0, |a| a.last_lsn),
                }));
            }
            let remaining = deadline.saturating_duration_since(now);
            if !replica {
                std::thread::sleep(remaining.min(Duration::from_millis(5)));
                continue;
            }
            let registration = registry.register(bookmark.commit_lsn());
            check_rebootstrap()?;
            if !self.is_replica() {
                continue;
            }
            if let Some(outcome) = eval(registry.current().map(from_wm), true) {
                return Ok(outcome);
            }
            let slice = remaining.min(Duration::from_millis(50));
            #[cfg(test)]
            let parking = impl_replica_loop::REPLAY_PARKING.take();
            #[cfg(test)]
            let slice = if let Some(ready) = &parking {
                ready.send(()).unwrap();
                remaining
            } else {
                slice
            };
            let _wake = registration.wait_for(slice);
            #[cfg(test)]
            if parking.is_some() {
                assert_ne!(_wake, WaitParkOutcome::TimedOut);
            }
        }
    }
    fn execute_statement_by_text(&self, query: &str) -> RedDBResult<Option<RuntimeQueryResult>> {
        use super::{
            analytics_source_catalog as asc, metric_descriptor_catalog as mdc,
            ranking_descriptor_catalog as rdc,
        };
        if let Some((scope, inner)) = crate::runtime::within_clause::try_strip_within_prefix(query)
            .map_err(RedDBError::Query)?
        {
            self.check_scope_override_privilege(&scope)?;
            let _scope_guard = ScopeOverrideGuard::install(scope);
            return self.execute_query_inner(inner).map(Some);
        }
        if let Some(inner) = strip_explain_analyze_prefix(query) {
            return self.explain_analyze_as_rows(query, inner).map(Some);
        }
        if let Some(inner) = strip_explain_prefix(query) {
            return self.explain_as_rows(query, inner).map(Some);
        }
        if let Some(value) = parse_set_local_tenant(query)? {
            self.check_scope_tenant_privilege(value.as_deref())?;
            let conn_id = current_connection_id();
            crate::bail_if!(
                !self.inner.transaction_state.in_transaction(conn_id),
                RedDBError::query("SET LOCAL TENANT requires an active transaction")
            );
            self.inner
                .transaction_state
                .set_local_tenant(conn_id, value.clone());
            let msg = value.map_or_else(
                || "local tenant cleared".to_string(),
                |id| format!("local tenant set: {id}"),
            );
            return Ok(Some(RuntimeQueryResult::ok_message(
                query.to_string(),
                &msg,
                "set_local_tenant",
            )));
        }
        crate::bail_if!(
            super::red_schema::is_system_schema_write(query),
            RedDBError::Query(super::red_schema::READ_ONLY_ERROR.to_string())
        );
        if let Some(command) = parse_runtime_vcs_command(query) {
            let command = command?;
            self.check_transaction_write()?;
            self.check_vcs_command_privilege(&command)?;
            return self
                .execute_vcs_command(query, detect_mode(query), command)
                .map(Some);
        }
        if let Some(src) = asc::parse_create_statement(query)? {
            self.check_transaction_write()?;
            return self.execute_create_analytics_source(query, src).map(Some);
        }
        if let Some(path) = mdc::parse_read_metric_statement(query) {
            return Err(mdc::read_output_unsupported(&path));
        }
        if let Some(parsed) = rdc::parse_create_ranking(query) {
            self.check_transaction_write()?;
            return self.execute_create_ranking(query, parsed?).map(Some);
        }
        if rdc::parse_show_rankings(query) {
            return self.execute_show_rankings(query).map(Some);
        }
        Ok(None)
    }
    fn execute_table_expr(
        &self,
        table: TableQuery,
        query: &str,
        mode: QueryMode,
        statement: &'static str,
        frame_ctx: Option<(
            &super::statement_frame::StatementExecutionFrame,
            &HashSet<String>,
        )>,
    ) -> CommonDispatch {
        let scope = frame_ctx.is_none().then(|| self.ai_scope());
        let rf: &dyn super::statement_frame::ReadFrame = match frame_ctx {
            Some((f, _)) => f,
            None => scope.as_ref().unwrap(),
        };
        let select = |engine: &'static str, res| {
            RuntimeQueryResult::select(query.to_string(), mode, statement, engine, res)
        };
        let early = |engine, res| CommonDispatch::EarlyReturn(Ok(select(engine, res)));
        let table = try_early!(self.resolve_table_expr_subqueries(table, rf));
        if let Some(refusal) = super::text_comparison::refuse_read(&self.db(), &table) {
            return CommonDispatch::EarlyReturn(Err(refusal));
        }
        if let Some((engine, result)) = match table.source.clone() {
            Some(TableSource::Function {
                name,
                args,
                named_args,
            }) => Some((
                "runtime-graph-tvf",
                try_early!(self.execute_table_function(&table, &name, &args, &named_args)),
            )),
            Some(TableSource::InlineGraphFunction {
                name,
                nodes,
                edges,
                named_args,
            }) => Some((
                "runtime-graph-tvf-inline",
                try_early!(self.execute_inline_graph_function(&name, &nodes, &edges, &named_args)),
            )),
            _ => None,
        } {
            let res = select(engine, result);
            if let Some((frame, scopes)) = frame_ctx {
                frame.write_result_cache(self, &res, scopes.clone());
            }
            return CommonDispatch::EarlyReturn(Ok(res));
        }
        if super::red_schema::is_virtual_table(&table.table) {
            return early(
                "runtime-red-schema",
                try_early!(super::red_schema::red_query(self, &table.table, &table, rf)),
            );
        }
        if let Some(view_result) = try_early!(self.try_resolve_analytics_view(&table, rf)) {
            return early("runtime-graph-analytics-view", view_result);
        }
        if frame_ctx.is_some() {
            if let Some(result) = try_early!(self.execute_probabilistic_select(&table)) {
                return early("runtime-probabilistic", result);
            }
            if self.inner.foreign_tables.is_foreign_table(&table.table) {
                let records = try_early!(self
                    .inner
                    .foreign_tables
                    .scan(&table.table)
                    .map_err(RedDBError::internal));
                return early("runtime-fdw", apply_foreign_table_filters(records, &table));
            }
        }
        let Some(table_with_rls) = try_early!(self.authorize_relational_table_select(table, rf))
        else {
            return early("runtime-table-rls", UnifiedResult::empty());
        };
        CommonDispatch::Done(super::rest_read_cache::authorized(
            self,
            table_with_rls,
            query,
            |table_with_rls| {
                let _dedupe_scope = super::query_exec::dashboard_dedupe::enter_runtime_scope(
                    self,
                    &table_with_rls.table,
                    query,
                );
                Ok(select(
                    "runtime-table",
                    self.execute_table_with_exists(
                        table_with_rls,
                        rf,
                        frame_ctx.map(|(f, _)| f.row_arena()),
                    )?,
                ))
            },
        ))
    }
    fn dispatch_common_expr(
        &self,
        expr: QueryExpr,
        query: &str,
        mode: QueryMode,
        frame_ctx: Option<(
            &super::statement_frame::StatementExecutionFrame,
            &HashSet<String>,
        )>,
    ) -> CommonDispatch {
        use QueryExpr as Q;
        let statement = query_expr_name(&expr);
        let select = |engine: &'static str, res| {
            RuntimeQueryResult::select(query.to_string(), mode, statement, engine, res)
        };
        match expr {
            Q::Function(ref cmd) => CommonDispatch::Done(self.execute_function(query, cmd)),
            Q::Graph(_) | Q::Path(_) => {
                CommonDispatch::Done(self.execute_materialized_graph(query, mode, statement, &expr))
            }
            Q::Table(table) => self.execute_table_expr(table, query, mode, statement, frame_ctx),
            Q::Join(mut join) => {
                let scope = frame_ctx.is_none().then(|| self.ai_scope());
                let rf: &dyn super::statement_frame::ReadFrame = match frame_ctx {
                    Some((f, _)) => f,
                    None => scope.as_ref().unwrap(),
                };
                try_early!(self.resolve_join_subqueries(&mut join, rf));
                let Some(j) = try_early!(self.authorize_relational_join_select(join, rf)) else {
                    return CommonDispatch::EarlyReturn(Ok(select(
                        "runtime-join-rls",
                        UnifiedResult::empty(),
                    )));
                };
                CommonDispatch::Done(Ok(select(
                    "runtime-join",
                    try_early!(execute_runtime_join_query(self, &j)),
                )))
            }
            Q::Vector(v) => CommonDispatch::Done(Ok(select(
                "runtime-vector",
                try_early!(execute_runtime_vector_query(self, &v)),
            ))),
            Q::Hybrid(h) => CommonDispatch::Done(Ok(select(
                "runtime-hybrid",
                try_early!(execute_runtime_hybrid_query(self, &h)),
            ))),
            Q::Insert(_) | Q::Update(_) | Q::Delete(_) => {
                let ro_virtual = match &expr {
                    Q::Insert(i) => super::red_schema::is_virtual_table(&i.table),
                    Q::Update(u) => super::red_schema::is_virtual_table(&u.table),
                    Q::Delete(d) => {
                        super::red_schema::is_virtual_table(&d.table)
                            && !(frame_ctx.is_some()
                                && super::retention_sweeper::is_retention_delete(&d.table))
                    }
                    _ => false,
                };
                if ro_virtual {
                    return CommonDispatch::Done(Err(RedDBError::Query(
                        super::red_schema::READ_ONLY_ERROR.to_string(),
                    )));
                }
                if super::null_comparison::matches_through_null(&expr) {
                    return CommonDispatch::Done(Err(super::null_comparison::refusal()));
                }
                if let Some(refusal) = super::text_comparison::refuse_write(&self.db(), &expr) {
                    return CommonDispatch::Done(Err(refusal));
                }
                CommonDispatch::Done(match &expr {
                    Q::Insert(insert) => {
                        let _w = self.begin_active_write(&insert.table, rows_written_out(insert));
                        self.execute_insert(query, insert)
                    }
                    Q::Update(update) if update.source.is_some() => self
                        .with_active_write_collection(&update.table, || {
                            self.execute_update(query, update)
                        }),
                    Q::Update(update) => self.with_active_write_collection(&update.table, || {
                        self.with_deferred_store_wal_for_dml(
                            self.update_may_emit_events(update),
                            || self.execute_update(query, update),
                        )
                    }),
                    Q::Delete(delete) => self.with_active_write_collection(&delete.table, || {
                        self.execute_delete_statement(query, delete)
                    }),
                    _ => unreachable!(),
                })
            }
            Q::QueueSelect(ref q) => CommonDispatch::Done(self.execute_queue_select(query, q)),
            Q::QueueCommand(ref cmd) => {
                CommonDispatch::Done(self.with_deferred_store_wal_if_transaction(|| {
                    self.execute_queue_command(query, cmd)
                }))
            }
            Q::StreamCommand(ref cmd) => {
                CommonDispatch::Done(self.with_deferred_store_wal_if_transaction(|| {
                    self.execute_stream_command(query, cmd)
                }))
            }
            Q::KvCommand(ref cmd) => CommonDispatch::Done(self.execute_kv_command(query, cmd)),
            Q::ConfigCommand(ref cmd) => {
                CommonDispatch::Done(self.execute_config_command(query, cmd))
            }
            Q::ProbabilisticCommand(ref cmd) => {
                CommonDispatch::Done(self.execute_probabilistic_command(query, cmd))
            }
            Q::SearchCommand(ref cmd) => {
                CommonDispatch::Done(self.execute_search_command(query, cmd))
            }
            Q::Ask(ref ask) => {
                #[cfg(feature = "ai")]
                {
                    CommonDispatch::Done(self.execute_ask(query, ask))
                }
                #[cfg(not(feature = "ai"))]
                {
                    let _ = ask;
                    CommonDispatch::Done(Err(RedDBError::query(
                        "ASK queries require RedDB built with the `ai` feature",
                    )))
                }
            }
            Q::Explain(ref explain) => {
                let inner = strip_explain_prefix(query).unwrap_or(query);
                CommonDispatch::Done(
                    self.explain_query_expr(
                        inner,
                        detect_mode(inner),
                        explain.inner.as_ref().clone(),
                        Vec::new(),
                    )
                    .and_then(|e| self.explain_as_rows_from_explain(query, e)),
                )
            }
            other => CommonDispatch::Unhandled(Box::new(other)),
        }
    }
    fn execute_set_config(&self, query: &str, key: &str, value: &Value) -> CommonDispatch {
        use super::{
            control_events_retention as cer, durability_setting as ds,
            query_exec::dashboard_dedupe as dd,
        };
        use crate::transport::execution_admission::{
            AnalyticsReservePolicy, ANALYTICS_MAX_CONCURRENCY_CONFIG_KEY as ANALYTICS_KEY,
            OLTP_RESERVED_SLOTS_CONFIG_KEY as OLTP_KEY,
        };
        for p in ["red.secret.", "red.secrets."] {
            bail_early!(
                key.starts_with(p),
                RedDBError::query(format!(
                    "{p}* is reserved for vault secrets; use SET SECRET"
                ))
            );
        }
        bail_early!(
            key.starts_with("red."),
            crate::err!(
                Query,
                "config key `{key}` is invalid inside red.config: omit the redundant `red.` prefix"
            )
        );
        try_early!(super::impl_login_protection::validate_config_key_shape(key));
        let json_val = try_early!(config_sql_value_to_json(value));
        #[cfg(feature = "ai")]
        try_early!(crate::ai::validate_ai_config_key_on_write(key));
        let login_settings = crate::auth::login_config::setting(key).is_some();
        try_early!(crate::auth::login_config::validate(key, value).map_err(RedDBError::Query));
        let control_events_retention = key == cer::CONFIG_KEY;
        if control_events_retention {
            let raw = match value {
                Value::Text(t) => t.to_string(),
                other => other.to_string(),
            };
            try_early!(cer::parse_retention(&raw).map_err(RedDBError::Query));
        }
        let durability = try_early!((key == ds::SETTING).then(|| ds::parse(value)).transpose());
        let admission_reserve = if matches!(key, ANALYTICS_KEY | OLTP_KEY) {
            let is_analytics = key == ANALYTICS_KEY;
            let val =
                try_early!(AnalyticsReservePolicy::parse_config_value(key, value)
                    .map_err(RedDBError::Query));
            let admission = self.execution_admission();
            let mut next = admission.analytics_reserve_policy();
            if is_analytics {
                next.analytics_max_concurrency = val;
            } else {
                next.oltp_reserved_slots = val;
            }
            try_early!(next
                .validate_for_active_max(admission.active_max())
                .map_err(RedDBError::Query));
            Some((is_analytics, val))
        } else {
            None
        };
        let dedupe_mode = try_early!((key == dd::DASHBOARD_DEDUPE_MODE_CONFIG_KEY)
            .then(|| dd::DashboardDedupeMode::parse_config_value(key, value)
                .map_err(RedDBError::Query))
            .transpose());
        #[cfg(all(feature = "server", not(target_family = "wasm")))]
        let bloom_mode = try_early!((key
            == crate::cluster::live_coordinator::CLUSTER_BLOOM_SHADOW_CONFIG_KEY)
            .then(|| ClusterBloomShadowMode::parse_config_value(key, value)
                .map_err(RedDBError::Query))
            .transpose());
        if let Err(err) = self.check_managed_config_write_for_set_config(key) {
            return CommonDispatch::Done(Err(err));
        }
        try_early!(self.check_config_write_privilege(key));
        try_early!(crate::auth::enforcement_mode::check_setting(key).map_err(RedDBError::Query));
        try_early!(self.check_backup_setting(key, value));
        let store = self.inner.db.snapshot().store();
        try_early!(self.change_setting(key, &json_val));
        update_current_config_value(key, value.clone());
        if key == "runtime.mvcc.follower_read_retention_ms" {
            store.set_hlc_stamping_enabled(self.mvcc_follower_read_retention_ms() > 0);
        }
        if login_settings {
            self.reload_login_settings();
        }
        let note = self.backup_settings_written(std::iter::once(key));
        if control_events_retention {
            try_early!(self.apply_control_events_retention());
        }
        if let Some(mode) = durability {
            try_early!(self.use_durability(mode));
        }
        if let Some((is_analytics, val)) = admission_reserve {
            let adm = self.execution_admission();
            try_early!(if is_analytics {
                adm.set_analytics_max_concurrency(val)
            } else {
                adm.set_oltp_reserved_slots(val)
            }
            .map_err(RedDBError::Query));
        }
        if let Some(mode) = dedupe_mode {
            let coord = dd::coordinator_for_store(&store);
            coord.set_mode(mode);
            self.execution_admission().attach_dashboard_dedupe(coord);
        }
        #[cfg(all(feature = "server", not(target_family = "wasm")))]
        if let Some(mode) = bloom_mode {
            if let Some(coord) = self.cluster_coordinator() {
                coord.set_cluster_bloom_shadow_mode(mode);
            }
        }
        self.invalidate_result_cache();
        let msg = match note {
            Some(note) => format!("config set: {key}; {note}"),
            None => format!("config set: {key}"),
        };
        CommonDispatch::Done(Ok(RuntimeQueryResult::ok_message(
            query.to_string(),
            &msg,
            "set",
        )))
    }
    fn execute_show_config(
        &self,
        query: &str,
        mode: QueryMode,
        prefix: &Option<String>,
        as_json: bool,
    ) -> RedDBResult<RuntimeQueryResult> {
        if let Some(prefix) = prefix {
            super::impl_config::validate_red_config_content_key("red.config", prefix)?;
        }
        self.check_config_read_privilege()?;
        if let Some(p) = prefix
            .as_deref()
            .filter(|p| *p == "auth.login" || p.starts_with("auth.login."))
        {
            return Ok(self.show_login_settings(query, mode, p, as_json));
        }
        let select = |res| {
            RuntimeQueryResult::select(
                query.to_string(),
                mode,
                "show_config",
                "runtime-config",
                res,
            )
        };
        let store = self.inner.db.snapshot().store();
        if !store.list_collections().iter().any(|c| c == "red.config") {
            return Ok(if as_json {
                show_config_json_result(query, mode, prefix, crate::json!({}))
            } else {
                select(UnifiedResult::with_columns(vec![
                    "key".into(),
                    "value".into(),
                ]))
            });
        }
        let manager = store
            .get_collection("red.config")
            .ok_or_else(|| RedDBError::not_found("red.config"))?;
        let mut latest = BTreeMap::<String, (u64, Value, Value)>::new();
        let (reveal, engine_keys) = (
            self.may_read_sensitive_config(),
            self.may_read_engine_config(),
        );
        manager
            .try_scan_for_each(None, usize::MAX, |entity| {
                let EntityData::Row(row) = &entity.data else {
                    return true;
                };
                let Some(named) = &row.named else { return true };
                let key_val = named.get("key").cloned().unwrap_or(Value::Null);
                let Value::Text(key_str) = &key_val else {
                    return true;
                };
                let k = key_str.as_ref();
                if k == super::function_catalog::REGISTRY_KEY
                    || (!engine_keys
                        && super::engine_config_keys::names_engine_objects(k, named.get("value")))
                    || prefix.as_deref().is_some_and(|p| !k.starts_with(p))
                {
                    return true;
                }
                let val = if !reveal && super::impl_login_protection::is_sensitive_config_key(k) {
                    Value::text(super::impl_login_protection::REDACTED_CONFIG_VALUE)
                } else {
                    named.get("value").cloned().unwrap_or(Value::Null)
                };
                let id = entity.id.raw();
                if !latest.get(k).is_some_and(|(prev, _, _)| *prev > id) {
                    latest.insert(k.to_string(), (id, key_val, val));
                }
                true
            })
            .map_err(RedDBError::from)?;
        if as_json {
            let mut tree = crate::json!({});
            for (key, (_, _, val)) in latest {
                let rel = prefix.as_deref().map_or(key.as_str(), |p| {
                    if key == p {
                        ""
                    } else {
                        key.strip_prefix(p)
                            .and_then(|t| t.strip_prefix('.'))
                            .unwrap_or(&key)
                    }
                });
                insert_config_json_path(&mut tree, rel, val.to_json());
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
        Ok(select(result))
    }
    fn abort_commit_tx<G>(
        &self,
        conn_id: u64,
        publication: G,
        discard_dedup: bool,
        discard_wal: bool,
        err: RedDBError,
    ) -> RedDBResult<G> {
        drop(publication);
        let undo = self.revive_pending_versioned_updates(conn_id);
        self.revive_pending_tombstones(conn_id);
        if discard_dedup {
            self.discard_pending_queue_dedup(conn_id);
        }
        self.discard_pending_kv_watch_events(conn_id);
        self.discard_pending_queue_wakes(conn_id);
        if discard_wal {
            self.discard_pending_store_wal_actions(conn_id);
        }
        self.release_pending_claim_locks(conn_id);
        undo?;
        Err(err)
    }
    fn commit_transaction(&self, conn_id: u64) -> RedDBResult<Option<u64>> {
        let has_vault_writes = self
            .inner
            .pending_vault_writes
            .read()
            .get(&conn_id)
            .is_some_and(|w| !w.is_empty());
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
        let (has_graph, has_fk) = (
            self.db().has_graph_rules(),
            self.db().has_foreign_keys(None),
        );
        let updated = self.topologies_of_updates(conn_id);
        let updated: Vec<_> = updated.iter().map(|lock| lock.read()).collect();
        let written_keys = self.lock_written_keys(conn_id);
        let _vault_guard =
            (has_vault_writes || has_graph || has_fk).then(|| store.vault_publication_lock.lock());
        if self.current_xid().is_some() {
            let check = if has_fk {
                self.validate_foreign_key_changes(None, &[], &[])
            } else {
                Ok(())
            }
            .and_then(|()| {
                if has_graph {
                    self.validate_graph_contracts_at_commit()
                } else {
                    Ok(())
                }
            });
            if let Err(error) = check {
                self.rollback_connection(conn_id)?;
                return Err(error);
            }
        }
        let context = self.inner.transaction_state.commit(conn_id, |ctx| {
            let mut own_xids = HashSet::from([ctx.xid]);
            own_xids.extend(ctx.savepoints.iter().map(|(_, sub)| *sub));
            own_xids.extend(ctx.released_sub_xids.iter().copied());
            let pub_lock = store.vault_publication_lock.lock();
            if let Err(err) = self
                .check_table_row_write_conflicts(conn_id, &ctx.snapshot, &own_xids, ctx.isolation)
                .and_then(|()| {
                    self.check_key_write_conflicts(&written_keys, &ctx.snapshot, &own_xids)
                })
            {
                return self.abort_commit_tx(conn_id, pub_lock, false, true, err);
            }
            if let Err(err) = self
                .check_queue_dedup_write_conflicts(conn_id, &ctx.snapshot, &own_xids)
                .and_then(|()| self.prepare_pending_vault_writes(conn_id, ctx))
                .and_then(|()| self.restore_pending_write_stamps(conn_id))
            {
                return self.abort_commit_tx(conn_id, pub_lock, true, true, err);
            }
            if let Err(err) = self.flush_pending_store_wal_actions(conn_id) {
                return self.abort_commit_tx(conn_id, pub_lock, true, false, err);
            }
            self.note_pushed_keys(conn_id, ctx.xid);
            #[cfg(test)]
            self.index_store_ref().mutation_test_hook(
                "",
                super::index_store::MutationTestPhase::TransactionWalCommitted,
            );
            Ok(pub_lock)
        });
        if context.is_err() {
            self.discard_pending_vault_writes(conn_id)?;
        }
        let Some(ctx) = context? else {
            return Ok(None);
        };
        self.finalize_pending_vault_writes(conn_id);
        self.finalize_pending_versioned_updates(conn_id);
        self.finalize_pending_tombstones(conn_id);
        self.finalize_pending_queue_dedup(conn_id);
        self.finalize_pending_kv_watch_events(conn_id);
        self.finalize_pending_queue_wakes(conn_id);
        self.release_pending_claim_locks(conn_id);
        self.publish_ready_outboxes_fast()
            .map_err(|error| self.stored_but_not_replicated(error))?;
        drop((_vault_guard, written_keys, updated));
        if had_writes {
            let scope = if !has_vault_writes && !committed_collections.is_empty() {
                super::memory_admission::WritePaceScope::Collections(&committed_collections)
            } else {
                super::memory_admission::WritePaceScope::Any
            };
            if let Err(err) = self.checkpoint_after_commit_for(scope) {
                tracing::warn!(target: "reddb::checkpoint", %err, "post-commit pressure checkpoint failed");
            }
        }
        Ok(Some(ctx.xid))
    }
    fn execute_transaction_control(
        &self,
        query: &str,
        ctl: &reddb_rql::ast::TxnControl,
    ) -> RedDBResult<RuntimeQueryResult> {
        use crate::storage::transaction::IsolationLevel;
        use reddb_rql::ast::TxnControl;
        let conn_id = current_connection_id();
        let tx = &self.inner.transaction_state;
        let (kind, msg) = match ctl {
            TxnControl::Begin(iso) | TxnControl::BeginReadOnly(iso) => {
                let read_only = matches!(ctl, TxnControl::BeginReadOnly(_));
                if !tx.in_transaction(conn_id) {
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
                crate::bail_if!(
                    tx.in_transaction(conn_id),
                    RedDBError::query("transaction already active")
                );
                let isolation = iso
                    .map(IsolationLevel::from)
                    .unwrap_or(IsolationLevel::SnapshotIsolation);
                let xid = tx.begin_with_access_mode(conn_id, isolation, read_only);
                ("begin", format!("BEGIN — xid={xid} (snapshot isolation)"))
            }
            TxnControl::Commit => (
                "commit",
                self.commit_transaction(conn_id)?.map_or_else(
                    || "COMMIT outside transaction — no-op (autocommit)".into(),
                    |xid| format!("COMMIT — xid={xid} committed"),
                ),
            ),
            TxnControl::Rollback => (
                "rollback",
                self.rollback_connection(conn_id)?.map_or_else(
                    || "ROLLBACK outside transaction — no-op (autocommit)".into(),
                    |ctx| format!("ROLLBACK — xid={} aborted", ctx.xid),
                ),
            ),
            TxnControl::Savepoint(name) => (
                "savepoint",
                tx.savepoint(conn_id, name).map_or_else(
                    || "SAVEPOINT outside transaction — no-op".into(),
                    |sub| format!("SAVEPOINT {name} — sub_xid={sub}"),
                ),
            ),
            TxnControl::ReleaseSavepoint(name) => (
                "release_savepoint",
                tx.release_savepoint(conn_id, name)?.map_or_else(
                    || "RELEASE outside transaction — no-op".into(),
                    |n| format!("RELEASE SAVEPOINT {name} — {n} level(s)"),
                ),
            ),
            TxnControl::RollbackToSavepoint(name) => (
                "rollback_to_savepoint",
                tx.restart_savepoint_with(conn_id, name, |rb| {
                    self.rollback_vault_savepoint(conn_id, rb.savepoint_xid);
                    let reverted = self.revive_versioned_updates_since(conn_id, rb.savepoint_xid);
                    let revived = self.revive_tombstones_since(conn_id, rb.savepoint_xid);
                    self.inner.row_reservations.release(conn_id, rb.savepoint_xid);
                    reverted.map(|u| (u, revived))
                })?
                .map_or_else(
                    || "ROLLBACK TO outside transaction — no-op".into(),
                    |(rb, (reverted, revived))| {
                        format!(
                            "ROLLBACK TO SAVEPOINT {name} — aborted {} sub_xid(s), reverted {reverted} update(s), revived {revived} tombstone(s)",
                            rb.aborted_xids.len(),
                        )
                    },
                ),
            ),
        };
        Ok(RuntimeQueryResult::ok_message(
            query.to_string(),
            &msg,
            kind,
        ))
    }
    fn execute_create_view(
        &self,
        query: &str,
        q: &reddb_rql::ast::CreateViewQuery,
    ) -> CommonDispatch {
        try_early!(self.check_write(WriteKind::Ddl));
        let owner = try_early!(q
            .materialized
            .then(|| self.materialized_view_owner())
            .transpose())
        .flatten();
        let redefines =
            self.inner.views.read().get(&q.name).is_none_or(|v| {
                q.or_replace && !super::masking_writes::same_body(&v.query, &q.query)
            });
        if redefines {
            try_early!(self.check_masked_source_stays(&q.name));
        }
        let store = self.inner.db.snapshot().store();
        let define = || -> RedDBResult<Option<Vec<String>>> {
            let mut views = self.inner.views.write();
            if views.contains_key(&q.name) && !q.or_replace {
                if q.if_not_exists {
                    return Ok(None);
                }
                crate::bail!(Query, "view {} already exists", q.name);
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
                crate::runtime::continuous_materialized_view::persist_descriptor(
                    store.as_ref(),
                    &MaterializedViewDescriptor {
                        name: q.name.clone(),
                        source_sql: query.to_string(),
                        source_collections: dependencies.clone(),
                        refresh_every_ms: q.refresh_every_ms,
                        retention_duration_ms: q.retention_duration_ms,
                        owner,
                    },
                )?;
                views.insert(q.name.clone(), Arc::new(q.clone()));
                drop(views);
                self.forget_saved_view(&q.name)?;
            } else {
                drop(views);
                self.define_view(q, query)?;
            }
            Ok(Some(dependencies))
        };
        let Some(dependencies) = try_early!(self.with_locks_of(&q.name, define)) else {
            return CommonDispatch::EarlyReturn(Ok(RuntimeQueryResult::ok_message(
                query.to_string(),
                &format!("view {} already exists — skipped", q.name),
                "create_view",
            )));
        };
        if q.materialized {
            use crate::storage::cache::result::{MaterializedViewDef, RefreshPolicy};
            self.register_materialized_view(MaterializedViewDef {
                name: q.name.clone(),
                query: format!("<parsed view {}>", q.name),
                dependencies,
                refresh: q.refresh_every_ms.map_or(RefreshPolicy::Manual, |ms| {
                    RefreshPolicy::Periodic(Duration::from_millis(ms))
                }),
                retention_duration_ms: q.retention_duration_ms,
            });
            try_early!(self.ensure_materialized_view_backing(&q.name));
            self.definition_changed(&q.name);
        }
        self.invalidate_plan_cache();
        self.invalidate_result_cache();
        CommonDispatch::Done(Ok(RuntimeQueryResult::ok_message(
            query.to_string(),
            &format!(
                "{}view {} created",
                if q.materialized { "materialized " } else { "" },
                q.name
            ),
            "create_view",
        )))
    }
    fn execute_refresh_materialized_view(&self, query: &str, name: &str) -> CommonDispatch {
        try_early!(self.check_write(WriteKind::Maintenance));
        let (view, owner) = try_early!(self.materialized_view_to_refresh(name));
        let view =
            try_early!(view.ok_or_else(|| crate::err!(NotFound, "view {name} does not exist")));
        bail_early!(
            !view.materialized,
            crate::err!(
                Query,
                "view {name} is not materialized — REFRESH requires CREATE MATERIALIZED VIEW"
            )
        );
        let started = Instant::now();
        let unix_ms = || {
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis() as u64
        };
        let now_ms = unix_ms();
        let record_fail = |msg: String, dur| {
            self.inner
                .materialized_views
                .write()
                .record_refresh_failure(name, msg, dur, now_ms);
        };
        if !try_early!(self.holds_rows_of_a_view(name)) {
            let msg = super::impl_materialized_view::rows_of_a_table(name);
            record_fail(msg.clone(), 0);
            return CommonDispatch::EarlyReturn(Err(RedDBError::Query(msg)));
        }
        try_early!(self.restore_backing_of_a_view(name, &view));
        let inner_result = match self.run_materialized_view_body(name, &view.query, owner) {
            Ok(r) => r,
            Err(err) => {
                record_fail(err.to_string(), started.elapsed().as_millis() as u64);
                return CommonDispatch::Done(Err(err));
            }
        };
        let entities = view_records_to_entities(name, &inner_result.result.records);
        let row_count = entities.len() as u64;
        let store = self.inner.db.snapshot().store();
        let publication = store.vault_publication_lock.lock();
        let views = self.inner.views.read();
        let definition = if self.primary_replication().is_some() {
            try_early!(super::continuous_materialized_view::load(&store, name))
        } else {
            None
        };
        let refreshed = if views.get(name).is_some_and(|cur| Arc::ptr_eq(cur, &view)) {
            store
                .refresh_collection(name, entities)
                .map_err(|e| e.to_string())
        } else {
            Err("the view was replaced or dropped during the refresh".to_string())
        };
        drop((views, publication));
        let serialized_records = match refreshed {
            Ok(records) => records,
            Err(msg) => {
                record_fail(msg.clone(), started.elapsed().as_millis() as u64);
                return CommonDispatch::EarlyReturn(Err(crate::err!(
                    Internal,
                    "REFRESH MATERIALIZED VIEW {name}: {msg}"
                )));
            }
        };
        if self.primary_replication().is_some() {
            let lsn = self
                .inner
                .cdc
                .emit(ChangeOperation::Refresh, name, 0, "refresh");
            self.invalidate_result_cache_for_table(name);
            let mut record =
                ChangeRecord::for_refresh(lsn, unix_ms(), name.to_string(), serialized_records)
                    .with_term(self.current_replication_term());
            record.metadata = definition.map(|v| ::serde_json::json!({ "view": v }));
            try_early!(self.stage_or_publish_logical_record(record));
        }
        self.inner
            .materialized_views
            .write()
            .record_refresh_success(
                name,
                format!("{:?}", inner_result.result).into_bytes(),
                row_count,
                started.elapsed().as_millis() as u64,
                now_ms,
            );
        self.invalidate_result_cache();
        CommonDispatch::Done(Ok(RuntimeQueryResult::ok_message(
            query.to_string(),
            &format!("materialized view {name} refreshed"),
            "refresh_materialized_view",
        )))
    }
    fn execute_maintenance_command(
        &self,
        query: &str,
        cmd: &reddb_rql::ast::MaintenanceCommand,
    ) -> RedDBResult<RuntimeQueryResult> {
        use reddb_rql::ast::MaintenanceCommand as Mc;
        let store = self.inner.db.snapshot().store();
        let (Mc::Analyze { target } | Mc::Vacuum { target, .. }) = cmd;
        let targets = target
            .as_ref()
            .map_or_else(|| store.list_collections(), |t| vec![t.clone()]);
        let (kind, msg) = match cmd {
            Mc::Analyze { .. } => {
                for t in &targets {
                    self.refresh_table_planner_stats(t);
                }
                (
                    "analyze",
                    format!("ANALYZE refreshed stats for {} table(s)", targets.len()),
                )
            }
            Mc::Vacuum { target, full } => {
                let compact_all = |force: bool| -> usize {
                    targets
                        .iter()
                        .filter_map(|t| store.get_collection(t))
                        .map(|mgr| mgr.compact_resident_tombstones(force))
                        .sum()
                };
                let mut vs = MvccVacuumStats::default();
                let mut segments_left = 0;
                for t in &targets {
                    let cutoff = self.mvcc_vacuum_cutoff_xid_for(t)?;
                    let stats = if *full && store.pager().is_some() {
                        store.vacuum_mvcc_history_for_full_compaction(t, cutoff)
                    } else {
                        store.vacuum_mvcc_history(t, cutoff)
                    }
                    .map_err(|e| {
                        crate::err!(Internal, "VACUUM MVCC history failed for {t}: {e}")
                    })?;
                    if let Some(mgr) = store.get_collection(t) {
                        if stats.reclaimed_versions > 0 || mgr.has_deleted_rows() {
                            segments_left += mgr.compact_resident_tombstones(false);
                        }
                    }
                    if stats.reclaimed_versions > 0 {
                        self.rebuild_runtime_indexes_for_table(t)?;
                    }
                    vs.add(&stats);
                }
                let _ = store.with_batched_config_seed(|| {
                    for t in &targets {
                        self.refresh_table_planner_stats(t);
                    }
                });
                let (persisted, reclaimed_pages) = if !*full {
                    (false, 0)
                } else if store.pager().is_some() {
                    let pages = store
                        .vacuum_full_compact(target.as_deref())
                        .map_err(|e| crate::err!(Internal, "VACUUM FULL persist failed: {e:?}"))?;
                    segments_left = compact_all(true);
                    (true, pages)
                } else {
                    segments_left = compact_all(true);
                    if self.inner.db.snapshot().path().is_some() {
                        if !self.inner.db.snapshot().compact_embedded_snapshot()? {
                            self.checkpoint()?;
                        }
                        (true, 0)
                    } else {
                        (false, 0)
                    }
                };
                self.invalidate_result_cache();
                let disk_suffix = match (persisted, reclaimed_pages) {
                    (true, n) if n > 0 => format!(" (pages flushed to disk, reclaimed_pages={n})"),
                    (true, _) => " (pages flushed to disk)".to_string(),
                    _ => String::new(),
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
                        vs.scanned_versions,
                        vs.retained_versions,
                        vs.reclaimed_versions,
                        vs.retained_history_versions,
                        vs.reclaimed_history_versions,
                        vs.retained_tombstones,
                        vs.reclaimed_tombstones,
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
    fn dispatch_runtime_only_expr(
        &self,
        expr: QueryExpr,
        query: &str,
        mode: QueryMode,
    ) -> CommonDispatch {
        use QueryExpr as Q;
        if let Some(err) = self.removal_in_transaction(&expr) {
            return CommonDispatch::Done(Err(err));
        }
        let ok_msg = |msg: &str, kind: &'static str| {
            Ok(RuntimeQueryResult::ok_message(query.to_string(), msg, kind))
        };
        macro_rules! skip_if_exists {
            ($exists:expr, $ine:expr, $noun:literal, $name:expr, $kind:literal) => {
                if $exists {
                    let msg = if $ine {
                        return CommonDispatch::EarlyReturn(ok_msg(
                            &format!("{} {} already exists — skipped", $noun, $name),
                            $kind,
                        ));
                    } else {
                        format!("{} {} already exists", $noun, $name)
                    };
                    return CommonDispatch::EarlyReturn(Err(RedDBError::Query(msg)));
                }
            };
        }
        macro_rules! need_exists {
            ($existed:expr, $ie:expr, $noun:literal, $name:expr) => {
                bail_early!(
                    !$existed && !$ie,
                    crate::err!(NotFound, "{} {} does not exist", $noun, $name)
                );
            };
        }
        let write_secret = |key: &str, value: Option<&Value>| -> RedDBResult<()> {
            reject_engine_internal_vault_key(key)?;
            let val = value
                .filter(|v| !v.is_null())
                .map(secret_sql_value_to_string)
                .transpose()?;
            if key.starts_with("red.secret.") {
                self.set_internal_provider_secret(key, val)
            } else {
                self.set_user_secret(key, val)
            }
        };
        let kv_store =
            |op: &str, key: &str| -> RedDBResult<_> {
                let store =
                    self.inner.auth_store.read().clone().ok_or_else(|| {
                        RedDBError::query(format!("{op} KV requires an auth store"))
                    })?;
                self.check_kv_write_privilege(&store, key)?;
                Ok(store)
            };
        let res = match expr {
            Q::SetConfig { key, value } => return self.execute_set_config(query, &key, &value),
            Q::CreateView(q) => return self.execute_create_view(query, &q),
            Q::RefreshMaterializedView(q) => {
                return self.execute_refresh_materialized_view(query, &q.name)
            }
            Q::ShowConfig { prefix, as_json } => {
                return CommonDispatch::EarlyReturn(
                    self.execute_show_config(query, mode, &prefix, as_json),
                )
            }
            Q::RankOf(r) => self.execute_rank_of(query, &r),
            Q::ApproxRankOf(r) => self.execute_approx_rank_of(query, &r),
            Q::RankRange(r) => self.execute_rank_range(query, &r),
            Q::CreateTable(c) => self.execute_create_table(query, &c),
            Q::CreateCollection(c) => self.execute_create_collection(query, &c),
            Q::CreateVector(c) => self.execute_create_vector(query, &c),
            Q::DropTable(d) => self.execute_drop_table(query, &d),
            Q::DropGraph(d) => self.execute_drop_graph(query, &d),
            Q::DropVector(d) => self.execute_drop_vector(query, &d),
            Q::DropDocument(d) => self.execute_drop_document(query, &d),
            Q::DropKv(d) => self.execute_drop_kv(query, &d),
            Q::DropCollection(d) => self.execute_drop_collection(query, &d),
            Q::Truncate(t) => self.execute_truncate(query, &t),
            Q::AlterTable(a) => self.execute_alter_table(query, &a),
            Q::CreateVcsRef(c) => self.execute_create_vcs_ref(query, &c),
            Q::DropVcsRef(d) => self.execute_drop_vcs_ref(query, &d),
            Q::ForkStore(f) => self.execute_fork_store(query, &f),
            Q::PromoteFork(p) => self.execute_promote_fork(query, &p),
            Q::DropFork(d) => self.execute_drop_fork(query, &d),
            Q::ExplainAlter(e) => self.execute_explain_alter(query, &e),
            Q::GraphCommand(cmd) => self.execute_graph_command(query, &cmd),
            Q::CreateIndex(c) => self.execute_create_index(query, &c),
            Q::DropIndex(d) => self.execute_drop_index(query, &d),
            Q::CreateTimeSeries(ts) => self.execute_create_timeseries(query, &ts),
            Q::CreateMetric(m) => self.execute_create_metric(query, &m),
            Q::AlterMetric(a) => self.execute_alter_metric(query, &a),
            Q::CreateSlo(s) => self.execute_create_slo(query, &s),
            Q::DropTimeSeries(ts) => self.execute_drop_timeseries(query, &ts),
            Q::CreateQueue(q) => self.execute_create_queue(query, &q),
            Q::AlterQueue(q) => self.execute_alter_queue(query, &q),
            Q::DropQueue(q) => self.execute_drop_queue(query, &q),
            Q::CreateStream(s) => self.execute_create_stream(query, &s),
            Q::AlterStream(s) => self.execute_alter_stream(query, &s),
            Q::DropStream(s) => self.execute_drop_stream(query, &s),
            Q::EventsBackfill(b) => self.execute_events_backfill(query, &b),
            Q::EventsBackfillStatus { collection } => Err(crate::err!(
                Query,
                "EVENTS BACKFILL STATUS for '{collection}' is not implemented in this slice"
            )),
            Q::CreateTree(t) => {
                self.with_deferred_store_wal_if_transaction(|| self.execute_create_tree(query, &t))
            }
            Q::DropTree(t) => {
                self.with_deferred_store_wal_if_transaction(|| self.execute_drop_tree(query, &t))
            }
            Q::TreeCommand(c) => {
                self.with_deferred_store_wal_if_transaction(|| self.execute_tree_command(query, &c))
            }
            Q::SetSecret { key, value } => {
                bail_early!(
                    key.starts_with("red.config."),
                    RedDBError::query("red.config.* is reserved for config; use SET CONFIG")
                );
                try_early!(write_secret(&key, Some(&value)));
                ok_msg(&format!("secret set: {key}"), "set_secret")
            }
            Q::DeleteSecret { key } => {
                try_early!(write_secret(&key, None));
                ok_msg(&format!("secret deleted: {key}"), "delete_secret")
            }
            Q::SetKv { key, value } => {
                let store = try_early!(kv_store("SET", &key));
                let (msg, kind) = if matches!(value, Value::Null) {
                    store.plain_kv_delete(&key);
                    update_current_kv_value(&key, None);
                    (format!("kv deleted: {key}"), "delete_kv")
                } else {
                    let v = try_early!(secret_sql_value_to_string(&value));
                    store.plain_kv_set(key.clone(), v.clone());
                    update_current_kv_value(&key, Some(v));
                    (format!("kv set: {key}"), "set_kv")
                };
                self.invalidate_result_cache();
                ok_msg(&msg, kind)
            }
            Q::DeleteKv { key } => {
                let store = try_early!(kv_store("DELETE", &key));
                let deleted = store.plain_kv_delete(&key);
                if deleted {
                    update_current_kv_value(&key, None);
                }
                self.invalidate_result_cache();
                ok_msg(
                    &format!("kv deleted: {key}"),
                    if deleted {
                        "delete_kv"
                    } else {
                        "delete_kv_not_found"
                    },
                )
            }
            Q::Scrub { background, budget } => {
                self.execute_scrub_query(query, mode, background, budget)
            }
            Q::ShowSecrets { prefix } => Ok(RuntimeQueryResult::select(
                query.to_string(),
                mode,
                "show_secrets",
                "runtime-secret",
                try_early!(self.show_user_secrets(prefix.as_deref())),
            )),
            Q::SetTenant(value) => {
                try_early!(self.check_set_tenant_privilege(value.as_deref()));
                let msg = match value {
                    Some(id) => {
                        set_current_tenant(id.clone());
                        format!("tenant set: {id}")
                    }
                    None => {
                        clear_current_tenant();
                        "tenant cleared".to_string()
                    }
                };
                ok_msg(&msg, "set_tenant")
            }
            Q::ShowTenant => {
                let (columns, rec) = record_from_fields([(
                    "tenant",
                    current_tenant().map(Value::text).unwrap_or(Value::Null),
                )]);
                Ok(RuntimeQueryResult::select(
                    query.to_string(),
                    mode,
                    "show_tenant",
                    "runtime-tenant",
                    UnifiedResult {
                        columns,
                        records: vec![rec],
                        ..Default::default()
                    },
                ))
            }
            Q::TransactionControl(ctl) => self.execute_transaction_control(query, &ctl),
            Q::CreateSchema(q) => {
                try_early!(self.check_write(WriteKind::Ddl));
                let key = format!("schema.{}", q.name);
                let exists = try_early!(self.inner.db.snapshot().store().try_get_config(&key))
                    .is_some_and(|v| v != Value::Null);
                skip_if_exists!(exists, q.if_not_exists, "schema", q.name, "create_schema");
                try_early!(self.change_setting(&key, &JsonValue::Bool(true)));
                ok_msg(&format!("schema {} created", q.name), "create_schema")
            }
            Q::DropSchema(q) => {
                try_early!(self.check_write(WriteKind::Drop));
                let key = format!("schema.{}", q.name);
                let existed = try_early!(self.inner.db.snapshot().store().try_get_config(&key))
                    .is_some_and(|v| v != Value::Null);
                need_exists!(existed, q.if_exists, "schema", q.name);
                try_early!(self.change_setting(&key, &JsonValue::Null));
                let sfx = if q.cascade {
                    " (CASCADE accepted — tables untouched)"
                } else {
                    ""
                };
                ok_msg(&format!("schema {} dropped{sfx}", q.name), "drop_schema")
            }
            Q::CreateSequence(q) => {
                try_early!(self.check_write(WriteKind::Ddl));
                let base = format!("sequence.{}", q.name);
                let start_key = format!("{base}.start");
                let exists = self
                    .inner
                    .db
                    .snapshot()
                    .store()
                    .get_config(&start_key)
                    .is_some();
                skip_if_exists!(
                    exists,
                    q.if_not_exists,
                    "sequence",
                    q.name,
                    "create_sequence"
                );
                try_early!(self.change_setting(
                    &base,
                    &crate::json!({
                        "start": q.start as f64,
                        "increment": q.increment as f64,
                        "current": (q.start - q.increment) as f64,
                    }),
                ));
                ok_msg(
                    &format!(
                        "sequence {} created (start={}, increment={})",
                        q.name, q.start, q.increment
                    ),
                    "create_sequence",
                )
            }
            Q::DropSequence(q) => {
                try_early!(self.check_write(WriteKind::Drop));
                let base = format!("sequence.{}", q.name);
                let start_key = format!("{base}.start");
                let existed = self
                    .inner
                    .db
                    .snapshot()
                    .store()
                    .get_config(&start_key)
                    .is_some();
                need_exists!(existed, q.if_exists, "sequence", q.name);
                for k in ["start", "increment", "current"] {
                    try_early!(self.change_setting(&format!("{base}.{k}"), &JsonValue::Null));
                }
                ok_msg(&format!("sequence {} dropped", q.name), "drop_sequence")
            }
            Q::DropView(q) => {
                try_early!(self.check_write(WriteKind::Drop));
                let existed = try_early!(self.with_locks_of(&q.name, || -> RedDBResult<bool> {
                    let saved = self.forget_saved_view(&q.name)?;
                    let existed = self.inner.views.write().remove(&q.name).is_some() || saved;
                    if q.materialized || existed {
                        self.forget_materialized_view(&q.name)?;
                    }
                    Ok(existed)
                }));
                self.invalidate_plan_cache();
                self.invalidate_result_cache();
                need_exists!(existed, q.if_exists, "view", q.name);
                ok_msg(&format!("view {} dropped", q.name), "drop_view")
            }
            Q::CreatePolicy(q) => {
                bail_early!(
                    q.name.eq_ignore_ascii_case("__tenant_iso"),
                    RedDBError::query("reserved tenant policy name")
                );
                if let Some(refusal) = super::text_comparison::refuse_policy(&self.db(), &q, true) {
                    return CommonDispatch::EarlyReturn(Err(refusal));
                }
                let _answers = self.forget_answers_after();
                try_early!(self.store_rls_policy(&q));
                let msg = format!("policy {} on {} created", q.name, q.table);
                self.schema_vocabulary_apply(DdlEvent::CreatePolicy {
                    collection: q.table,
                    policy: q.name,
                });
                ok_msg(&msg, "create_policy")
            }
            Q::DropPolicy(q) => {
                bail_early!(
                    q.name.eq_ignore_ascii_case("__tenant_iso"),
                    RedDBError::query("reserved tenant policy name")
                );
                let _answers = self.forget_answers_after();
                let removed = try_early!(self.remove_rls_policy(&q.table, &q.name));
                bail_early!(
                    !removed && !q.if_exists,
                    crate::err!(NotFound, "policy {} on {} does not exist", q.name, q.table)
                );
                let msg = format!("policy {} on {} dropped", q.name, q.table);
                self.schema_vocabulary_apply(DdlEvent::DropPolicy {
                    collection: q.table,
                    policy: q.name,
                });
                ok_msg(&msg, "drop_policy")
            }
            Q::CreateServer(q) => {
                let reg = Arc::clone(&self.inner.foreign_tables);
                let exists = reg.server(&q.name).is_some();
                skip_if_exists!(exists, q.if_not_exists, "server", q.name, "create_server");
                let mut opts = crate::storage::fdw::FdwOptions::new();
                opts.values.extend(q.options);
                try_early!(reg.create_server(&q.name, &q.wrapper, opts));
                ok_msg(
                    &format!("server {} created (wrapper {})", q.name, q.wrapper),
                    "create_server",
                )
            }
            Q::DropServer(q) => {
                let existed = self.inner.foreign_tables.drop_server(&q.name);
                need_exists!(existed, q.if_exists, "server", q.name);
                let sfx = if q.cascade { " (cascade)" } else { "" };
                ok_msg(&format!("server {} dropped{sfx}", q.name), "drop_server")
            }
            Q::CreateForeignTable(q) => {
                use crate::storage::fdw::{FdwOptions, ForeignColumn, ForeignTable};
                let reg = Arc::clone(&self.inner.foreign_tables);
                let exists = reg.foreign_table(&q.name).is_some();
                skip_if_exists!(
                    exists,
                    q.if_not_exists,
                    "foreign table",
                    q.name,
                    "create_foreign_table"
                );
                let mut opts = FdwOptions::new();
                opts.values.extend(q.options);
                let columns = q
                    .columns
                    .into_iter()
                    .map(|c| ForeignColumn {
                        name: c.name,
                        data_type: c.data_type,
                        not_null: c.not_null,
                    })
                    .collect();
                let msg = format!("foreign table {} created (server {})", q.name, q.server);
                try_early!(reg.create_foreign_table(ForeignTable {
                    name: q.name,
                    server_name: q.server,
                    columns,
                    options: opts,
                }));
                self.invalidate_plan_cache();
                ok_msg(&msg, "create_foreign_table")
            }
            Q::DropForeignTable(q) => {
                let existed = self.inner.foreign_tables.drop_foreign_table(&q.name);
                need_exists!(existed, q.if_exists, "foreign table", q.name);
                self.invalidate_plan_cache();
                ok_msg(
                    &format!("foreign table {} dropped", q.name),
                    "drop_foreign_table",
                )
            }
            Q::CopyFrom(c) => {
                try_early!(self.check_copy_from_privilege(&c.table));
                try_early!(confine_copy_from_path(&c.path));
                self.execute_copy_from(query, &c)
            }
            Q::MaintenanceCommand(c) => self.execute_maintenance_command(query, &c),
            Q::Grant(g) => self.execute_grant_statement(query, &g),
            Q::Revoke(r) => self.execute_revoke_statement(query, &r),
            Q::AlterUser(a) => self.execute_alter_user_statement(query, &a),
            Q::CreateUser(u) => self.execute_create_user_statement(query, &u),
            Q::CreateIamPolicy { id, json } => self.execute_create_iam_policy(query, &id, &json),
            Q::DropIamPolicy { id } => self.execute_drop_iam_policy(query, &id),
            Q::AttachPolicy {
                policy_id: p,
                principal: u,
            } => self.execute_attach_policy(query, &p, &u),
            Q::DetachPolicy {
                policy_id: p,
                principal: u,
            } => self.execute_detach_policy(query, &p, &u),
            Q::ShowPolicies { filter } => self.execute_show_policies(query, filter.as_ref()),
            Q::ShowEffectivePermissions {
                user: u,
                resource: r,
            } => self.execute_show_effective_permissions(query, &u, r.as_ref()),
            Q::SimulatePolicy {
                user: u,
                action: a,
                resource: r,
            } => self.execute_simulate_policy(query, &u, &a, &r),
            Q::LintPolicy { source } => self.execute_lint_policy(query, &source),
            Q::MigratePolicyMode {
                target: t,
                dry_run: d,
            } => self.execute_migrate_policy_mode(query, &t, d),
            Q::CreateMigration(q) => self.execute_create_migration(query, &q),
            Q::ApplyMigration(q) => self.execute_apply_migration(query, &q),
            Q::RollbackMigration(q) => self.execute_rollback_migration(query, &q),
            Q::ExplainMigration(q) => self.execute_explain_migration(query, &q),
            _ => Err(RedDBError::query(
                "unsupported command in runtime dispatcher",
            )),
        };
        CommonDispatch::Done(res)
    }
    #[inline(never)]
    pub(super) fn execute_query_inner(&self, query: &str) -> RedDBResult<RuntimeQueryResult> {
        use super::statement_frame as sf;
        use QueryExpr as Q;
        let trimmed = query.trim_start();
        let has_audit = self.inner.query_audit.has_rules();
        let in_tx = || {
            self.inner
                .transaction_state
                .in_transaction(current_connection_id())
        };
        if !has_scope_override_active()
            && !trimmed.starts_with("WITHIN")
            && !trimmed.starts_with("within")
            && !has_audit
        {
            if !in_tx() {
                if let Some(result) = self
                    .try_fast_kv_command(query)
                    .or_else(|| self.try_fast_entity_lookup(query))
                    .or_else(|| self.try_fast_literal_indexed_lookup(query))
                    .or_else(|| self.try_fast_literal_in_lookup(query))
                    .or_else(|| self.try_fast_literal_batch_insert(query))
                    .or_else(|| self.try_fast_literal_point_update(query))
                {
                    return result;
                }
            } else if let Some(result) = self
                .try_fast_literal_indexed_lookup(query)
                .or_else(|| self.try_fast_literal_in_lookup(query))
            {
                return result;
            }
        }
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
        let exec_sql = rewritten_query.as_deref().unwrap_or(query);
        let frame =
            sf::StatementExecutionFrame::build(self, sf::StatementIdentity::Text(exec_sql))?;
        let _frame_guards = frame.install(self);
        let _log_span = crate::telemetry::span::query_span().entered();
        if let Some(rewritten) = frame.prepare_cte(exec_sql)? {
            return self.execute_query_expr(rewritten);
        }
        if !has_audit {
            if transaction.is_none() && (rewritten_query.is_some() || in_tx()) {
                if let Some(result) = self.try_fast_entity_lookup(exec_sql) {
                    return result;
                }
            }
            if let Some(result) = frame.read_result_cache(self) {
                return Ok(result);
            }
        }
        #[cfg(test)]
        RESULT_CACHE_MISS_EXECUTIONS.with(|count| count.set(count.get() + 1));
        let prepared = match transaction {
            Some(cmd) => sf::PreparedStatement {
                expr: Q::TransactionControl(cmd),
                mode: QueryMode::Sql,
            },
            None => frame.prepare_statement(self, exec_sql)?,
        };
        let (mode, expr) = (prepared.mode, prepared.expr);
        let _query_budget = super::query_budget::is_materialized_read(&expr)
            .then(|| self.query_budget_scope())
            .transpose()?;
        let cache_scopes = query_expr_result_cache_scopes(&expr);
        let cache_range = frame
            .can_read_result_cache()
            .then(|| self.result_cache_range(&expr))
            .flatten();
        let control_specs = query_control_event_specs(&expr);
        let audit_plan = query_audit_plan(&expr);
        let audit_started = Instant::now();
        let _lock_guard = match frame.prepare_dispatch(self, query, &expr) {
            Ok(sf::DispatchPreparation::Proceed(guard)) => guard,
            Ok(sf::DispatchPreparation::ShortCircuit(result)) => {
                if let Some(plan) = &audit_plan {
                    self.emit_query_audit(
                        query,
                        plan,
                        audit_started.elapsed().as_millis() as u64,
                        &result,
                    );
                }
                return Ok(result);
            }
            Err(err) => {
                self.emit_control_events(
                    &control_specs,
                    control_event_outcome_for_error(&err),
                    Some(err.to_string()),
                )?;
                return Err(err);
            }
        };
        let changes_accounts = matches!(
            expr,
            Q::Grant(_)
                | Q::Revoke(_)
                | Q::AlterUser(_)
                | Q::CreateUser(_)
                | Q::CreateIamPolicy { .. }
                | Q::DropIamPolicy { .. }
                | Q::AttachPolicy { .. }
                | Q::DetachPolicy { .. }
                | Q::MigratePolicyMode { dry_run: false, .. }
        );
        super::statement_values::prepare(&expr)?;
        self.refuse_enum_lists(&expr)?;
        let mut dispatched =
            self.dispatch_common_expr(expr, query, mode, Some((&frame, &cache_scopes)));
        if let CommonDispatch::Unhandled(expr) = dispatched {
            dispatched = self.dispatch_runtime_only_expr(*expr, query, mode);
        }
        let mut query_result = match dispatched {
            CommonDispatch::EarlyReturn(res) => return res,
            CommonDispatch::Done(res) => res,
            CommonDispatch::Unhandled(_) => unreachable!(),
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
        if !control_specs.is_empty() {
            let (outcome, reason) = match &query_result {
                Ok(_) => (Outcome::Allowed, None),
                Err(err) => (control_event_outcome_for_error(err), Some(err.to_string())),
            };
            self.emit_control_events(&control_specs, outcome, reason)?;
        }
        if let (Some(plan), Ok(result)) = (&audit_plan, &query_result) {
            self.emit_query_audit(
                query,
                plan,
                audit_started.elapsed().as_millis() as u64,
                result,
            );
        }
        if let Ok(ref result) = query_result {
            frame.write_result_cache_for_query(self, result, cache_scopes, cache_range);
        }
        query_result
    }
    pub fn execute_query_expr(&self, expr: QueryExpr) -> RedDBResult<RuntimeQueryResult> {
        let frame = super::statement_frame::StatementExecutionFrame::build(
            self,
            super::statement_frame::StatementIdentity::Expr(&expr),
        )?;
        let _frame_guards = frame.install(self);
        let expr = self.rewrite_view_refs(expr)?;
        self.validate_model_operations_before_auth(&expr)?;
        if let Err(err) = self.check_query_privilege(&expr) {
            crate::bail!(Query, "permission denied: {err}");
        }
        frame.release_snapshot_for_maintenance(&expr);
        let statement = query_expr_name(&expr);
        self.dispatch_expr(expr, statement, detect_mode(statement))
    }
    pub(super) fn validate_model_operations_before_auth(
        &self,
        expr: &QueryExpr,
    ) -> RedDBResult<()> {
        use crate::runtime::ddl::polymorphic_resolver;
        use reddb_rql::ast::KvCommand as K;
        use CollectionModel as M;
        use QueryExpr as Q;
        if !matches!(
            expr,
            Q::Table(_)
                | Q::Join(_)
                | Q::TransactionControl(_)
                | Q::Explain(_)
                | Q::ExplainAlter(_)
        ) {
            self.check_transaction_write()?;
        }
        self.validate_vault_table_access(expr)?;
        let (sys_check, name, expected_model) = match expr {
            Q::DropTable(q) => (true, q.name.as_str(), Some(M::TABLE)),
            Q::DropGraph(q) => (true, q.name.as_str(), Some(M::GRAPH)),
            Q::DropVector(q) => (true, q.name.as_str(), Some(M::Vector)),
            Q::DropDocument(q) => (true, q.name.as_str(), Some(M::Document)),
            Q::DropKv(q) => (true, q.name.as_str(), Some(q.model)),
            Q::DropCollection(q) => (true, q.name.as_str(), q.model),
            Q::Truncate(q) => (true, q.name.as_str(), q.model),
            Q::KvCommand(cmd) => match cmd {
                K::Put {
                    collection, model, ..
                }
                | K::Get {
                    collection, model, ..
                }
                | K::Incr {
                    collection, model, ..
                }
                | K::Cas {
                    collection, model, ..
                }
                | K::List {
                    collection, model, ..
                }
                | K::Delete {
                    collection, model, ..
                }
                | K::Watch {
                    collection, model, ..
                } => (false, collection.as_str(), Some(*model)),
                K::Rotate { collection, .. }
                | K::History { collection, .. }
                | K::Purge { collection, .. }
                | K::Reveal { collection, .. } => (false, collection.as_str(), Some(M::VAULT)),
                K::InvalidateTags { collection, .. } => (false, collection.as_str(), Some(M::KV)),
            },
            Q::ConfigCommand(cmd) => {
                self.validate_config_command_before_auth(cmd)?;
                return Ok(());
            }
            _ => return Ok(()),
        };
        crate::bail_if!(
            sys_check && crate::runtime::impl_ddl::is_system_schema_name(name),
            RedDBError::query("system schema is read-only")
        );
        let Some(expected_model) = expected_model else {
            return Ok(());
        };
        let db = self.inner.db.snapshot();
        if let Some(contract) = db.collection_contract_arc(name) {
            if db.store().get_collection(name).is_some() {
                return polymorphic_resolver::ensure_model_match(
                    expected_model,
                    contract.declared_model,
                );
            }
        }
        let Some(mut actual_model) = db.collection_model(name) else {
            return Ok(());
        };
        if actual_model != expected_model {
            let store = db.store();
            let _created = (!publication_fence::held_by_current_thread())
                .then(|| store.vault_publication_lock.lock());
            if let Some(contract) = self.inner.db.snapshot().collection_contract_arc(name) {
                actual_model = contract.declared_model;
            }
        }
        polymorphic_resolver::ensure_model_match(expected_model, actual_model)
    }
    pub fn has_views(&self) -> bool {
        self.inner.views.read().values().any(|v| !v.materialized)
    }
    pub(super) fn rewrite_view_refs(&self, expr: QueryExpr) -> RedDBResult<QueryExpr> {
        let expr = self.resolve_keyword_columns(expr);
        self.refuse_lifetime_fields(&expr)?;
        let views = self.inner.views.read();
        if views.is_empty() {
            return Ok(expr);
        }
        nesting::check_views(&expr, &views).map_err(RedDBError::Query)?;
        Ok(self.rewrite_view_refs_inner(&views, expr))
    }
    fn replace_views_in_join(
        &self,
        views: &nesting::Views,
        join: &mut JoinQuery,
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
    fn view_body(&self, views: &nesting::Views, name: &str) -> Option<QueryExpr> {
        let view = views.get(name).filter(|v| !v.materialized)?;
        Some(self.rewrite_view_refs_inner(views, (*view.query).clone()))
    }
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
        match expr {
            QueryExpr::Table(mut tq) => {
                match &mut tq.source {
                    Some(TableSource::Subquery(body)) => {
                        **body = self.rewrite_view_refs_inner(views, (**body).clone());
                        return QueryExpr::Table(tq);
                    }
                    Some(TableSource::SetOperation { left, right, .. }) => {
                        **left = self.rewrite_view_refs_inner(views, (**left).clone());
                        **right = self.rewrite_view_refs_inner(views, (**right).clone());
                        return QueryExpr::Table(tq);
                    }
                    Some(
                        TableSource::Values { .. }
                        | TableSource::Recursive { .. }
                        | TableSource::Unnest { .. },
                    ) => return QueryExpr::Table(tq),
                    _ => {}
                }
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
            other => other,
        }
    }
    fn run_table_query(&self, table: &TableQuery) -> RedDBResult<UnifiedResult> {
        execute_runtime_table_query(
            &self.inner.db.snapshot(),
            table,
            Some(&self.inner.index_store),
        )
    }
    fn resolve_table_expr_subqueries(
        &self,
        mut table: TableQuery,
        frame: &dyn super::statement_frame::ReadFrame,
    ) -> RedDBResult<TableQuery> {
        super::view_select::name_columns(&mut table, false);
        table.source = match table.source.take() {
            Some(TableSource::Subquery(inner))
                if self.runs_as_statement(&inner) || self.reads_row_in_subquery(&table) =>
            {
                Some(self.materialize_subquery(*inner)?)
            }
            Some(TableSource::Subquery(inner)) => Some(TableSource::Subquery(Box::new(
                self.resolve_select_expr_subqueries(*inner, frame)?,
            ))),
            Some(TableSource::Recursive {
                name,
                columns,
                anchor,
                term,
            }) => Some(self.materialize_recursive_cte(name, columns, *anchor, *term)?),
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
                table.columns = columns
                    .iter()
                    .map(|c| {
                        Projection::Field(
                            FieldRef::TableColumn {
                                table: String::new(),
                                column: c.clone(),
                            },
                            None,
                        )
                    })
                    .collect();
                Some(TableSource::Values { columns, rows })
            }
            Some(TableSource::Unnest {
                column,
                array,
                ordinality,
            }) => Some(self.materialize_unnest(column, *array, ordinality)?),
            other => other,
        };
        if matches!(table.source, Some(TableSource::Values { .. }))
            && self.reads_row_in_subquery(&table)
        {
            self.filter_values_by_row(&mut table, frame)?;
            if self.reads_row_in_subquery(&table) {
                return self.project_values_by_row(&table, frame);
            }
        }
        let outer = QueryExpr::Table(table.clone());
        let scopes = OuterScope::of([&outer]);
        let res = |e| self.resolve_expr_subqueries(e, &scopes, frame);
        for item in &mut table.select_items {
            if let SelectItem::Expr { expr, .. } = item {
                self.qualify_scalar_predicate_columns(&table.table, table.alias.as_deref(), expr)?;
                if !super::correlated_scalar::is_correlated(expr, &scopes.names) {
                    *expr = res(expr.clone())?;
                }
            }
        }
        if let Some(where_expr) = table.where_expr.take() {
            table.where_expr = Some(self.resolve_where_subqueries(where_expr, &scopes, frame)?);
            table.filter = None;
        }
        if let Some(having_expr) = table.having_expr.take() {
            table.having_expr = Some(res(having_expr)?);
            table.having = None;
        }
        for expr in table
            .group_by_exprs
            .iter_mut()
            .chain(table.distinct_on.iter_mut())
            .chain(table.grouping_sets.iter_mut().flatten())
        {
            *expr = res(expr.clone())?;
        }
        for clause in &mut table.order_by {
            if let Some(expr) = clause.expr.take() {
                clause.expr = Some(res(expr)?);
            }
        }
        Ok(table)
    }
    pub(super) fn runs_as_statement(&self, query: &QueryExpr) -> bool {
        let QueryExpr::Table(table) = query else {
            return true;
        };
        let mut nested = false;
        super::having_exists::visit_table_exists(table, |_| nested = true);
        for item in &table.select_items {
            if let SelectItem::Expr { expr, .. } = item {
                reddb_engine::query::parameters::visit_expr(expr, &mut |part| {
                    nested |= matches!(part, RqlExpr::Subquery { .. });
                });
            }
        }
        nested
            || super::red_schema::is_virtual_table(&table.table)
            || self
                .db()
                .collection_contract_arc(&table.table)
                .is_some_and(|c| super::virtual_columns::contract_has_virtual_generated_columns(&c))
    }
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
        array: RqlExpr,
        ordinality: Option<String>,
    ) -> RedDBResult<TableSource> {
        crate::bail_if!(
            !super::query_exec::expr_is_source_free(&array),
            RedDBError::query("UNNEST requires a source-free array expression")
        );
        let elements = match super::expr_eval::evaluate_typed_expr_with_secret_literals(
            &array,
            &|_: &FieldRef| None,
        )
        .map_err(RedDBError::query)?
        {
            Value::Array(el) => el,
            Value::Null => Vec::new(),
            _ => {
                return Err(RedDBError::query(
                    "array function requires an array argument",
                ))
            }
        };
        crate::bail_if!(
            elements.iter().any(|e| matches!(e, Value::Array(_))),
            RedDBError::query("multidimensional arrays are unsupported")
        );
        super::materialization_limit::guard(&self.db(), "UNNEST", elements.len())?;
        super::query_budget::charge(u64::try_from(elements.len()).unwrap_or(u64::MAX))?;
        let with_ord = ordinality.is_some();
        let columns = std::iter::once(column).chain(ordinality).collect();
        let rows = elements
            .into_iter()
            .enumerate()
            .map(|(i, e)| {
                let mut row = vec![RqlExpr::lit(e)];
                if with_ord {
                    row.push(RqlExpr::lit(Value::BigInt((i + 1) as i64)));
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
            crate::bail_if!(
                rows.len() + working.len() > MAX_RECURSIVE_ROWS,
                Query,
                "recursive CTE {name:?} exceeded {MAX_RECURSIVE_ROWS} rows"
            );
            super::query_budget::charge(working.len() as u64)?;
            let est_bytes: usize = working
                .iter()
                .flatten()
                .map(|e| match e {
                    RqlExpr::Literal { value, .. } => {
                        crate::storage::unified::memory_size::value_heap_bytes(value)
                    }
                    _ => 0,
                })
                .sum();
            memory.admit_growth(
                (est_bytes + std::mem::size_of::<Vec<RqlExpr>>() * working.len()) as u64,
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
        crate::bail_if!(
            !working.is_empty(),
            Query,
            "recursive CTE {name:?} exceeded {MAX_RECURSION_DEPTH} iterations"
        );
        Ok(TableSource::Values { columns, rows })
    }
    fn reads_row_in_subquery(&self, table: &TableQuery) -> bool {
        let scopes = table_scopes(table);
        table
            .where_expr
            .iter()
            .chain(table.select_items.iter().filter_map(|item| match item {
                SelectItem::Expr { expr, .. } => Some(expr),
                SelectItem::Wildcard => None,
            }))
            .any(|expr| self.reads_outer_row(expr, &scopes))
    }
    fn filter_values_by_row(
        &self,
        table: &mut TableQuery,
        frame: &dyn super::statement_frame::ReadFrame,
    ) -> RedDBResult<()> {
        let relation = table.alias.clone().unwrap_or_else(|| table.table.clone());
        let mut one_row = TableQuery::new(&table.table);
        one_row.alias = table.alias.clone();
        let (Some(TableSource::Values { columns, rows }), Some(predicate)) =
            (&mut table.source, &table.where_expr)
        else {
            return Ok(());
        };
        let outer = derived_row(&relation, columns);
        let outer = OuterScope::of([&outer]);
        let mut kept = Vec::new();
        for row in std::mem::take(rows) {
            let mut pred = predicate.clone();
            self.bind_outer_row(&mut pred, &relation, columns, &row, frame)?;
            one_row.where_expr = Some(self.resolve_where_subqueries(pred, &outer, frame)?);
            one_row.source = Some(TableSource::Values {
                columns: columns.clone(),
                rows: vec![row.clone()],
            });
            if !self.run_table_query(&one_row)?.records.is_empty() {
                kept.push(row);
            }
        }
        *rows = kept;
        table.where_expr = None;
        table.filter = None;
        Ok(())
    }
    fn project_values_by_row(
        &self,
        table: &TableQuery,
        frame: &dyn super::statement_frame::ReadFrame,
    ) -> RedDBResult<TableQuery> {
        let Some(TableSource::Values { columns, rows }) = &table.source else {
            return Ok(table.clone());
        };
        crate::bail_if!(
            !table.group_by.is_empty()
                || !table.grouping_sets.is_empty()
                || !table.distinct_on.is_empty()
                || table.having.is_some()
                || !table.order_by.is_empty()
                || reddb_engine::query::runtime::aggregation::has_aggregate_projections(
                    &reddb_rql::sql_lowering::effective_table_projections(table),
                ),
            RedDBError::query(
                "aggregates, GROUP BY, HAVING and ORDER BY are unsupported with correlated VALUES projections"
            )
        );
        let mut output_columns = Vec::new();
        for item in &table.select_items {
            match item {
                SelectItem::Wildcard => output_columns.extend(columns.iter().cloned()),
                SelectItem::Expr { expr, alias } => {
                    output_columns.push(alias.clone().unwrap_or_else(|| match expr {
                        RqlExpr::Column {
                            field: FieldRef::TableColumn { column, .. },
                            ..
                        } => column.clone(),
                        _ => reddb_rql::sql_lowering::render_expr_label(expr),
                    }))
                }
            }
        }
        let mut template = table.clone();
        (
            template.source,
            template.limit,
            template.offset,
            template.distinct,
        ) = (None, None, None, false);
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
            let result = self.run_table_query(&current)?;
            output_rows.extend(result.records.iter().map(|rec| {
                output_columns
                    .iter()
                    .map(|name| RqlExpr::lit(rec.get(name).cloned().unwrap_or(Value::Null)))
                    .collect()
            }));
        }
        let mut output = TableQuery::new(&table.table);
        output.alias = table.alias.clone();
        output.source = Some(TableSource::Values {
            columns: output_columns,
            rows: output_rows,
        });
        (output.limit, output.offset, output.distinct) =
            (table.limit, table.offset, table.distinct);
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
                crate::bail_if!(has_exists, RedDBError::query("NOT_YET_SUPPORTED: EXISTS in the WHERE of a nested SELECT; use IN (SELECT ...) there"));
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
        mut expr: RqlExpr,
        outer_scopes: &OuterScope<'_>,
        frame: &dyn super::statement_frame::ReadFrame,
    ) -> RedDBResult<RqlExpr> {
        use RqlExpr as E;
        if let E::Subquery { query, span } = expr {
            let values = self.execute_expr_subquery_values(query, outer_scopes, frame)?;
            crate::bail_if!(
                values.len() > 1,
                RedDBError::query("scalar subquery returned more than one row")
            );
            return Ok(E::Literal {
                value: values.into_iter().next().unwrap_or(Value::Null),
                span,
            });
        }
        let rm = |e: &mut E| -> RedDBResult<()> {
            let cur = std::mem::replace(e, E::lit(Value::Null));
            *e = self.resolve_expr_subqueries(cur, outer_scopes, frame)?;
            Ok(())
        };
        match &mut expr {
            E::BinaryOp { lhs, rhs, .. } => {
                rm(lhs)?;
                rm(rhs)?;
            }
            E::UnaryOp { operand, .. } | E::IsNull { operand, .. } => rm(operand)?,
            E::Cast { inner, .. } => rm(inner)?,
            E::FunctionCall { name, .. } if name.as_str() == reddb_rql::ast::EXISTS_EXPR => {}
            E::FunctionCall { args, .. } => {
                for a in args {
                    rm(a)?;
                }
            }
            E::WindowFunctionCall { args, window, .. } => {
                for a in args.iter_mut().chain(&mut window.partition_by) {
                    rm(a)?;
                }
                for c in &mut window.order_by {
                    rm(&mut c.expr)?;
                }
            }
            E::Case {
                branches, else_, ..
            } => {
                for (c, v) in branches {
                    rm(c)?;
                    rm(v)?;
                }
                if let Some(e) = else_ {
                    rm(e)?;
                }
            }
            E::InList { target, values, .. } => {
                rm(target)?;
                let mut resolved = Vec::new();
                for v in std::mem::take(values) {
                    if let E::Subquery { query, .. } = v {
                        resolved.extend(
                            self.execute_expr_subquery_values(query, outer_scopes, frame)?
                                .into_iter()
                                .map(E::lit),
                        );
                    } else {
                        resolved.push(self.resolve_expr_subqueries(v, outer_scopes, frame)?);
                    }
                }
                *values = resolved;
            }
            E::Between {
                target, low, high, ..
            } => {
                rm(target)?;
                rm(low)?;
                rm(high)?;
            }
            _ => {}
        }
        Ok(expr)
    }
    pub(super) fn execute_expr_subquery_values(
        &self,
        subquery: reddb_rql::ast::ExprSubquery,
        outer_scopes: &OuterScope<'_>,
        frame: &dyn super::statement_frame::ReadFrame,
    ) -> RedDBResult<Vec<Value>> {
        let query = *subquery.query;
        crate::bail_if!(names_outer_scope(&query, &outer_scopes.names), RedDBError::query("NOT_YET_SUPPORTED: correlated subqueries are not supported yet; track follow-up issue #470-correlated-subqueries"));
        let query = self.rewrite_view_refs(query)?;
        self.refuse_unqualified_outer_columns(&query, outer_scopes, &[])?;
        if matches!(query, QueryExpr::Table(_)) && self.runs_as_statement(&query) {
            return first_column_values(self.execute_query_expr(query)?.result);
        }
        let query = self.resolve_select_expr_subqueries(query, frame)?;
        let result = match self.authorize_relational_select_expr(query, frame)? {
            QueryExpr::Table(table) => self.run_table_query(&table)?,
            QueryExpr::Join(join) => execute_runtime_join_query(self, &join)?,
            other => crate::bail!(
                Query,
                "expression subquery must be a SELECT query, got {}",
                query_expr_name(&other)
            ),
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
            crate::bail_if!(
                effective_graph_filter(graph).is_some_and(|filter| {
                    super::where_subquery::contains_subquery(&filter_to_expr(&filter))
                }),
                RedDBError::query(
                    "MATCH does not support a subquery in WHERE; run it first and pass its values"
                )
            );
        }
        let (graph, node_properties, edge_properties) = self.materialize_graph_with_rls()?;
        let result = UnifiedExecutor::execute_on_with_graph_properties_checked(
            &graph,
            expr,
            node_properties,
            edge_properties,
            super::function_budget::graph_work_check(),
        )
        .map_err(RedDBError::query)?;
        Ok(RuntimeQueryResult::select(
            query.to_string(),
            mode,
            statement,
            "materialized-graph",
            result,
        ))
    }
    fn dispatch_expr(
        &self,
        expr: QueryExpr,
        query_str: &str,
        mode: QueryMode,
    ) -> RedDBResult<RuntimeQueryResult> {
        let is_read = super::query_budget::is_materialized_read(&expr);
        let _budget = is_read
            .then(|| {
                super::query_budget::Scope::enter(
                    self.resource_limits(),
                    &self.inner.query_budget_slots,
                )
            })
            .transpose()?;
        let statement = query_expr_name(&expr);
        let result = (|| {
            super::statement_values::prepare(&expr)?;
            self.refuse_enum_lists(&expr)?;
            match self.dispatch_common_expr(expr, query_str, mode, None) {
                CommonDispatch::Done(res) | CommonDispatch::EarlyReturn(res) => res,
                CommonDispatch::Unhandled(_) => Err(crate::err!(
                    Query,
                    "prepared-statement execution does not support {statement} statements"
                )),
            }
        })();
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
        crate::bail_if!(
            !is_graph_tvf_name(name),
            Query,
            "unknown table function: {name}"
        );
        crate::bail_if!(
            args.len() != 1,
            Query,
            "table function '{name}' takes exactly 1 graph argument, got {}",
            args.len()
        );
        let (nodes, edges) = self.materialize_whole_graph_abstract()?;
        self.dispatch_graph_algorithm(name, nodes, edges, named_args)
    }
    pub(crate) fn revive_versioned_updates_since(
        &self,
        conn_id: u64,
        stamper_xid: u64,
    ) -> RedDBResult<usize> {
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
            let _publication = store.vault_publication_lock.lock();
            let mut guard = self.inner.pending_versioned_updates.write();
            let Some(pending) = guard.get_mut(&conn_id) else {
                continue;
            };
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
        let mut columns: Vec<String> =
            ["op", "source", "estimated_rows", "estimated_cost", "depth"]
                .into_iter()
                .map(str::to_string)
                .collect();
        let vector_details = explain.statement == "vector";
        let include_index = !vector_details && plan_node_has_index(&explain.logical_plan.root);
        if vector_details {
            columns.extend(["access_path_reason".into(), "index_hint".into()]);
        } else if include_index {
            columns.push("index".into());
        }
        let mut records = Vec::new();
        for name in &explain.cte_materializations {
            let mut rec = plan_base_record("CteScan", Some(name.clone()), 0.0, 0.0, 0);
            if include_index {
                rec.set("index", Value::Null);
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
        Ok(RuntimeQueryResult::select(
            raw_query.to_string(),
            explain.mode,
            "explain",
            "runtime-explain",
            UnifiedResult {
                columns,
                records,
                ..Default::default()
            },
        ))
    }
    fn can_show_storage_metrics(&self, source: Option<&str>) -> bool {
        current_tenant().is_none()
            && source.is_none_or(|s| !self.is_rls_enabled(s))
            && current_auth_identity().is_none_or(|(_, role)| role == crate::auth::Role::Admin)
    }
    fn explain_analyze_vector_as_rows(
        &self,
        raw_query: &str,
        expr: QueryExpr,
    ) -> RedDBResult<RuntimeQueryResult> {
        let QueryExpr::Vector(query) = &expr else {
            return Err(RedDBError::internal("expected vector analysis target"));
        };
        let source = query.collection.clone();
        let execution = self.execute_query_expr(expr)?;
        let stats = execution.result.stats;
        let v = stats
            .vector
            .as_ref()
            .ok_or_else(|| RedDBError::internal("vector executor did not provide measurements"))?;
        let (u, t) = (Value::UnsignedInteger, Value::text);
        let (columns, record) = record_from_fields([
            ("op", t(v.access_path.clone())),
            ("source", t(source)),
            ("index_used", Value::Boolean(v.index_used)),
            ("mode_requested", t(v.mode_requested.clone())),
            ("mode_executed", t(v.mode_executed.clone())),
            (
                "fallback_reason",
                v.fallback_reason.clone().map_or(Value::Null, t),
            ),
            (
                "approximate_distance_evaluations",
                u(v.approximate_distance_evaluations),
            ),
            ("peak_topk_entries", u(v.peak_topk_entries)),
            ("candidates_examined", u(v.candidates_examined)),
            ("metadata_rejected", u(v.metadata_rejected)),
            ("rls_rejected", u(v.rls_rejected)),
            ("visibility_rejected", u(v.visibility_rejected)),
            (
                "exact_distance_evaluations",
                u(v.exact_distance_evaluations),
            ),
            ("actual_rows", u(v.rows_returned)),
            (
                "actual_ms",
                Value::Float(stats.exec_time_us as f64 / 1000.0),
            ),
            ("metrics_scope", Value::text("vector_pipeline")),
            (
                "operators",
                Value::Json(v.operators_json().to_string().into_bytes()),
            ),
        ]);
        Ok(explain_analyze_result(
            raw_query,
            execution.mode,
            UnifiedResult {
                columns,
                records: vec![record],
                stats,
                pre_serialized_json: None,
            },
        ))
    }
    fn is_document_source(&self, source: &str) -> bool {
        self.db()
            .collection_contract_arc(source)
            .is_some_and(|c| c.declared_model == CollectionModel::Document)
    }
    fn explain_analyze_count_as_rows(
        &self,
        raw_query: &str,
        table: TableQuery,
    ) -> RedDBResult<RuntimeQueryResult> {
        crate::bail_if!(
            !super::query_exec::table_scan::explainable(&table),
            RedDBError::query("EXPLAIN ANALYZE SELECT currently supports scalar COUNT and SUM")
        );
        let source = table.table.clone();
        let document_source = self.is_document_source(&source);
        let show = self.can_show_storage_metrics(Some(&source));
        let started = Instant::now();
        let ((execution, m), proj) = super::query_exec::table_scan::observe(|| {
            reddb_engine::storage::scan_metrics::capture(|| {
                self.execute_query_expr(QueryExpr::Table(table))
            })
        });
        let mut execution = execution?;
        let rows = execution.result.records.len() as u64;
        let scan = m.count_scan.filter(|_| show);
        let doc_scan = m.document_scan.filter(|_| document_source && show);
        let st_rows = scan.filter(|_| doc_scan.is_none());
        let examined = doc_scan
            .map(|s| s.scanned)
            .or_else(|| st_rows.map(|s| s.resident + s.decoded));
        let u = Value::UnsignedInteger;
        let pc = |c| if show { u(c) } else { Value::Null };
        let pt = |s: &str| if show { Value::text(s) } else { Value::Null };
        let opt_u = |o: Option<u64>| o.map_or(Value::Null, u);
        let col_pages = ::serde_json::to_string(&proj.columns).unwrap_or_default();
        let (columns, record) = record_from_fields([
            ("source", Value::text(source)),
            ("metrics_scope", Value::text("statement_thread")),
            ("table_scan", pt(proj.plan)),
            ("fallback_reason", pt(proj.reason)),
            ("column_pages_bytes", pt(&col_pages)),
            ("columnar_rows", pc(proj.rows as u64)),
            ("columnar_batches", pc(proj.batches as u64)),
            ("columnar_groups_skipped", pc(proj.skipped as u64)),
            (
                "page_size_bytes",
                opt_u(
                    self.db()
                        .is_paged()
                        .then_some(reddb_file::PAGED_PAGE_SIZE as u64),
                ),
            ),
            ("actual_rows", u(rows)),
            (
                "actual_ms",
                Value::Float(started.elapsed().as_secs_f64() * 1000.0),
            ),
            ("rows_examined", opt_u(examined)),
            ("rows_matched", opt_u(scan.map(|s| s.matched))),
            ("resident_rows", opt_u(st_rows.map(|s| s.resident))),
            ("decoded_rows", opt_u(st_rows.map(|s| s.decoded))),
            ("logical_page_reads", pc(m.logical_page_reads)),
            ("page_cache_hits", pc(m.page_cache_hits)),
            ("file_page_reads", pc(m.file_page_reads)),
            ("sealed_rows_pruned", pc(m.sealed_rows_pruned)),
            (
                "sealed_block_decompressions",
                pc(m.sealed_block_decompressions),
            ),
        ]);
        execution.result.columns = columns;
        execution.result.records = vec![record];
        if document_source {
            append_document_scan_metrics(
                &mut execution.result.columns,
                &mut execution.result.records,
                doc_scan,
            );
        }
        execution.result.pre_serialized_json = None;
        execution.query = raw_query.to_string();
        execution.statement = "explain_analyze";
        execution.engine = "runtime-explain-analyze";
        Ok(execution)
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
        let show = self.can_show_storage_metrics(source);
        let started = Instant::now();
        let (execution, m) =
            reddb_engine::storage::scan_metrics::capture(|| self.execute_query_expr(expr));
        let execution = execution?;
        let elapsed_ms = started.elapsed().as_secs_f64() * 1000.0;
        let actual_rows = execution.result.records.len() as u64;
        let page_fields = [
            ("logical_page_reads", m.logical_page_reads),
            ("page_cache_hits", m.page_cache_hits),
            ("file_page_reads", m.file_page_reads),
            ("sealed_rows_pruned", m.sealed_rows_pruned),
            ("sealed_block_decompressions", m.sealed_block_decompressions),
        ];
        let mut columns: Vec<String> = EXPLAIN_ANALYZE_COLS
            .into_iter()
            .chain(page_fields.iter().map(|(k, _)| *k))
            .map(str::to_string)
            .collect();
        let mut records = Vec::new();
        walk_analyze_plan_node(
            &explain.logical_plan.root,
            0,
            actual_rows,
            elapsed_ms,
            &mut records,
        );
        for (idx, rec) in records.iter_mut().enumerate() {
            for (key, val) in page_fields {
                rec.set(
                    key,
                    if idx == 0 && show {
                        Value::UnsignedInteger(val)
                    } else {
                        Value::Null
                    },
                );
            }
        }
        if document_source {
            append_document_scan_metrics(
                &mut columns,
                &mut records,
                m.document_scan.filter(|_| show),
            );
        }
        Ok(explain_analyze_result(
            raw_query,
            explain.mode,
            UnifiedResult {
                columns,
                records,
                stats: execution.result.stats,
                pre_serialized_json: None,
            },
        ))
    }
    fn explain_analyze_select_or_count(
        &self,
        raw_query: &str,
        expr: QueryExpr,
        explain: impl FnOnce(&QueryExpr) -> RedDBResult<RuntimeQueryExplain>,
    ) -> RedDBResult<RuntimeQueryResult> {
        match expr {
            QueryExpr::Table(t) if super::query_exec::table_scan::explainable(&t) => {
                self.explain_analyze_count_as_rows(raw_query, t)
            }
            expr => {
                let plan = explain(&expr)?;
                self.explain_analyze_select_with_explain_as_rows(raw_query, plan, expr)
            }
        }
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
        crate::bail_if!(
            strip_keyword_ci(inner_sql.trim_start(), "SELECT").is_none(),
            RedDBError::query("EXPLAIN ANALYZE with parameters currently supports SELECT")
        );
        let bound = self.bind_query_params(inner_sql, params)?;
        self.explain_analyze_select_or_count(raw_query, bound, |e| {
            self.explain_query_expr(inner_sql, detect_mode(inner_sql), e.clone(), Vec::new())
        })
    }
    fn explain_analyze_as_rows(
        &self,
        raw_query: &str,
        inner_sql: &str,
    ) -> RedDBResult<RuntimeQueryResult> {
        if strip_keyword_ci(inner_sql.trim_start(), "SELECT").is_some() {
            let expr = parse_multi(inner_sql).map_err(RedDBError::query)?;
            return self.explain_analyze_select_or_count(raw_query, expr, |_| {
                self.explain_query(inner_sql)
            });
        }
        if strip_keyword_ci(inner_sql.trim_start(), "VECTOR").is_some() {
            let expr = parse_multi(inner_sql).map_err(RedDBError::query)?;
            if matches!(&expr, QueryExpr::Vector(_)) {
                return self.explain_analyze_vector_as_rows(raw_query, expr);
            }
        }
        crate::bail_if!(
            !starts_with_dml_keyword(inner_sql),
            RedDBError::query(
                "EXPLAIN ANALYZE currently supports scalar SELECT COUNT(*), INSERT, UPDATE, DELETE, and VECTOR SEARCH"
            )
        );
        self.check_transaction_write()?;
        let explain = self.explain_query(inner_sql)?;
        crate::bail_if!(
            self.inner
                .transaction_state
                .in_transaction(current_connection_id()),
            RedDBError::query("EXPLAIN ANALYZE requires no active transaction")
        );
        self.execute_query_inner("BEGIN")?;
        let started = Instant::now();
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
        let mut records = Vec::new();
        walk_analyze_plan_node(
            &explain.logical_plan.root,
            0,
            affected_rows,
            elapsed_ms,
            &mut records,
        );
        Ok(explain_analyze_result(
            raw_query,
            explain.mode,
            UnifiedResult {
                columns: EXPLAIN_ANALYZE_COLS
                    .into_iter()
                    .map(str::to_string)
                    .collect(),
                records,
                ..Default::default()
            },
        ))
    }
}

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
    if !(contains(b"user") && (contains(b"create") || contains(b"alter"))) {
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
        _ => "credential statement (SQL redacted)".to_string(),
    }
}

fn strip_explain_analyze_prefix(sql: &str) -> Option<&str> {
    let rest = strip_keyword_ci(sql.trim_start(), "EXPLAIN")?.trim_start();
    Some(strip_keyword_ci(rest, "ANALYZE")?.trim_start()).filter(|inner| !inner.is_empty())
}

fn strip_keyword_ci<'a>(sql: &'a str, keyword: &str) -> Option<&'a str> {
    let head = sql.get(..keyword.len())?;
    let rest = &sql[keyword.len()..];
    (head.eq_ignore_ascii_case(keyword)
        && !rest
            .chars()
            .next()
            .is_some_and(|ch| !ch.is_ascii_whitespace()))
    .then_some(rest)
}

fn starts_with_dml_keyword(sql: &str) -> bool {
    let trimmed = sql.trim_start();
    let end = trimmed
        .find(|ch: char| ch.is_ascii_whitespace())
        .unwrap_or(trimmed.len());
    let head = &trimmed[..end];
    head.eq_ignore_ascii_case("INSERT")
        || head.eq_ignore_ascii_case("UPDATE")
        || head.eq_ignore_ascii_case("DELETE")
}

const EXPLAIN_ANALYZE_COLS: [&str; 7] = [
    "op",
    "source",
    "estimated_rows",
    "estimated_cost",
    "actual_rows",
    "actual_ms",
    "depth",
];

fn explain_analyze_result(
    raw_query: &str,
    mode: QueryMode,
    result: UnifiedResult,
) -> RuntimeQueryResult {
    RuntimeQueryResult::select(
        raw_query.to_string(),
        mode,
        "explain_analyze",
        "runtime-explain-analyze",
        result,
    )
}

fn estimate_value(estimate: f64) -> Value {
    if estimate.is_nan() {
        Value::Null
    } else {
        Value::Float(estimate)
    }
}

fn record_from_fields(
    fields: impl IntoIterator<Item = (&'static str, Value)>,
) -> (Vec<String>, UnifiedRecord) {
    let mut rec = UnifiedRecord::default();
    let mut cols = Vec::new();
    for (name, val) in fields {
        cols.push(name.to_string());
        rec.set(name, val);
    }
    (cols, rec)
}

fn plan_base_record(
    op: impl Into<String>,
    source: Option<String>,
    est_rows: f64,
    est_cost: f64,
    depth: usize,
) -> UnifiedRecord {
    let mut rec = UnifiedRecord::default();
    rec.set("op", Value::text(op.into()));
    rec.set("source", source.map_or(Value::Null, Value::text));
    rec.set("estimated_rows", estimate_value(est_rows));
    rec.set("estimated_cost", estimate_value(est_cost));
    rec.set("depth", Value::Integer(depth as i64));
    rec
}

fn plan_node_record(node: &CanonicalLogicalNode, depth: usize) -> UnifiedRecord {
    plan_base_record(
        node.operator.clone(),
        node.source.clone(),
        node.estimated_rows,
        node.operator_cost,
        depth,
    )
}

fn plan_node_index_name(node: &CanonicalLogicalNode) -> Option<&str> {
    node.details
        .get("index")
        .or_else(|| node.details.get("index_hint"))
        .map(String::as_str)
}

fn plan_node_has_index(node: &CanonicalLogicalNode) -> bool {
    plan_node_index_name(node).is_some() || node.children.iter().any(plan_node_has_index)
}

fn walk_plan_node(
    node: &CanonicalLogicalNode,
    depth: usize,
    out: &mut Vec<UnifiedRecord>,
    vector_details: bool,
    include_index: bool,
) {
    let mut rec = plan_node_record(node, depth);
    if vector_details {
        for name in ["access_path_reason", "index_hint"] {
            rec.set(
                name,
                node.details
                    .get(name)
                    .cloned()
                    .map_or(Value::Null, Value::text),
            );
        }
    } else if include_index {
        rec.set(
            "index",
            plan_node_index_name(node).map_or(Value::Null, |n| Value::text(n.to_string())),
        );
    }
    out.push(rec);
    for child in &node.children {
        walk_plan_node(child, depth + 1, out, vector_details, include_index);
    }
}

fn append_document_scan_metrics(
    columns: &mut Vec<String>,
    records: &mut [UnifiedRecord],
    scan: Option<DocumentScan>,
) {
    let u = Value::UnsignedInteger;
    let fields = [
        (
            "borrowed_document_scan",
            scan.map(|s| Value::Boolean(s.borrowed)),
        ),
        ("documents_scanned", scan.map(|s| u(s.scanned))),
        ("documents_materialized", scan.map(|s| u(s.materialized))),
        (
            "documents_fully_decoded",
            scan.and_then(|s| s.fully_decoded).map(u),
        ),
        (
            "documents_rejected_before_materialization",
            scan.map(|s| u(s.rejected_before_materialization)),
        ),
    ];
    for (name, mut value) in fields {
        columns.push(name.to_string());
        for record in records.iter_mut() {
            record.set(name, value.take().unwrap_or(Value::Null));
        }
    }
}

fn walk_analyze_plan_node(
    node: &CanonicalLogicalNode,
    depth: usize,
    affected_rows: u64,
    elapsed_ms: f64,
    out: &mut Vec<UnifiedRecord>,
) {
    let mut rec = plan_node_record(node, depth);
    rec.set(
        "actual_rows",
        Value::UnsignedInteger(if depth == 0 { affected_rows } else { 0 }),
    );
    rec.set(
        "actual_ms",
        Value::Float(if depth == 0 { elapsed_ms } else { 0.0 }),
    );
    out.push(rec);
    for child in &node.children {
        walk_analyze_plan_node(child, depth + 1, 0, 0.0, out);
    }
}

fn reject_engine_internal_vault_key(key: &str) -> RedDBResult<()> {
    let lowered = key.to_ascii_lowercase();
    let internal = lowered == "red.secret.aes_key"
        || lowered.starts_with("red.iam.")
        || lowered.starts_with("red.acl.")
        || lowered.starts_with("red.vault.");
    crate::bail_if!(
        internal,
        Query,
        "`{key}` is an engine-internal vault key and cannot be set or deleted through SET/DELETE SECRET"
    );
    Ok(())
}

fn confine_copy_from_path(path: &str) -> RedDBResult<()> {
    let Ok(root) = std::env::var("REDDB_COPY_IMPORT_ROOT") else {
        return Ok(());
    };
    let root = std::fs::canonicalize(&root)
        .map_err(|e| crate::err!(Query, "REDDB_COPY_IMPORT_ROOT `{root}` is not usable: {e}"))?;
    let resolved =
        std::fs::canonicalize(path).map_err(|e| crate::err!(Query, "COPY FROM `{path}`: {e}"))?;
    crate::bail_if!(
        !resolved.starts_with(&root) || !resolved.is_file(),
        Query,
        "COPY FROM `{path}` is outside the configured import root"
    );
    Ok(())
}

#[cfg(test)]
mod declared_model_validation_tests {
    use super::*;
    use crate::storage::no_malloc_hot_paths::measure_allocations;
    use reddb_rql::ast::KvCommand;
    fn get(collection: &str) -> QueryExpr {
        QueryExpr::KvCommand(KvCommand::Get {
            model: CollectionModel::KV,
            collection: collection.into(),
            key: "item".into(),
        })
    }
    fn rt_declared() -> RedDBRuntime {
        let rt = RedDBRuntime::mem();
        rt.exec("KV PUT declared.item = 1");
        rt
    }
    fn check(rt: &RedDBRuntime, coll: &str) -> RedDBResult<()> {
        rt.validate_model_operations_before_auth(&get(coll))
    }
    #[test]
    fn declared_model_validation_keeps_mismatches_and_observes_contract_changes() {
        let rt = rt_declared();
        check(&rt, "declared").unwrap();
        let db = rt.db();
        for (model, name) in [
            (CollectionModel::TABLE, "table"),
            (CollectionModel::Document, "document"),
        ] {
            let mut contract = db.collection_contract("declared").unwrap();
            contract.declared_model = model;
            db.save_collection_contract(contract).unwrap();
            assert_eq!(
                check(&rt, "declared").unwrap_err().to_string(),
                format!("INVALID_OPERATION: model mismatch: expected kv, got {name}")
            );
        }
    }
    #[test]
    fn declared_model_validation_preserves_legacy_inference_and_missing_collections() {
        let rt = RedDBRuntime::mem();
        let db = rt.db();
        let store = db.store();
        store.create_collection("legacy").unwrap();
        store
            .get_collection("legacy")
            .unwrap()
            .insert(UnifiedEntity::table_row(
                EntityId::new(1),
                "legacy",
                1,
                Vec::new(),
            ))
            .unwrap();
        assert!(db.collection_contract("legacy").is_none());
        assert!(check(&rt, "legacy")
            .unwrap_err()
            .to_string()
            .contains("model mismatch: expected kv, got table"));
        check(&rt, "missing").unwrap();
    }
    #[test]
    fn declared_model_validation_does_not_treat_orphan_contracts_as_collections() {
        let rt = rt_declared();
        let db = rt.db();
        let mut contract = db.collection_contract("declared").unwrap();
        contract.name = "orphan".into();
        contract.declared_model = CollectionModel::TABLE;
        db.save_collection_contract(contract).unwrap();
        assert!(db.store().get_collection("orphan").is_none());
        check(&rt, "orphan").unwrap();
    }
    #[test]
    fn declared_model_validation_allocates_nothing_with_unrelated_collections() {
        let rt = rt_declared();
        let expr = get("declared");
        for unrelated in [0, 64] {
            let store = rt.db().store();
            for index in 0..unrelated {
                store
                    .create_collection(&format!("unrelated_{index}"))
                    .unwrap();
            }
            rt.validate_model_operations_before_auth(&expr).unwrap();
            let (result, count) =
                measure_allocations(|| rt.validate_model_operations_before_auth(&expr));
            result.unwrap();
            assert_eq!(count.allocs, 0);
        }
    }
}

#[cfg(test)]
mod multibyte_sql_tests {
    use super::*;
    #[test]
    fn explain_analyze_prefix_ignores_multibyte_text_at_the_keyword_boundary() {
        for pad in 0..16 {
            for wide in ["é", "日", "😀"] {
                assert_eq!(
                    strip_explain_analyze_prefix(&format!("{}{wide}llo", "a".repeat(pad))),
                    None
                );
            }
        }
        assert_eq!(
            strip_explain_analyze_prefix("explain  analyze DELETE FROM t"),
            Some("DELETE FROM t")
        );
    }
    #[test]
    fn multibyte_sql_never_panics_execute_query() {
        let rt = RedDBRuntime::mem();
        let seeds = "|SELECT |SELECT '|EXPLAIN |EXPLAIN ANALYZE |CHECKPOINT |CHECKOUT |RESET |MERGE |CHERRY PICK |REVERT |RESOLVE CONFLICT |INSERT INTO t VALUES ('".split('|');
        let mut panicked = Vec::new();
        for seed in seeds {
            for pad in 0..16 {
                for wide in ["é", "日", "😀"] {
                    let sql = format!("{seed}{}{wide}llo", "a".repeat(pad));
                    if std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        let _ = rt.execute_query(&sql);
                    }))
                    .is_err()
                    {
                        panicked.push(sql);
                    }
                }
            }
        }
        assert!(panicked.is_empty(), "{:?}", panicked.first());
    }
}

#[cfg(test)]
mod inline_graph_tvf_tests {
    use super::*;
    fn scopes_for(sql: &str) -> HashSet<String> {
        query_expr_result_cache_scopes(&reddb_rql::parser::parse(sql).unwrap().query)
    }
    #[test]
    fn inline_tvf_cache_scopes_include_source_collections() {
        let scopes = scopes_for(
            "SELECT * FROM components(nodes => (SELECT id FROM hosts), edges => (SELECT src, dst FROM links))",
        );
        assert!(scopes.contains("hosts") && scopes.contains("links"));
    }
    #[test]
    fn graph_collection_tvf_cache_scope_is_graph_argument() {
        let scopes = scopes_for("SELECT * FROM components(g)");
        assert!(scopes.contains("g") && scopes.contains("\0any"));
    }
    #[test]
    fn universal_source_scopes_every_collection() {
        for sql in [
            "SELECT * FROM any",
            "SELECT * FROM any a JOIN t b ON a.id = b.id",
            "SELECT * FROM t WHERE id IN (SELECT id FROM any)",
        ] {
            assert!(scopes_for(sql).contains("\0any"));
        }
        assert!(scopes_for("SELECT 1").is_empty());
        assert!(scopes_for("SELECT CURRENT_TENANT()").is_empty());
    }
    #[test]
    fn abstract_degree_centrality_counts_undirected_endpoints() {
        let nodes = ["a", "b", "c"].map(str::to_string).to_vec();
        let edges = vec![
            ("a".into(), "b".into(), 1.0_f32),
            ("b".into(), "c".into(), 1.0_f32),
        ];
        assert_eq!(
            abstract_degree_centrality(&nodes, &edges),
            vec![("a".into(), 1), ("b".into(), 2), ("c".into(), 1)]
        );
    }
}

#[cfg(test)]
mod query_lifecycle_telemetry_tests {
    use super::*;
    #[test]
    fn failed_queries_do_not_enter_the_select_histogram() {
        let rt = RedDBRuntime::mem();
        rt.exec("CREATE TABLE latency_probe (id INT, n INT)");
        let count = |kind| {
            rt.query_latency_snapshot()
                .into_iter()
                .find(|h| h.kind == kind)
                .map_or(0, |h| h.count)
        };
        let (before_select, before_internal) = (count("select"), count("internal"));
        assert!(rt.execute_query("INSERT INTO").is_err());
        assert!(rt
            .execute_query_with_params("UPDATE latency_probe SET n = $2", &[Value::Integer(1)])
            .is_err());
        assert_eq!(count("select"), before_select);
        assert_eq!(count("internal"), before_internal + 2);
        rt.exec("SELECT n FROM latency_probe");
        assert_eq!(count("select"), before_select + 1);
    }
}

#[cfg(test)]
mod result_cache_execution_tests {
    use super::*;
    const QUERY: &str = "SELECT SUM(n) AS n FROM result_cache_probe";
    fn runtime_with_rows(cache_enabled: bool) -> RedDBRuntime {
        let rt = RedDBRuntime::mem();
        rt.exec("CREATE TABLE result_cache_probe (id INT, n INT)");
        rt.exec("INSERT INTO result_cache_probe (id, n) VALUES (1, 10), (2, 20), (3, 30)");
        rt.exec(&format!(
            "SET CONFIG runtime.result_cache.enabled = {cache_enabled}"
        ));
        rt
    }
    fn aggregate_value(rt: &RedDBRuntime) -> i64 {
        match rt.rows(QUERY)[0].get("n") {
            Some(Value::Integer(value)) => *value,
            other => panic!("{other:?}"),
        }
    }
    fn assert_miss_then_hit(rt: &RedDBRuntime, expected: i64) {
        reset_result_cache_miss_executions();
        let before = rt.result_cache_metrics();
        assert_eq!(aggregate_value(rt), expected);
        assert_eq!(result_cache_miss_executions(), 1);
        assert_eq!(aggregate_value(rt), expected);
        let after = rt.result_cache_metrics();
        assert_eq!(result_cache_miss_executions(), 1);
        assert_eq!((after.0 - before.0, after.1 - before.1), (1, 1));
    }
    #[test]
    fn hot_hit_bypasses_query_execution_pipeline() {
        assert_miss_then_hit(&runtime_with_rows(true), 60);
    }
    #[test]
    fn disabled_cache_executes_every_read() {
        let rt = runtime_with_rows(false);
        reset_result_cache_miss_executions();
        let before = rt.result_cache_metrics();
        assert_eq!(aggregate_value(&rt), 60);
        assert_eq!(aggregate_value(&rt), 60);
        assert_eq!(result_cache_miss_executions(), 2);
        assert_eq!(rt.result_cache_metrics(), before);
    }
    #[test]
    fn table_write_forces_one_reexecution_then_hits_again() {
        let rt = runtime_with_rows(true);
        assert_eq!(aggregate_value(&rt), 60);
        assert_eq!(aggregate_value(&rt), 60);
        rt.exec("INSERT INTO result_cache_probe (id, n) VALUES (4, 40)");
        assert_miss_then_hit(&rt, 100);
    }
}

#[cfg(test)]
mod security_gate_tests {
    use super::*;
    use crate::auth::store::AuthStore;
    use crate::auth::{AuthConfig, Role};
    struct IdentityGuard(bool);
    impl IdentityGuard {
        fn install(username: &str, role: Role) -> Self {
            set_current_auth_identity(username.to_string(), role);
            Self(false)
        }
        fn scoped(tenant: &str, username: &str, role: Role) -> Self {
            set_current_auth_principal(UserId::scoped(tenant, username), role);
            set_current_tenant(tenant.to_string());
            Self(true)
        }
    }
    impl Drop for IdentityGuard {
        fn drop(&mut self) {
            clear_current_auth_identity();
            if self.0 {
                clear_current_tenant();
            }
        }
    }
    fn runtime_with_store(username: &str, role: Role) -> (RedDBRuntime, Arc<AuthStore>) {
        let store = Arc::new(AuthStore::new(AuthConfig {
            enabled: true,
            session_ttl_secs: 60,
            require_auth: true,
            ..AuthConfig::default()
        }));
        store.create_user(username, "pw", role).unwrap();
        let rt = RedDBRuntime::mem();
        rt.set_auth_store(Arc::clone(&store));
        (rt, store)
    }
    fn scoped_acme_admin() -> (RedDBRuntime, Arc<AuthStore>, IdentityGuard) {
        let store = Arc::new(AuthStore::new(AuthConfig::strict()));
        store
            .create_user_in_tenant(Some("acme"), "admin", "pw", Role::Admin)
            .unwrap();
        let rt = RedDBRuntime::mem();
        rt.set_auth_store(Arc::clone(&store));
        (
            rt,
            store,
            IdentityGuard::scoped("acme", "admin", Role::Admin),
        )
    }
    fn assert_denied(username: &str, role: Role, sqls: &[&str], expected: &str) {
        let (rt, _) = runtime_with_store(username, role);
        let _id = IdentityGuard::install(username, role);
        for sql in sqls {
            assert!(rt.exec_err(sql).to_string().contains(expected));
        }
    }
    fn assert_write_denied(sqls: &[&str]) {
        assert_denied("bob", Role::Write, sqls, "permission denied");
    }
    #[test]
    fn tenant_credential_cannot_override_credential_scope() {
        use crate::runtime::within_clause::{FieldOverride, ScopeOverride};
        let (rt, _, _id) = scoped_acme_admin();
        rt.exec("WITHIN TENANT 'acme' SELECT 1");
        for sql in [
            "WITHIN TENANT 'globex' SELECT 1",
            "WITHIN TENANT NULL SELECT 1",
            "WITHIN TENANT 'acme' USER 'other' SELECT 1",
            "WITHIN TENANT 'acme' AS ROLE 'read' SELECT 1",
        ] {
            assert!(rt.execute_query(sql).is_err());
        }
        assert!(rt
            .execute_query_with_scope(
                "SELECT 1",
                ScopeOverride {
                    tenant: FieldOverride::Set("globex".into()),
                    ..ScopeOverride::default()
                },
            )
            .is_err());
        set_current_connection_id(44_201);
        rt.exec("BEGIN");
        assert!(rt.execute_query("SET LOCAL TENANT 'globex'").is_err());
        rt.exec("ROLLBACK");
        clear_current_connection_id();
    }
    #[test]
    fn tenant_admin_sql_user_lifecycle_is_tenant_bounded() {
        let (rt, store, _id) = scoped_acme_admin();
        rt.exec("CREATE USER acme.alice PASSWORD 'pw' ROLE read");
        for sql in [
            "CREATE USER globex.alice PASSWORD 'pw' ROLE read",
            "ALTER USER globex.alice PASSWORD 'owned'",
        ] {
            assert!(rt.execute_query(sql).is_err());
        }
        let policy = crate::auth::policies::Policy::from_json_str(
            r#"{"id":"tenant-cross-user","version":1,"statements":[{"effect":"allow","actions":["user:create","user:password:change"],"resources":["user:tenant/globex/*"]}]}"#,
        )
        .unwrap();
        store.put_policy(policy).unwrap();
        store
            .attach_policy(
                crate::auth::store::PrincipalRef::User(UserId::scoped("acme", "admin")),
                "tenant-cross-user",
            )
            .unwrap();
        assert!(rt
            .execute_query("CREATE USER globex.bob PASSWORD 'pw' ROLE read")
            .is_err());
        for user in ["alice", "bob"] {
            assert!(store.get_user(Some("globex"), user).is_none());
        }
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
            assert!(!redacted.contains("super-secret") && !redacted.contains("unterminated"));
        }
        assert_eq!(
            redact_sql_for_slow_log("SELECT password FROM accounts"),
            "SELECT password FROM accounts"
        );
        let columns = "INSERT INTO accounts (id, password) VALUES (1, $1)";
        assert_eq!(redact_sql_for_slow_log(columns), columns);
        let huge = format!(
            "INSERT INTO bench_kv KV (key, value) VALUES ('k', '{}é{}')",
            "a".repeat(2000),
            "b".repeat(520_000)
        );
        let truncated = redact_sql_for_slow_log(&huge);
        assert!(truncated.len() <= SLOW_LOG_SQL_MAX_BYTES + 48);
        assert!(truncated.ends_with(&format!("... [truncated, {} bytes]", huge.len())));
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
        let rt = RedDBRuntime::mem();
        rt.exec("CREATE KV IF NOT EXISTS kv_param_bypass");
        rt.exec("CREATE TABLE tbl_param_bypass (id INTEGER PRIMARY KEY, body TEXT)");
        rt.parameterized_query_ast("KV PUT kv_param_bypass.k1 = 'v1'")
            .unwrap();
        assert_eq!(rt.inner.query_cache.read().stats().size, 0);
        let large = format!(
            "INSERT INTO tbl_param_bypass (id, body) VALUES ($1, '{}')",
            "x".repeat(2100)
        );
        rt.exec_params(&large, &[Value::Integer(1)]);
        assert_eq!(rt.inner.query_cache.read().stats().size, 0);
        rt.parameterized_query_ast("SELECT body FROM tbl_param_bypass WHERE id = $1")
            .unwrap();
        assert_eq!(rt.inner.query_cache.read().stats().size, 1);
    }
    #[test]
    fn nested_reads_need_select_on_the_inner_table() {
        use crate::auth::privileges::{Action, GrantPrincipal, Resource};
        let (rt, store) = runtime_with_store("ro", Role::Read);
        rt.exec("CREATE TABLE gate_open (a INTEGER)");
        rt.exec("CREATE TABLE gate_closed (b INTEGER)");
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
            .unwrap();
        let _id = IdentityGuard::install("ro", Role::Read);
        rt.exec("SELECT * FROM (SELECT a FROM gate_open) s");
        for sql in [
            "SELECT * FROM (SELECT b FROM gate_closed) s",
            "SELECT a FROM gate_open WHERE a IN (SELECT b FROM gate_closed)",
        ] {
            assert!(rt.exec_err(sql).to_string().contains("permission denied"));
        }
    }
    #[test]
    fn policy_listings_are_self_or_policy_management() {
        let (rt, store) = runtime_with_store("ro", Role::Read);
        store.create_user("other", "pw", Role::Read).unwrap();
        let _id = IdentityGuard::install("ro", Role::Read);
        rt.exec("SHOW EFFECTIVE PERMISSIONS FOR ro");
        assert!(rt
            .exec_err("SHOW EFFECTIVE PERMISSIONS FOR other")
            .to_string()
            .contains("permission denied"));
    }
    #[test]
    fn secret_columns_stay_masked_for_readers_without_secret_read() {
        let (rt, store) = runtime_with_store("ro", Role::Read);
        store.create_user("root", "pw", Role::Admin).unwrap();
        store.ensure_vault_secret_key();
        rt.exec("INSERT INTO creds_gate (name, token) VALUES ('stripe', SECRET('sk_live_abc'))");
        let token_for = |user, role| {
            let _id = IdentityGuard::install(user, role);
            rt.rows("SELECT name, token FROM creds_gate")[0]
                .get("token")
                .cloned()
                .unwrap()
        };
        assert!(matches!(token_for("ro", Role::Read), Value::Secret(_)));
        assert!(matches!(token_for("root", Role::Admin), Value::Secret(_)));
    }
    #[test]
    fn store_wide_operations_need_the_admin_tier() {
        assert_write_denied(&["VACUUM", "SCRUB"]);
    }
    #[test]
    fn explain_needs_the_privilege_of_the_statement_it_plans() {
        let (rt, _) = runtime_with_store("ro", Role::Read);
        let _id = IdentityGuard::install("ro", Role::Read);
        rt.exec("EXPLAIN SELECT 1 AS one");
        assert!(rt
            .exec_err("EXPLAIN INSERT INTO gate_t (a) VALUES (1)")
            .to_string()
            .contains("permission denied"));
    }
    #[test]
    fn copy_from_a_server_path_is_admin_only() {
        assert_write_denied(&["COPY leak FROM '/etc/hostname'"]);
    }
    #[test]
    fn vcs_history_rewrites_are_admin_only() {
        assert_write_denied(&["RESET HARD TO 'deadbeef'"]);
    }
    #[test]
    fn ai_provider_config_writes_are_admin_only() {
        assert_write_denied(&[
            "SET CONFIG ai.providers.openai.tokens.default.secret_ref = 'red.secret.aes_key'",
        ]);
    }
    #[test]
    fn engine_internal_vault_keys_are_not_writable_through_set_secret() {
        assert_denied(
            "root",
            Role::Admin,
            &[
                "SET SECRET red.iam.policies = 'x'",
                "SET SECRET red.iam.attachments.users = 'x'",
                "SET SECRET red.secret.aes_key = 'x'",
            ],
            "engine-internal",
        );
    }
}
