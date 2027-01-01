use super::super::catalog_views::{translate_pg_catalog_query, MetadataQuery};
use super::super::protocol::{
    parse_bind_borrowed, ColumnDescriptor, DescribeTarget, ParseMessage, PgWireError,
    TransactionStatus,
};
use super::super::returning;
use super::super::session::{Session, SESSION};
use super::super::types::{pg_param_to_param_value, value_to_pg_wire_bytes, PgOid};
use super::dispatch::{execute_temporary, recover_failed_transaction, references_temporary_table};
use super::encode::{
    append_ask_row_description, append_bind_complete, append_close_complete,
    append_command_complete_str, append_empty_query, append_error_tx, append_no_data,
    append_parameter_description, append_parse_complete, append_row_description_descriptors,
    append_row_description_for_result, emit_insert_conflict_description_tx,
    emit_portal_execution_tx, emit_success_result_tx, fail_tx, insert_conflict_columns,
    PortalExecution, RowPortalCommand,
};
use super::rewrite::{
    infer_pg_cast_param_type_oids, is_ask_query, is_row_returning_query, locking_select,
    pg_expand_sql, pg_ident_name, pg_prepared_body, pg_scalar_select_param_index,
    rewrite_pg_parameter_casts, sets_local_tenant, PgLockingSelect,
};
use super::sqlstate::{classify_sqlstate, FAILED_TRANSACTION};
use super::transport::{
    execute_with_pg_auth_context, run_pg_blocking, transaction_status, PgAuthContext, PgTx,
};
use crate::runtime::query_request::{
    ParamValue, PreparedId, PreparedRegistry, QueryRequest, QueryRequestExecutor, MAX_REPLANS,
    NEEDS_REPLAN,
};
use crate::runtime::{OwnedQueryResult, RedDBRuntime, RuntimeQueryResult};
use crate::storage::query::unified::{UnifiedRecord, UnifiedResult};
use crate::transport::execution_admission::ExecutionPermit;
use reddb_rql::ast::QueryExpr;
use reddb_rql::modes::QueryMode;
use reddb_types::Value;
use std::collections::HashMap;
use std::ops::Range;
use std::sync::Arc;

#[derive(Debug, Clone)]
pub(super) struct PgPreparedStatement {
    pub(super) metadata: Option<MetadataQuery>,
    pub(super) plan: PgPlan,
}

#[derive(Debug, Clone)]
pub(super) struct PgPlan {
    pub(super) text: Arc<str>,
    pub(super) param_type_oids: Arc<[u32]>,
    pub(super) sql: String,
    pub(super) prepared_id: Option<PreparedId>,
    pub(super) result_columns: Option<Vec<ColumnDescriptor>>,
    pub(super) conflict_columns: Option<Arc<[ColumnDescriptor]>>,
    pub(super) ddl_epoch: u64,
}

#[derive(Debug, Clone)]
pub(super) struct PgPortal {
    pub(super) metadata: Option<MetadataQuery>,
    pub(super) plan: PgPlan,
    pub(super) params: Vec<ParamValue>,
    pub(super) row_description_sent: bool,
    pub(super) result: Option<OwnedQueryResult>,
    pub(super) row_offset: usize,
    pub(super) completed_rows: Option<RowPortalCommand>,
}

pub(super) struct PgCtx<'a> {
    pub(super) rt: &'a RedDBRuntime,
    pub(super) auth: Option<&'a PgAuthContext>,
    pub(super) reg: PreparedRegistry,
}

impl<'a> PgCtx<'a> {
    pub(super) fn new(rt: &'a RedDBRuntime, auth: Option<&'a PgAuthContext>) -> Self {
        Self {
            rt,
            auth,
            reg: PreparedRegistry::new(),
        }
    }

    #[inline]
    pub(super) fn cat(&self) -> (&'a RedDBRuntime, Option<&'a PgAuthContext>) {
        (self.rt, self.auth)
    }

    fn emit_known_plan_desc_tx(&self, tx: &mut PgTx, plan: &mut PgPlan) -> Option<bool> {
        if let Some(insert) = plan
            .prepared_id
            .and_then(|id| self.reg.insert_on_conflict_do_select(id))
        {
            plan.conflict_columns =
                emit_insert_conflict_description_tx(tx, self.rt, self.auth, &insert);
            Some(plan.conflict_columns.is_some())
        } else if let Some(cols) = &plan.result_columns {
            append_row_description_descriptors(&mut tx.write_buf, cols);
            Some(true)
        } else if is_ask_query(&plan.sql) {
            append_ask_row_description(&mut tx.write_buf);
            Some(true)
        } else {
            None
        }
    }

    fn plan_statement(
        &self,
        text: Arc<str>,
        mut param_type_oids: Vec<u32>,
    ) -> Result<PgPreparedStatement, (&'static str, String)> {
        let ddl_epoch = self.rt.ddl_epoch();
        let query = pg_prepared_body(&text).map_err(|m| ("42601", m.to_string()))?;
        let statement = crate::runtime::within_clause::inner_statement(query).unwrap_or(query);
        let (scope, query) = query.split_at(query.len() - statement.len());
        let expanded = (!references_temporary_table(query))
            .then(|| pg_expand_sql(self.rt, query))
            .flatten();
        let query = expanded.as_deref().unwrap_or(query);
        let (inferred_oids, sql) = if query.contains("::") {
            (
                infer_pg_cast_param_type_oids(query),
                rewrite_pg_parameter_casts(query),
            )
        } else {
            (Vec::new(), query.to_owned())
        };
        let sql = if scope.is_empty() {
            sql
        } else {
            format!("{scope}{sql}")
        };
        let metadata = scope
            .is_empty()
            .then(|| MetadataQuery::parse(query))
            .flatten();
        let plan = (!sql.is_empty() && metadata.is_none()).then(|| {
            let body = if sets_local_tenant(&sql) {
                "BEGIN"
            } else {
                locking_select(&sql).map_or(sql.as_str(), |lock| lock.body)
            };
            self.reg.prepare(self.rt, body)
        });
        let prepared = match plan.transpose() {
            Ok(p) => p,
            Err(err) => {
                let message = err.to_string();
                let code = if classify_sqlstate(&message) == "42P10" {
                    "42P10"
                } else {
                    "42601"
                };
                return Err((code, message));
            }
        };
        let count = metadata.map_or_else(
            || prepared.map_or(0, |q| q.parameter_count),
            MetadataQuery::arity,
        );
        if param_type_oids.len() < count {
            let fill = if metadata.is_some() {
                PgOid::Text
            } else {
                PgOid::Unknown
            }
            .as_u32();
            param_type_oids.resize(count, fill);
        }
        let unknown = PgOid::Unknown.as_u32();
        for (idx, oid) in inferred_oids {
            if let Some(slot) = param_type_oids.get_mut(idx) {
                if *slot == 0 || *slot == unknown {
                    *slot = oid;
                }
            }
        }
        let mut result_columns = metadata.and_then(MetadataQuery::describe);
        if let Some(plan) = prepared {
            execute_with_pg_auth_context(self.auth, || {
                self.reg.with_shape(plan.id, |shape| {
                    if param_type_oids
                        .iter()
                        .any(|&oid| oid == 0 || oid == unknown)
                    {
                        super::super::parameters::infer_param_oids(
                            self.rt,
                            shape,
                            &mut param_type_oids,
                        );
                    }
                    result_columns = returning::describe(self.rt, shape)
                        .or_else(|| {
                            locking_select(query)?;
                            returning::describe_table_fields(self.rt, shape)
                        })
                        .or_else(|| {
                            returning::describe_parameter_projection(shape, &param_type_oids)
                        });
                })
            });
        }
        Ok(PgPreparedStatement {
            metadata,
            plan: PgPlan {
                param_type_oids: param_type_oids.into(),
                sql,
                prepared_id: prepared.map(|q| q.id),
                result_columns,
                conflict_columns: None,
                ddl_epoch,
                text,
            },
        })
    }

    fn refresh_plan(&self, plan: &mut PgPlan) -> Result<(), (&'static str, String)> {
        if plan.prepared_id.is_none() || transaction_status() == TransactionStatus::Failed {
            return Ok(());
        }
        for _ in 0..MAX_REPLANS {
            if plan.ddl_epoch == self.rt.ddl_epoch() {
                return Ok(());
            }
            let mut fresh = self
                .plan_statement(plan.text.clone(), plan.param_type_oids.to_vec())?
                .plan;
            fresh.param_type_oids = plan.param_type_oids.clone();
            let kept = self.keep_told_columns(plan, &mut fresh);
            if kept.is_ok() && fresh.ddl_epoch == self.rt.ddl_epoch() {
                *plan = fresh;
                return Ok(());
            }
            if let Some(id) = fresh.prepared_id {
                self.reg.release(id);
            }
            if fresh.ddl_epoch == self.rt.ddl_epoch() {
                return kept;
            }
        }
        Err(("XX000", NEEDS_REPLAN.to_string()))
    }

    fn keep_told_columns(
        &self,
        old: &PgPlan,
        fresh: &mut PgPlan,
    ) -> Result<(), (&'static str, String)> {
        let Some(id) = fresh.prepared_id else {
            return Ok(());
        };
        let classify = |m: String| (classify_sqlstate(&m), m);
        let same = |a: &[ColumnDescriptor], b: &[ColumnDescriptor]| {
            a.len() == b.len()
                && a.iter()
                    .zip(b)
                    .all(|(x, y)| x.name == y.name && x.type_oid == y.type_oid)
        };
        let unchanged = if let Some(told) = &old.conflict_columns {
            let insert = self
                .reg
                .insert_on_conflict_do_select(id)
                .ok_or_else(|| ("26000", "prepared statement does not exist".to_string()))?;
            let now = insert_conflict_columns(self.rt, self.auth, &insert)
                .map_err(|e| classify(e.to_string()))?;
            fresh.conflict_columns = Some(told.clone());
            same(told, &now)
        } else if let Some(told) = &old.result_columns {
            let mut now = fresh.result_columns.take();
            let mut refused = None;
            if now.is_none() {
                execute_with_pg_auth_context(self.auth, || {
                    self.reg.with_shape(id, |shape| {
                        now = returning::describe_table_fields(self.rt, shape);
                        if now.is_none() {
                            refused = self.rt.check_query_privilege(shape).err();
                        }
                    })
                });
            }
            if let Some(message) = refused {
                return Err(classify(message));
            }
            fresh.result_columns = Some(told.clone());
            now.is_some_and(|now| same(told, &now))
        } else {
            self.reg.with_shape(id, |shape| {
                if !matches!(shape, QueryExpr::Insert(_)) {
                    fresh.result_columns = None;
                }
            });
            true
        };
        if unchanged {
            Ok(())
        } else {
            Err((
                "0A000",
                "cached plan must not change result type".to_string(),
            ))
        }
    }

    fn describe_table_fields(&self, id: PreparedId) -> Option<Vec<ColumnDescriptor>> {
        execute_with_pg_auth_context(self.auth, || {
            let mut cols = None;
            self.reg.with_shape(id, |shape| {
                cols = returning::describe_table_fields(self.rt, shape);
            });
            cols
        })
    }

    fn run_plan(
        &self,
        plan: &mut PgPlan,
        params: &[ParamValue],
        describe_only: bool,
    ) -> Result<OwnedQueryResult, (&'static str, String)> {
        let shared = plan.prepared_id;
        for _ in 0..MAX_REPLANS {
            let before = plan.prepared_id;
            self.refresh_plan(plan)?;
            if let Some(id) = before.filter(|_| before != shared && before != plan.prepared_id) {
                self.reg.release(id);
            }
            let id = plan
                .prepared_id
                .ok_or_else(|| ("26000", "prepared statement does not exist".to_string()))?;
            let sql = if describe_only {
                locking_select(&plan.sql).map_or(plan.sql.as_str(), |lock| lock.body)
            } else {
                plan.sql.as_str()
            };
            match self.execute_query_result(id, sql, params) {
                Err(m) if m.strip_prefix("query error: ").unwrap_or(&m) == NEEDS_REPLAN => {}
                Err(m) => return Err((classify_sqlstate(&m), m)),
                Ok(r) => return Ok(r),
            }
        }
        Err(("XX000", NEEDS_REPLAN.to_string()))
    }

    fn read_metadata(
        &self,
        query: MetadataQuery,
        portal: &PgPortal,
    ) -> Result<OwnedQueryResult, String> {
        crate::bail_if!(
            transaction_status() == TransactionStatus::Failed,
            FAILED_TRANSACTION.to_string()
        );
        execute_with_pg_auth_context(self.auth, || {
            own_catalog_result(
                self.rt,
                &portal.plan.sql,
                query.read(self.rt, &portal.params)?,
            )
        })
        .map_err(|e| e.to_string())
    }

    pub(super) fn execute_query_result(
        &self,
        prepared_id: PreparedId,
        sql: &str,
        params: &[ParamValue],
    ) -> Result<OwnedQueryResult, String> {
        let (rt, auth) = self.cat();
        if let Some(res) = recover_failed_transaction(rt, auth, sql) {
            return res
                .and_then(|r| rt.own_query_result(r))
                .map_err(|e| e.to_string());
        }
        if SESSION.try_with(Session::is_read_only).unwrap_or(false) {
            crate::bail_if!(
                locking_select(sql).is_some(),
                crate::RedDBError::read_only(
                    "cannot execute SELECT FOR UPDATE in a read-only session"
                )
                .to_string()
            );
            crate::runtime::query_request::check_session_read_only_sql(sql, None)
                .map_err(|e| e.to_string())?;
        }
        if let Some(res) = execute_temporary(rt, auth, sql, params) {
            return res
                .and_then(|r| rt.own_query_result(r))
                .map_err(|e| e.to_string());
        }
        if sets_local_tenant(sql) {
            let _log = SESSION.try_with(Session::enter_log).ok();
            return execute_with_pg_auth_context(auth, || {
                rt.execute_query(sql).and_then(|r| rt.own_query_result(r))
            })
            .map_err(|e| e.to_string());
        }
        if matches!(params.len(), 1 | 3)
            && !rt.has_cluster_coordinator()
            && sql
                .trim_start()
                .get(..6)
                .is_some_and(|p| p.eq_ignore_ascii_case("select"))
            && transaction_status() != TransactionStatus::Failed
            && locking_select(sql).is_none()
            && pg_scalar_select_param_index(sql).is_none()
            && self.reg.ddl_epoch(prepared_id) == Some(rt.ddl_epoch())
        {
            let fast = run_pg_blocking(auth, || {
                let res = if params.len() == 1 {
                    let v = Value::from(params[0].clone());
                    rt.try_fast_param_indexed_lookup(sql, std::slice::from_ref(&v))
                } else {
                    let vs = [
                        Value::from(params[0].clone()),
                        Value::from(params[1].clone()),
                        Value::from(params[2].clone()),
                    ];
                    rt.try_fast_param_range_limit_lookup(sql, &vs)
                };
                res.map(|r| r.and_then(|r| rt.own_query_result(r)))
            });
            if let Some(res) = fast {
                return res.map_err(|e| e.to_string());
            }
        }
        let executor = QueryRequestExecutor::new(rt, &self.reg);
        let bound = executor
            .bind(QueryRequest::prepared(prepared_id, params.to_vec()).pinned())
            .map_err(|e| e.to_string())?;
        if let Some(lock) = locking_select(sql) {
            let expr = bound.prepared_expr().ok_or("missing locking query plan")?;
            return run_pg_blocking(auth, || {
                exec_locking_select(rt, expr, &lock).and_then(|r| rt.own_query_result(r))
            })
            .map_err(|e| e.to_string());
        }
        if pg_scalar_select_param_index(sql).is_some() {
            let values: Vec<_> = params.iter().cloned().map(Value::from).collect();
            if let Some(res) = try_execute_pg_scalar_select(sql, &values) {
                return rt.own_query_result(res).map_err(|e| e.to_string());
            }
        }
        if params.is_empty() {
            let cat = execute_with_pg_auth_context(auth, || translate_pg_catalog_query(rt, sql));
            return match cat {
                Ok(Some(res)) => own_catalog_result(rt, sql, res).map_err(|e| e.to_string()),
                Ok(None) => run_pg_blocking(auth, || {
                    if matches!(
                        bound.prepared_expr(),
                        Some(
                            QueryExpr::Function(_)
                                | QueryExpr::Table(_)
                                | QueryExpr::Graph(_)
                                | QueryExpr::Path(_)
                                | QueryExpr::Join(_)
                                | QueryExpr::Vector(_)
                                | QueryExpr::Hybrid(_)
                                | QueryExpr::Insert(_)
                                | QueryExpr::Update(_)
                                | QueryExpr::Delete(_)
                                | QueryExpr::QueueCommand(_)
                                | QueryExpr::KvCommand(_)
                                | QueryExpr::SearchCommand(_)
                                | QueryExpr::Ask(_)
                        )
                    ) {
                        executor.execute_bound(bound)
                    } else {
                        rt.execute_client_query_under_commit_policy(sql)
                            .and_then(|r| rt.own_query_result(r))
                    }
                })
                .map_err(|e| e.to_string()),
                Err(e) => Err(e.to_string()),
            };
        }
        run_pg_blocking(auth, || executor.execute_bound(bound)).map_err(|e| e.to_string())
    }
}

pub(super) struct PgState<'a> {
    pub(super) ctx: PgCtx<'a>,
    pub(super) stmts: HashMap<String, PgPreparedStatement>,
    pub(super) portals: HashMap<String, PgPortal>,
    bind_param_formats: Vec<i16>,
    bind_param_ranges: Vec<Option<Range<usize>>>,
    bind_result_formats: Vec<i16>,
}

impl<'a> PgState<'a> {
    pub(super) fn new(rt: &'a RedDBRuntime, auth: Option<&'a PgAuthContext>) -> Self {
        Self {
            ctx: PgCtx::new(rt, auth),
            stmts: HashMap::new(),
            portals: HashMap::new(),
            bind_param_formats: Vec::new(),
            bind_param_ranges: Vec::new(),
            bind_result_formats: Vec::new(),
        }
    }

    pub(super) fn release_unreferenced(&self, prepared_id: Option<PreparedId>) {
        let Some(id) = prepared_id else { return };
        if !self
            .stmts
            .values()
            .any(|s| s.plan.prepared_id == prepared_id)
            && !self
                .portals
                .values()
                .any(|p| p.plan.prepared_id == prepared_id)
        {
            self.ctx.reg.release(id);
        }
    }

    fn release_if_changed(&self, before: Option<PreparedId>, after: Option<PreparedId>) {
        if after != before {
            self.release_unreferenced(before);
        }
    }

    fn prepare_statement(&mut self, msg: ParseMessage) -> Result<(), (&'static str, String)> {
        if msg.statement.is_empty() && !self.stmts.is_empty() {
            let id = self.stmts.remove("").and_then(|s| s.plan.prepared_id);
            self.release_unreferenced(id);
        }
        let stmt = self
            .ctx
            .plan_statement(msg.query.into(), msg.param_type_oids)?;
        if self.stmts.contains_key(&msg.statement) {
            if let Some(id) = stmt.plan.prepared_id {
                self.ctx.reg.release(id);
            }
            return Err((
                "42P05",
                format!("prepared statement {:?} already exists", msg.statement),
            ));
        }
        self.stmts.insert(msg.statement, stmt);
        Ok(())
    }

    fn refresh_statement(&mut self, name: &str) -> Result<(), (&'static str, String)> {
        let Some(stmt) = self.stmts.get_mut(name) else {
            return Ok(());
        };
        let before = stmt.plan.prepared_id;
        self.ctx.refresh_plan(&mut stmt.plan)?;
        let after = stmt.plan.prepared_id;
        self.release_if_changed(before, after);
        Ok(())
    }

    pub(super) fn handle_parse_tx(&mut self, tx: &mut PgTx, msg: ParseMessage) -> bool {
        match self.prepare_statement(msg) {
            Ok(()) => {
                append_parse_complete(&mut tx.write_buf);
                true
            }
            Err((code, message)) => fail_tx(tx, code, &message),
        }
    }

    pub(super) fn handle_bind_payload(
        &mut self,
        tx: &mut PgTx,
        payload: &[u8],
    ) -> Result<bool, PgWireError> {
        let parsed = parse_bind_borrowed(
            payload,
            &mut self.bind_param_formats,
            &mut self.bind_param_ranges,
            &mut self.bind_result_formats,
        )?;
        let portal_name = parsed.portal;
        let stmt_name = parsed.statement;
        if portal_name.is_empty() && !self.portals.is_empty() {
            let id = self.portals.remove("").and_then(|p| p.plan.prepared_id);
            self.release_unreferenced(id);
        }
        let Some(stmt) = self.stmts.get(stmt_name) else {
            return Ok(fail_tx(tx, "26000", &missing_prepared_statement(stmt_name)));
        };
        if self.bind_param_ranges.len() != stmt.plan.param_type_oids.len() {
            return Ok(fail_tx(
                tx,
                "08P01",
                "Bind parameter count differs from prepared statement",
            ));
        }
        if !portal_name.is_empty() && self.portals.contains_key(portal_name) {
            return Ok(fail_tx(
                tx,
                "42P03",
                &format!("cursor {portal_name:?} already exists"),
            ));
        }
        if let Err((code, message)) = self.refresh_statement(stmt_name) {
            return Ok(fail_tx(tx, code, &message));
        }
        let stmt = &self.stmts[stmt_name];
        let has_binary = self.bind_result_formats.iter().any(|c| *c != 0);
        if has_binary
            && stmt
                .plan
                .prepared_id
                .and_then(|id| self.ctx.reg.insert_on_conflict_do_select(id))
                .is_some()
        {
            return Ok(fail_tx(
                tx,
                "0A000",
                "ON CONFLICT DO SELECT supports text results over PostgreSQL wire",
            ));
        }
        let mut plan = stmt.plan.clone();
        if plan.result_columns.is_none() && has_binary {
            if let Some(id) = stmt.plan.prepared_id {
                plan.result_columns = self.ctx.describe_table_fields(id);
            }
        }
        if let Some(cols) = &mut plan.result_columns {
            if let Err((code, m)) = returning::bind_formats(cols, &self.bind_result_formats) {
                return Ok(fail_tx(tx, code, m));
            }
        }
        let metadata = stmt.metadata;
        let params = match bind_pg_params_borrowed(
            stmt,
            &self.bind_param_formats,
            &self.bind_param_ranges,
            payload,
        ) {
            Ok(p) => p,
            Err(err) => return Ok(fail_tx(tx, "22023", &err)),
        };
        self.portals.insert(
            portal_name.to_owned(),
            PgPortal {
                metadata,
                plan,
                params,
                row_description_sent: false,
                result: None,
                row_offset: 0,
                completed_rows: None,
            },
        );
        append_bind_complete(&mut tx.write_buf);
        Ok(true)
    }

    pub(super) fn handle_describe_borrowed(
        &mut self,
        tx: &mut PgTx,
        target: DescribeTarget,
        name: &str,
    ) -> bool {
        match target {
            DescribeTarget::Statement => {
                if let Err((code, message)) = self.refresh_statement(name) {
                    return fail_tx(tx, code, &message);
                }
                let Some(stmt) = self.stmts.get_mut(name) else {
                    return fail_tx(tx, "26000", &missing_prepared_statement(name));
                };
                if stmt.plan.result_columns.is_none() {
                    if let Some(id) = stmt.plan.prepared_id {
                        stmt.plan.result_columns = self.ctx.describe_table_fields(id);
                    }
                }
                append_parameter_description(&mut tx.write_buf, &stmt.plan.param_type_oids);
                if let Some(ok) = self.ctx.emit_known_plan_desc_tx(tx, &mut stmt.plan) {
                    return ok;
                }
                append_no_data(&mut tx.write_buf);
            }
            DescribeTarget::Portal => {
                let Some(portal) = self.portals.get_mut(name) else {
                    return fail_tx(tx, "34000", &format!("portal {name:?} does not exist"));
                };
                if let (None, Some(result)) = (&portal.plan.result_columns, &portal.result) {
                    append_row_description_for_result(&mut tx.write_buf, self.ctx.cat(), result);
                    portal.row_description_sent = true;
                    return true;
                }
                if let Some(metadata) = portal.metadata {
                    if let Some(cols) = &portal.plan.result_columns {
                        append_row_description_descriptors(&mut tx.write_buf, cols);
                    } else {
                        let result = match self.ctx.read_metadata(metadata, portal) {
                            Ok(r) => r,
                            Err(err) => return fail_tx(tx, classify_sqlstate(&err), &err),
                        };
                        append_row_description_for_result(
                            &mut tx.write_buf,
                            self.ctx.cat(),
                            &result,
                        );
                        portal.result = Some(result);
                        portal.row_offset = 0;
                    }
                    portal.row_description_sent = true;
                    return true;
                }
                let before = portal.plan.prepared_id;
                if portal.result.is_none() {
                    if let Err((code, m)) = self.ctx.refresh_plan(&mut portal.plan) {
                        return fail_tx(tx, code, &m);
                    }
                }
                let after = portal.plan.prepared_id;
                self.release_if_changed(before, after);
                let portal = self
                    .portals
                    .get_mut(name)
                    .expect("invariant: portal was just read");
                let Some(prepared_id) = portal.plan.prepared_id else {
                    append_no_data(&mut tx.write_buf);
                    return true;
                };
                if let Some(ok) = self.ctx.emit_known_plan_desc_tx(tx, &mut portal.plan) {
                    portal.row_description_sent = ok;
                    return ok;
                }
                if is_row_returning_query(&portal.plan.sql) && {
                    let mut read = true;
                    self.ctx.reg.with_shape(prepared_id, |s| {
                        read = !matches!(
                            s,
                            QueryExpr::Insert(_) | QueryExpr::Update(_) | QueryExpr::Delete(_)
                        );
                    });
                    read
                } {
                    let result = match ExecutionPermit::with_scan_caller(tx.permit.as_mut(), || {
                        self.ctx.run_plan(&mut portal.plan, &portal.params, true)
                    }) {
                        Ok(r) => r,
                        Err((code, m)) => return fail_tx(tx, code, &m),
                    };
                    tx.clear_permit();
                    append_row_description_for_result(&mut tx.write_buf, self.ctx.cat(), &result);
                    portal.row_description_sent = true;
                    if locking_select(&portal.plan.sql).is_none() {
                        portal.result = Some(result);
                    }
                    portal.row_offset = 0;
                    let after = portal.plan.prepared_id;
                    self.release_if_changed(Some(prepared_id), after);
                } else {
                    append_no_data(&mut tx.write_buf);
                }
            }
        }
        true
    }

    pub(super) async fn handle_execute_borrowed(
        &mut self,
        tx: &mut PgTx,
        portal_name: &str,
        max_rows: u32,
    ) -> Result<bool, PgWireError> {
        let Some(portal) = self.portals.get_mut(portal_name) else {
            return Ok(fail_tx(
                tx,
                "34000",
                &format!("portal {portal_name:?} does not exist"),
            ));
        };
        if (portal.completed_rows.is_some() || portal.result.is_some())
            && transaction_status() == TransactionStatus::Failed
        {
            return Ok(fail_tx(tx, "25P02", FAILED_TRANSACTION));
        }
        if let Some(cmd) = portal.completed_rows {
            cmd.append_tag(&mut tx.write_buf, 0);
            return Ok(true);
        }
        if let Some(metadata) = portal.metadata {
            if portal.result.is_none() {
                match self.ctx.read_metadata(metadata, portal) {
                    Ok(r) => portal.result = Some(r),
                    Err(err) => return Ok(fail_tx(tx, classify_sqlstate(&err), &err)),
                }
            }
        } else {
            let Some(prepared_id) = portal.plan.prepared_id else {
                append_empty_query(&mut tx.write_buf);
                return Ok(true);
            };
            if portal.result.is_none() {
                if self.ctx.reg.ddl_epoch(prepared_id).is_none() {
                    return Ok(fail_tx(tx, "26000", "prepared statement does not exist"));
                }
                let ran = ExecutionPermit::with_scan_caller(tx.permit.as_mut(), || {
                    self.ctx.run_plan(&mut portal.plan, &portal.params, false)
                });
                tx.clear_permit();
                let after = portal.plan.prepared_id;
                let failed = match ran {
                    Ok(r) => {
                        portal.result = Some(r);
                        portal.row_offset = 0;
                        None
                    }
                    Err(e) => Some(e),
                };
                self.release_if_changed(Some(prepared_id), after);
                if let Some((code, m)) = failed {
                    return Ok(fail_tx(tx, code, &m));
                }
            }
        }
        let portal = self
            .portals
            .get_mut(portal_name)
            .expect("invariant: portal was just read");
        let result = portal.result.as_ref().expect("portal result populated");
        match emit_portal_execution_tx(
            tx,
            self.ctx.cat(),
            result,
            portal.row_description_sent,
            portal.row_offset,
            max_rows,
            portal.plan.result_columns.as_deref(),
        )
        .await
        {
            Ok(PortalExecution::Complete { rows }) => {
                portal.completed_rows = rows;
                portal.result = None;
                portal.row_offset = 0;
                portal.row_description_sent = false;
                Ok(true)
            }
            Ok(PortalExecution::Suspended { next_row_offset }) => {
                portal.row_offset = next_row_offset;
                portal.row_description_sent = true;
                Ok(true)
            }
            Err(err) => Ok(fail_tx(tx, classify_sqlstate(&err), &err)),
        }
    }

    pub(super) fn handle_close_borrowed(
        &mut self,
        tx: &mut PgTx,
        target: DescribeTarget,
        name: &str,
    ) {
        let id = match target {
            DescribeTarget::Statement => self.stmts.remove(name).and_then(|s| s.plan.prepared_id),
            DescribeTarget::Portal => self.portals.remove(name).and_then(|p| p.plan.prepared_id),
        };
        self.release_unreferenced(id);
        append_close_complete(&mut tx.write_buf);
    }

    pub(super) async fn sql_prepared_command(
        &mut self,
        tx: &mut PgTx,
        sql: &str,
        first_word: &str,
    ) -> Result<bool, PgWireError> {
        use reddb_rql::{Lexer, Token};
        let command: &'static str = if first_word.eq_ignore_ascii_case("PREPARE") {
            "PREPARE"
        } else if first_word.eq_ignore_ascii_case("EXECUTE") {
            "EXECUTE"
        } else if first_word.eq_ignore_ascii_case("DEALLOCATE") {
            "DEALLOCATE"
        } else {
            return Ok(false);
        };
        let request = (|| -> Result<_, (&'static str, String)> {
            let invalid = || ("42601", format!("invalid {command} syntax"));
            let tokens = Lexer::new(sql)
                .tokenize()
                .map_err(|e| ("42601", e.to_string()))?;
            let (_, tokens) = tokens.split_last().ok_or_else(invalid)?;
            let [_, rest @ ..] = tokens else {
                return Err(invalid());
            };
            let rest = match rest {
                [tok, rest @ ..]
                    if command == "DEALLOCATE"
                        && matches!(&tok.token, Token::Ident(w) if w.eq_ignore_ascii_case("PREPARE")) =>
                {
                    rest
                }
                _ => rest,
            };
            let [name, rest @ ..] = rest else {
                return Err(invalid());
            };
            let name = match &name.token {
                Token::All if command == "DEALLOCATE" && rest.is_empty() => {
                    for s in std::mem::take(&mut self.stmts).into_values() {
                        self.release_unreferenced(s.plan.prepared_id);
                    }
                    return Ok(None);
                }
                tok => pg_ident_name(tok).ok_or_else(invalid)?,
            };
            match command {
                "PREPARE" => {
                    let as_i = rest
                        .iter()
                        .position(|t| t.token == Token::As)
                        .ok_or_else(invalid)?;
                    let [first, ..] = &rest[as_i + 1..] else {
                        return Err(invalid());
                    };
                    let types = match &rest[..as_i] {
                        [] => Vec::new(),
                        [open, types @ .., close]
                            if open.token == Token::LParen
                                && close.token == Token::RParen
                                && !types.is_empty()
                                && types.len() % 2 == 1 =>
                        {
                            let mut oids = Vec::new();
                            for (i, tok) in types.iter().enumerate() {
                                if i % 2 == 1 {
                                    crate::bail_if!(tok.token != Token::Comma, invalid());
                                } else {
                                    let n = tok.token.to_string();
                                    let oid = super::super::parameters::declared_type_oid(&n)
                                        .ok_or_else(|| {
                                            ("42704", format!("type {n:?} does not exist"))
                                        })?;
                                    oids.push(oid);
                                }
                            }
                            oids
                        }
                        _ => return Err(invalid()),
                    };
                    self.prepare_statement(ParseMessage {
                        statement: name,
                        query: sql[first.start.offset as usize..].to_owned(),
                        param_type_oids: types,
                    })?;
                    Ok(None)
                }
                "DEALLOCATE" if rest.is_empty() => {
                    let s = self
                        .stmts
                        .remove(&name)
                        .ok_or_else(|| ("26000", missing_prepared_statement(&name)))?;
                    self.release_unreferenced(s.plan.prepared_id);
                    Ok(None)
                }
                "EXECUTE" => {
                    let s = self
                        .stmts
                        .get_mut(&name)
                        .ok_or_else(|| ("26000", missing_prepared_statement(&name)))?;
                    let params = match rest {
                        [] if s.plan.param_type_oids.is_empty() => Vec::new(),
                        [open, first, .., close]
                            if open.token == Token::LParen && close.token == Token::RParen =>
                        {
                            sql_execute_params(
                                self.ctx.rt,
                                self.ctx.auth,
                                &sql[first.start.offset as usize..close.start.offset as usize],
                                &s.plan.param_type_oids,
                            )?
                        }
                        _ => return Err(invalid()),
                    };
                    let id = s.plan.prepared_id.ok_or_else(|| {
                        ("0A000", "EXECUTE requires a native SQL statement".into())
                    })?;
                    let res = ExecutionPermit::with_scan_caller(tx.permit.as_mut(), || {
                        self.ctx.run_plan(&mut s.plan, &params, false)
                    });
                    tx.clear_permit();
                    let after = s.plan.prepared_id;
                    self.release_if_changed(Some(id), after);
                    res.map(Some)
                }
                _ => Err(invalid()),
            }
        })();
        match request {
            Ok(Some(r)) => emit_success_result_tx(tx, self.ctx.cat(), &r).await?,
            Ok(None) => append_command_complete_str(&mut tx.write_buf, command),
            Err((code, message)) => append_error_tx(tx, code, &message),
        }
        Ok(true)
    }
}

pub(super) fn own_catalog_result(
    rt: &RedDBRuntime,
    sql: &str,
    result: UnifiedResult,
) -> crate::RedDBResult<OwnedQueryResult> {
    rt.own_query_result(catalog_query_result(sql, result))
}

pub(super) fn catalog_query_result(sql: &str, result: UnifiedResult) -> RuntimeQueryResult {
    RuntimeQueryResult::select(
        sql.to_string(),
        QueryMode::Sql,
        "select",
        "pg-catalog",
        result,
    )
}

pub(super) fn exec_locking_select(
    runtime: &RedDBRuntime,
    expr: &QueryExpr,
    lock: &PgLockingSelect<'_>,
) -> crate::RedDBResult<RuntimeQueryResult> {
    runtime
        .select_for_update(expr, lock.relation.as_deref(), lock.nowait)
        .map(|mut result| {
            result.query = lock.body.to_string();
            result
        })
}

fn missing_prepared_statement(name: &str) -> String {
    if name.is_empty() {
        "unnamed prepared statement does not exist".to_owned()
    } else {
        format!("prepared statement {name:?} does not exist")
    }
}

fn bind_pg_params_borrowed(
    stmt: &PgPreparedStatement,
    param_format_codes: &[i16],
    param_ranges: &[Option<Range<usize>>],
    payload: &[u8],
) -> Result<Vec<ParamValue>, String> {
    crate::bail_if!(
        !matches!(param_format_codes.len(), 0 | 1)
            && param_format_codes.len() != param_ranges.len(),
        "Bind format count must be 0, 1, or match parameter count".to_string()
    );
    param_ranges
        .iter()
        .enumerate()
        .map(|(idx, range)| {
            let oid = stmt
                .plan
                .param_type_oids
                .get(idx)
                .copied()
                .unwrap_or(PgOid::Unknown.as_u32());
            let format_code = match param_format_codes {
                [] => 0,
                [format] => *format,
                formats => formats[idx],
            };
            pg_param_to_param_value(
                oid,
                format_code,
                range.as_ref().map(|r| &payload[r.clone()]),
            )
        })
        .collect()
}

fn try_execute_pg_scalar_select(sql: &str, params: &[Value]) -> Option<RuntimeQueryResult> {
    let index = pg_scalar_select_param_index(sql)?;
    let value = params.get(index)?.clone();
    let mut result = UnifiedResult::with_columns(vec!["?column?".to_string()]);
    let mut record = UnifiedRecord::new();
    record.set("?column?", value);
    result.push(record);
    Some(RuntimeQueryResult::select(
        sql.to_string(),
        QueryMode::Sql,
        "select",
        "pg-wire",
        result,
    ))
}

fn sql_execute_params(
    runtime: &RedDBRuntime,
    auth: Option<&PgAuthContext>,
    expressions: &str,
    oids: &[u32],
) -> Result<Vec<ParamValue>, (&'static str, String)> {
    use reddb_rql::ast::SelectItem;
    let expression = reddb_rql::modes::parse_multi(&format!("SELECT {expressions}"))
        .map_err(|error| ("42601", error.to_string()))?;
    let QueryExpr::Table(mut query) = expression else {
        return Err(("42601", "EXECUTE requires scalar arguments".into()));
    };
    crate::bail_if!(
        !crate::runtime::query_exec::table_query_is_storage_free(&query)
            || query.select_items.len() != oids.len()
            || query.where_expr.is_some()
            || query.limit.is_some()
            || query.offset.is_some(),
        (
            "42601",
            "EXECUTE arguments must match the prepared parameters".into(),
        )
    );
    let labels: Vec<_> = (0..oids.len())
        .map(|index| format!("arg_{index}"))
        .collect();
    for (item, label) in query.select_items.iter_mut().zip(&labels) {
        let SelectItem::Expr { alias, .. } = item else {
            return Err(("42601", "EXECUTE requires scalar arguments".into()));
        };
        *alias = Some(label.clone());
    }
    let result = run_pg_blocking(auth, || runtime.execute_query_expr(QueryExpr::Table(query)))
        .map_err(|err| {
            let message = err.to_string();
            (classify_sqlstate(&message), message)
        })?;
    let [row] = result.result.records.as_slice() else {
        return Err(("22023", "EXECUTE arguments must produce one row".into()));
    };
    labels
        .iter()
        .zip(oids)
        .map(|(label, oid)| {
            let bytes = row.get(label).and_then(value_to_pg_wire_bytes);
            pg_param_to_param_value(*oid, 0, bytes.as_deref()).map_err(|message| ("22023", message))
        })
        .collect()
}

#[cfg(test)]
pub(super) fn bind_pg_params(
    stmt: &PgPreparedStatement,
    msg: &super::super::protocol::BindMessage,
) -> Result<Vec<ParamValue>, String> {
    crate::bail_if!(
        !matches!(msg.param_format_codes.len(), 0 | 1)
            && msg.param_format_codes.len() != msg.params.len(),
        "Bind format count must be 0, 1, or match parameter count".to_string()
    );
    msg.params
        .iter()
        .enumerate()
        .map(|(idx, param)| {
            let oid = stmt
                .plan
                .param_type_oids
                .get(idx)
                .copied()
                .unwrap_or(PgOid::Unknown.as_u32());
            let format_code = match msg.param_format_codes.as_slice() {
                [] => 0,
                [format] => *format,
                formats => formats[idx],
            };
            pg_param_to_param_value(oid, format_code, param.as_deref())
        })
        .collect()
}

#[cfg(test)]
pub(super) struct ExecutionResponseWriter<S> {
    pub(super) inner: S,
    pub(super) permit: Option<ExecutionPermit>,
}

#[cfg(test)]
impl<S> ExecutionResponseWriter<S> {
    pub(super) fn new(inner: S, permit: Option<ExecutionPermit>) -> Self {
        Self { inner, permit }
    }
}

#[cfg(test)]
impl<S: tokio::io::AsyncWrite + Unpin> tokio::io::AsyncWrite for ExecutionResponseWriter<S> {
    fn poll_write(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<Result<usize, std::io::Error>> {
        drop(self.permit.take());
        std::pin::Pin::new(&mut self.inner).poll_write(cx, buf)
    }
    fn poll_flush(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), std::io::Error>> {
        drop(self.permit.take());
        std::pin::Pin::new(&mut self.inner).poll_flush(cx)
    }
    fn poll_shutdown(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), std::io::Error>> {
        drop(self.permit.take());
        std::pin::Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

#[cfg(test)]
impl PgState<'_> {
    pub(super) async fn handle_parse<S: tokio::io::AsyncWrite + Unpin>(
        &mut self,
        stream: &mut S,
        msg: ParseMessage,
    ) -> Result<bool, PgWireError> {
        use tokio::io::AsyncWriteExt;
        let mut buf = Vec::new();
        let ok = match self.prepare_statement(msg) {
            Ok(()) => {
                append_parse_complete(&mut buf);
                true
            }
            Err((code, message)) => {
                super::encode::append_error_parts(&mut buf, "ERROR", code, &message);
                false
            }
        };
        stream.write_all(&buf).await?;
        Ok(ok)
    }

    pub(super) async fn handle_bind<S: tokio::io::AsyncWrite + Unpin>(
        &mut self,
        stream: &mut S,
        msg: super::super::protocol::BindMessage,
    ) -> Result<bool, PgWireError> {
        use tokio::io::AsyncWriteExt;
        let mut payload = Vec::new();
        payload.extend_from_slice(msg.portal.as_bytes());
        payload.push(0);
        payload.extend_from_slice(msg.statement.as_bytes());
        payload.push(0);
        payload.extend_from_slice(&(msg.param_format_codes.len() as i16).to_be_bytes());
        for c in &msg.param_format_codes {
            payload.extend_from_slice(&c.to_be_bytes());
        }
        payload.extend_from_slice(&(msg.params.len() as i16).to_be_bytes());
        for p in &msg.params {
            match p {
                None => payload.extend_from_slice(&(-1i32).to_be_bytes()),
                Some(b) => {
                    payload.extend_from_slice(&(b.len() as i32).to_be_bytes());
                    payload.extend_from_slice(b);
                }
            }
        }
        payload.extend_from_slice(&(msg.result_format_codes.len() as i16).to_be_bytes());
        for c in &msg.result_format_codes {
            payload.extend_from_slice(&c.to_be_bytes());
        }
        let (sink, _rx) = tokio::io::duplex(4096);
        let mut tx = PgTx::new_for_test(sink);
        let ok = self.handle_bind_payload(&mut tx, &payload)?;
        stream.write_all(&tx.write_buf).await?;
        Ok(ok)
    }

    pub(super) async fn handle_execute<S: tokio::io::AsyncWrite + Unpin>(
        &mut self,
        stream: &mut ExecutionResponseWriter<S>,
        msg: super::super::protocol::ExecuteMessage,
    ) -> Result<bool, PgWireError> {
        let (sink, mut rx) = tokio::io::duplex(1024 * 1024);
        let mut tx = PgTx::new_for_test(sink);
        tx.set_permit(stream.permit.take());
        let ok = self
            .handle_execute_borrowed(&mut tx, &msg.portal, msg.max_rows)
            .await?;
        tx.flush_buf().await?;
        drop(tx);
        tokio::io::copy(&mut rx, &mut stream.inner).await?;
        Ok(ok)
    }
}
