use super::super::catalog_views::{translate_pg_catalog_query, MetadataQuery};
use super::super::protocol::{
    parse_close_borrowed, parse_describe_borrowed, parse_execute_borrowed, parse_parse_message,
    parse_query_str, PgWireError, TransactionStatus,
};
use super::super::session::{Session, SESSION};
use super::encode::{
    append_command_complete_str, append_empty_query, append_error_tx, append_ready,
    append_result_command_complete, emit_query_outcome_tx, emit_result_frames_tx,
    emit_success_result_tx, result_returns_rows,
};
use super::extended::{catalog_query_result, exec_locking_select, PgState};
use super::rewrite::{
    first_sql_word, is_pg_copy_from, is_pg_publication_ddl, locking_select,
    pg_expand_select_wildcards, pg_expand_sql, pg_insert_columns, pg_query_body,
    pg_query_statements, pg_session_compat_command_tag,
};
use super::sqlstate::{classify_sqlstate, FAILED_TRANSACTION};
use super::transport::{
    account_ended, acquire_pg_execution, acquire_pg_transaction, execute_with_pg_auth_context,
    is_ro, refuse_ended_account, run_pg_blocking, transaction_status, PgAuthContext, PgConn,
    PgStream, PgTx,
};
use crate::runtime::query_request::ParamValue;
use crate::runtime::{OwnedQueryResult, RedDBRuntime, RuntimeQueryResult};
use crate::transport::execution_admission::{ExecutionPermit, TransactionPermit};
use reddb_rql::ast::QueryExpr;
use reddb_types::Value;
use std::ops::Range;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};

const RO_WRITE_REJECTED: &str =
    "read-only violation: session is in read-only mode; write statement rejected";

#[inline]
fn tag_requires_execution(tag: u8) -> bool {
    matches!(tag, b'Q' | b'P' | b'D' | b'E')
}

fn reject_tag(tx: &mut PgTx, tag: u8, code: &str, message: &str, discard_until_sync: &mut bool) {
    append_error_tx(tx, code, message);
    if tag == b'Q' {
        append_ready(&mut tx.write_buf, transaction_status());
    } else {
        *discard_until_sync = true;
    }
}

pub(super) async fn run_commands(
    stream: PgStream,
    runtime: Arc<RedDBRuntime>,
    auth_context: Option<PgAuthContext>,
    logical_db: Option<&str>,
) -> Result<(), PgWireError> {
    let mut conn = PgConn::new(stream);
    let mut state = PgState::new(&runtime, auth_context.as_ref());
    let mut discard_until_sync = false;
    let mut snapshot = super::super::replication::SyncSnapshot::default();
    let notification_signal = SESSION.with(Session::notification_signal);
    let mut account = auth_context.as_ref().map(|c| c.lease.account());
    let caller = auth_context.as_ref().map_or_else(
        || crate::runtime::quota_bucket::ANONYMOUS_CALLER.to_string(),
        |c| crate::runtime::quota_bucket::user_caller(c.tenant.as_deref(), &c.username),
    );
    let mut active_txn_permit: Option<TransactionPermit> = None;
    let mut tx_status = transaction_status();

    loop {
        if tx_status == TransactionStatus::Idle && !discard_until_sync {
            super::super::sql_session::send_notifications(&mut conn.tx).await?;
            if !conn.rx.has_buffered() {
                conn.tx.flush().await?;
                conn.rx.compact_if_empty();
                tokio::select! {
                    read = conn.fill_read_buf() => {
                        if read? == 0 {
                            return Ok(());
                        }
                    }
                    _ = notification_signal.notified() => continue,
                    () = account_ended(&mut account) => {
                        return refuse_ended_account(&mut conn.tx).await;
                    }
                }
            } else {
                conn.tx.flush_if_large().await?;
            }
        } else if !conn.rx.has_buffered() {
            conn.tx.flush().await?;
            conn.rx.compact_if_empty();
            tokio::select! {
                biased;
                read = conn.fill_read_buf() => {
                    if read? == 0 {
                        return Ok(());
                    }
                }
                () = account_ended(&mut account) => {
                    return refuse_ended_account(&mut conn.tx).await;
                }
            }
        } else {
            conn.tx.flush_if_large().await?;
        }

        let (tag, payload_range) = tokio::select! {
            biased;
            frame = conn.read_frame_span() => match frame {
                Ok(Some(f)) => f,
                Ok(None) | Err(PgWireError::Eof) => return Ok(()),
                Err(e) => return Err(e),
            },
            () = account_ended(&mut account) => {
                return refuse_ended_account(&mut conn.tx).await;
            }
        };

        if account.as_mut().is_some_and(|a| a.ended()) {
            return refuse_ended_account(&mut conn.tx).await;
        }
        if discard_until_sync && !matches!(tag, b'S' | b'X') {
            continue;
        }
        if logical_db.is_some() && matches!(tag, b'P' | b'B' | b'D' | b'E' | b'C') {
            append_error_tx(
                &mut conn.tx,
                "08P01",
                "extended query protocol not supported in a replication connection",
            );
            discard_until_sync = true;
            continue;
        }

        // Pre-validate borrowed frame header for quota and fast classification.
        let mut counts_quota = false;
        let mut fast_exec = false;
        if tag == b'Q' {
            let sql = parse_query_str(conn.rx.slice(payload_range.clone()))?;
            counts_quota = !crate::runtime::quota_bucket::ends_transaction(sql);
            fast_exec = crate::server::is_trivial_scalar_sql(sql);
        } else if tag == b'E' {
            let (portal_name, _) = parse_execute_borrowed(conn.rx.slice(payload_range.clone()))?;
            counts_quota = state.portals.get(portal_name).is_none_or(|portal| {
                portal.result.is_none()
                    && portal.completed_rows.is_none()
                    && !crate::runtime::quota_bucket::ends_transaction(&portal.plan.text)
            });
        }

        if counts_quota {
            if let Err(m) = runtime.quota_bucket().admit(&caller) {
                reject_tag(&mut conn.tx, tag, "53400", &m, &mut discard_until_sync);
                tx_status = transaction_status();
                continue;
            }
        }

        let mut stmt_txn_permit = if tag_requires_execution(tag) && active_txn_permit.is_none() {
            match acquire_pg_transaction(&runtime).await {
                Ok(p) => p,
                Err(m) => {
                    reject_tag(&mut conn.tx, tag, "53000", m, &mut discard_until_sync);
                    tx_status = transaction_status();
                    continue;
                }
            }
        } else {
            None
        };

        let mut execution_permit = if tag_requires_execution(tag) {
            match acquire_pg_execution(&runtime, fast_exec).await {
                Ok(p) => Some(p),
                Err(m) => {
                    reject_tag(&mut conn.tx, tag, "53000", m, &mut discard_until_sync);
                    tx_status = transaction_status();
                    continue;
                }
            }
        } else {
            None
        };

        match tag {
            b'Q' => {
                if !state.stmts.is_empty() {
                    let id = state.stmts.remove("").and_then(|s| s.plan.prepared_id);
                    state.release_unreferenced(id);
                }
                if !state.portals.is_empty() {
                    let id = state.portals.remove("").and_then(|p| p.plan.prepared_id);
                    state.release_unreferenced(id);
                }
                let is_start_repl = logical_db.is_some()
                    && parse_query_str(conn.rx.slice(payload_range.clone()))?
                        .split_ascii_whitespace()
                        .next()
                        .is_some_and(|s| s.eq_ignore_ascii_case("START_REPLICATION"));
                if is_start_repl {
                    let db = logical_db.expect("invariant: checked logical_db.is_some()");
                    let sql = parse_query_str(conn.rx.slice(payload_range))?.to_owned();
                    drop(execution_permit.take());
                    drop(stmt_txn_permit.take());
                    active_txn_permit = None;
                    if tx_status != TransactionStatus::Idle {
                        append_error_tx(
                            &mut conn.tx,
                            "25001",
                            "START_REPLICATION cannot run inside a transaction block",
                        );
                        append_ready(&mut conn.tx.write_buf, tx_status);
                        continue;
                    }
                    conn.tx.flush().await?;
                    tokio::select! {
                        streamed = super::super::replication::output::start(
                            &mut conn, &runtime, auth_context.as_ref(), db, &sql,
                        ) => streamed?,
                        () = account_ended(&mut account) => return Ok(()),
                    }
                    tx_status = transaction_status();
                    append_ready(&mut conn.tx.write_buf, tx_status);
                    continue;
                }
                conn.tx.set_permit(execution_permit.take());
                let outcome = handle_simple_query(
                    &mut state,
                    &mut conn,
                    logical_db,
                    &mut snapshot,
                    payload_range,
                )
                .await;
                conn.tx.clear_permit();
                tx_status = outcome?;
            }
            b'P' => {
                let msg = parse_parse_message(conn.rx.slice(payload_range))?;
                conn.tx.set_permit(execution_permit.take());
                let ok = state.handle_parse_tx(&mut conn.tx, msg);
                conn.tx.clear_permit();
                discard_until_sync = !ok;
                tx_status = transaction_status();
            }
            b'B' => {
                let ok = state.handle_bind_payload(&mut conn.tx, conn.rx.slice(payload_range))?;
                discard_until_sync = !ok;
                tx_status = transaction_status();
            }
            b'D' => {
                let (target, name) = parse_describe_borrowed(conn.rx.slice(payload_range))?;
                conn.tx.set_permit(execution_permit.take());
                let ok = state.handle_describe_borrowed(&mut conn.tx, target, name);
                conn.tx.clear_permit();
                discard_until_sync = !ok;
                tx_status = transaction_status();
            }
            b'E' => {
                let (portal, max_rows) = parse_execute_borrowed(conn.rx.slice(payload_range))?;
                conn.tx.set_permit(execution_permit.take());
                let outcome = state
                    .handle_execute_borrowed(&mut conn.tx, portal, max_rows)
                    .await;
                conn.tx.clear_permit();
                discard_until_sync = !outcome?;
                tx_status = transaction_status();
                if tx_status == TransactionStatus::Idle {
                    super::super::sql_session::clear_cursors();
                }
            }
            b'C' => {
                let (target, name) = parse_close_borrowed(conn.rx.slice(payload_range))?;
                state.handle_close_borrowed(&mut conn.tx, target, name);
            }
            b'X' => {
                let _ = conn.tx.flush().await;
                return Ok(());
            }
            b'H' => {
                conn.tx.flush().await?;
                continue;
            }
            b'S' => {
                discard_until_sync = false;
                tx_status = transaction_status();
                if tx_status == TransactionStatus::Idle && !state.portals.is_empty() {
                    let drained: Vec<_> = state
                        .portals
                        .drain()
                        .map(|(_, p)| p.plan.prepared_id)
                        .collect();
                    for id in drained {
                        state.release_unreferenced(id);
                    }
                }
                append_ready(&mut conn.tx.write_buf, tx_status);
            }
            b'p' => continue,
            other => {
                if other == b'c' && !conn.rx.slice(payload_range).is_empty() {
                    return Err(PgWireError::Protocol(
                        "CopyDone message must have an empty payload".into(),
                    ));
                }
                let msg = match other {
                    b'c' => "unsupported frame CopyDone".to_string(),
                    b'f' => "unsupported frame CopyFail".to_string(),
                    b'd' => "unsupported frame CopyData".to_string(),
                    tag => format!("unsupported frame tag 0x{tag:02x}"),
                };
                append_error_tx(&mut conn.tx, "0A000", &msg);
                tx_status = transaction_status();
                append_ready(&mut conn.tx.write_buf, tx_status);
            }
        }

        if tx_status != TransactionStatus::Idle {
            if active_txn_permit.is_none() {
                active_txn_permit = stmt_txn_permit;
            }
        } else {
            active_txn_permit = None;
            drop(stmt_txn_permit);
        }
    }
}

async fn handle_simple_query(
    state: &mut PgState<'_>,
    conn: &mut PgConn,
    logical_db: Option<&str>,
    snapshot: &mut super::super::replication::SyncSnapshot,
    payload_range: Range<usize>,
) -> Result<TransactionStatus, PgWireError> {
    let raw_sql = parse_query_str(conn.rx.slice(payload_range.clone()))?;
    let trimmed = raw_sql.trim_end().trim_end_matches(';').trim_end();

    // Fast path: 99.99% of simple queries contain a single statement without interior ';'.
    if !trimmed.contains(';') {
        let needs_copy_io = pg_query_body(trimmed)
            .is_ok_and(|body| first_sql_word(body).eq_ignore_ascii_case("COPY"));
        if needs_copy_io {
            let owned = trimmed.to_owned();
            handle_simple_statement_conn(state, conn, logical_db, snapshot, &owned).await?;
        } else {
            handle_simple_statement_tx(state, &mut conn.tx, logical_db, snapshot, trimmed).await?;
        }
        let status = transaction_status();
        if status == TransactionStatus::Idle {
            super::super::sql_session::clear_cursors();
            super::super::sql_session::send_notifications(&mut conn.tx).await?;
        }
        append_ready(&mut conn.tx.write_buf, status);
        return Ok(status);
    }

    // Multi-statement simple query path: clone once so we can freely use `&mut conn`.
    let owned = trimmed.to_owned();
    let statements = pg_query_statements(&owned);
    let multi = statements.len() > 1;
    let mut implicit = false;
    let (rt, auth) = state.ctx.cat();
    let control = move |s| run_pg_blocking(auth, || rt.execute_client_query_under_commit_policy(s));
    for statement in statements {
        let body = pg_query_body(statement).unwrap_or(statement);
        let first = first_sql_word(body);
        let is_txn_ctl = first.eq_ignore_ascii_case("BEGIN")
            || first.eq_ignore_ascii_case("START")
            || first.eq_ignore_ascii_case("COMMIT")
            || first.eq_ignore_ascii_case("END")
            || first.eq_ignore_ascii_case("ROLLBACK")
            || first.eq_ignore_ascii_case("ABORT");
        if multi && transaction_status() == TransactionStatus::Idle && !is_txn_ctl {
            if let Err(e) = control("BEGIN") {
                append_error_tx(&mut conn.tx, "55000", &e.to_string());
                break;
            }
            implicit = true;
        }
        if first.eq_ignore_ascii_case("BEGIN") || first.eq_ignore_ascii_case("START") {
            implicit = false;
        }
        if first.eq_ignore_ascii_case("COPY") {
            handle_simple_statement_conn(state, conn, logical_db, snapshot, statement).await?;
        } else {
            handle_simple_statement_tx(state, &mut conn.tx, logical_db, snapshot, statement)
                .await?;
        }
        let status = transaction_status();
        if status == TransactionStatus::Failed {
            if implicit {
                let _ = control("ROLLBACK");
            }
            break;
        }
        if status == TransactionStatus::Idle {
            super::super::sql_session::clear_cursors();
            implicit = false;
        }
    }
    if implicit && transaction_status() == TransactionStatus::InTransaction {
        if let Err(e) = control("COMMIT") {
            append_error_tx(&mut conn.tx, "55000", &e.to_string());
        }
    }
    let status = transaction_status();
    if status == TransactionStatus::Idle {
        super::super::sql_session::send_notifications(&mut conn.tx).await?;
    }
    append_ready(&mut conn.tx.write_buf, status);
    Ok(status)
}

async fn handle_simple_statement_conn(
    state: &mut PgState<'_>,
    conn: &mut PgConn,
    logical_db: Option<&str>,
    snapshot: &mut super::super::replication::SyncSnapshot,
    sql: &str,
) -> Result<(), PgWireError> {
    let catalog = state.ctx.cat();
    let (rt, auth) = catalog;
    let sql = match pg_query_body(sql) {
        Ok(body) => body,
        Err(message) => {
            append_error_tx(&mut conn.tx, "42601", message);
            return Ok(());
        }
    };
    if sql.is_empty() {
        append_empty_query(&mut conn.tx.write_buf);
        return Ok(());
    }
    if let Some(result) = recover_failed_transaction(rt, auth, sql) {
        return emit_query_outcome_tx(&mut conn.tx, catalog, result).await;
    }
    if is_ro()
        && references_temporary_table(sql)
        && crate::runtime::query_request::check_session_read_only_sql(sql, None).is_err()
    {
        append_error_tx(&mut conn.tx, "25006", RO_WRITE_REJECTED);
        return Ok(());
    }
    if let Some(result) = execute_temporary(rt, auth, sql, &[]) {
        let checked = result.and_then(|r| wrap_query_output(rt, r));
        return emit_query_output_tx(&mut conn.tx, catalog, checked).await;
    }
    if let Some(db) = logical_db {
        if transaction_status() == TransactionStatus::Idle {
            *snapshot = Default::default();
        }
        if super::super::replication::command(&mut conn.tx, rt, auth, db, snapshot, sql).await? {
            return Ok(());
        }
    }
    if is_ro() && is_pg_copy_from(sql) {
        append_error_tx(
            &mut conn.tx,
            "25006",
            "read-only violation: cannot execute COPY FROM in a read-only session",
        );
        return Ok(());
    }
    if super::super::copy_csv::handle(conn, rt, auth, sql).await? {
        return Ok(());
    }
    handle_simple_statement_tx(state, &mut conn.tx, logical_db, snapshot, sql).await
}

async fn handle_simple_statement_tx(
    state: &mut PgState<'_>,
    tx: &mut PgTx,
    logical_db: Option<&str>,
    snapshot: &mut super::super::replication::SyncSnapshot,
    sql: &str,
) -> Result<(), PgWireError> {
    let catalog = state.ctx.cat();
    let (rt, auth) = catalog;
    let sql = match pg_query_body(sql) {
        Ok(body) => body,
        Err(message) => {
            append_error_tx(tx, "42601", message);
            return Ok(());
        }
    };
    if sql.is_empty() {
        append_empty_query(&mut tx.write_buf);
        return Ok(());
    }
    let first_word = first_sql_word(sql);
    let is_insert = first_word.eq_ignore_ascii_case("INSERT");
    let is_plain_dml = is_insert
        || first_word.eq_ignore_ascii_case("UPDATE")
        || first_word.eq_ignore_ascii_case("DELETE");

    if let Some(result) = recover_failed_transaction(rt, auth, sql) {
        return emit_query_outcome_tx(tx, catalog, result).await;
    }
    if is_ro()
        && (is_plain_dml
            || (first_word.eq_ignore_ascii_case("CREATE")
                && crate::runtime::temporary_tables::TemporaryTables::may_create(sql))
            || (references_temporary_table(sql)
                && crate::runtime::query_request::check_session_read_only_sql(sql, None).is_err()))
    {
        append_error_tx(tx, "25006", RO_WRITE_REJECTED);
        return Ok(());
    }
    if let Some(result) = execute_temporary(rt, auth, sql, &[]) {
        let checked = result.and_then(|r| wrap_query_output(rt, r));
        return emit_query_output_tx(tx, catalog, checked).await;
    }

    // Fast path 1: Plain DML (INSERT / UPDATE / DELETE) on ordinary connections.
    if is_plain_dml && logical_db.is_none() {
        let expanded = is_insert.then(|| pg_insert_columns(rt, sql)).flatten();
        let sql = expanded.as_deref().unwrap_or(sql);
        let result = run_pg_blocking(auth, || rt.execute_client_query_under_commit_policy(sql));
        tx.clear_permit();
        return match result {
            Ok(res) if !result_returns_rows(&res) => {
                append_result_command_complete(&mut tx.write_buf, &res);
                Ok(())
            }
            Ok(res) => {
                let checked = wrap_query_output(rt, res);
                emit_query_output_tx(tx, catalog, checked).await
            }
            Err(error) => {
                append_error_tx(
                    tx,
                    classify_sqlstate(&error.to_string()),
                    &crate::api::client_facing_message(&error),
                );
                Ok(())
            }
        };
    }

    // Fast path 2: Non-replication SELECT / WITH / ASK / SEARCH / VECTOR / HYBRID.
    let is_select = first_word.eq_ignore_ascii_case("SELECT");
    let is_with = first_word.eq_ignore_ascii_case("WITH");
    let is_read_query = is_select
        || is_with
        || first_word.eq_ignore_ascii_case("ASK")
        || first_word.eq_ignore_ascii_case("SEARCH")
        || first_word.eq_ignore_ascii_case("VECTOR")
        || first_word.eq_ignore_ascii_case("HYBRID");
    if is_read_query && logical_db.is_none() {
        let expanded = if is_select || is_with {
            pg_expand_select_wildcards(rt, sql)
        } else {
            None
        };
        let sql = expanded.as_deref().unwrap_or(sql);
        if is_select {
            if let Some(lock) = locking_select(sql) {
                return run_locking_select_tx(tx, catalog, &lock).await;
            }
        }
        if is_select || is_with {
            let catalog_res =
                execute_with_pg_auth_context(auth, || match MetadataQuery::parse(sql) {
                    Some(query) if query.arity() == 0 => query.read(rt, &[]).map(Some),
                    _ => translate_pg_catalog_query(rt, sql),
                });
            match catalog_res {
                Ok(Some(res)) => {
                    tx.clear_permit();
                    let checked = wrap_query_output(rt, catalog_query_result(sql, res));
                    return emit_query_output_tx(tx, catalog, checked).await;
                }
                Err(err) => {
                    tx.clear_permit();
                    return emit_query_output_tx(tx, catalog, Err(err)).await;
                }
                Ok(None) => {}
            }
        }
        let query_result = ExecutionPermit::with_scan_caller(tx.permit.as_mut(), || {
            run_pg_blocking(auth, || {
                crate::runtime::query_request::check_session_read_only_sql(sql, None)?;
                let res = rt.execute_client_query_under_commit_policy(sql)?;
                wrap_query_output(rt, res)
            })
        });
        tx.clear_permit();
        return emit_query_output_tx(tx, catalog, query_result).await;
    }

    // General path: DDL, replication commands, session settings, cursors, LISTEN/NOTIFY, PREPARE/EXECUTE, etc.
    let expanded = pg_expand_sql(rt, sql);
    let sql = expanded.as_deref().unwrap_or(sql);
    let first_word = first_sql_word(sql);

    if is_ro() && is_pg_publication_ddl(sql) {
        append_error_tx(tx, "25006", RO_WRITE_REJECTED);
        return Ok(());
    }
    if (first_word.eq_ignore_ascii_case("CREATE") || first_word.eq_ignore_ascii_case("DROP"))
        && super::super::replication::publication_ddl(tx, rt, auth, sql, transaction_status())
            .await?
    {
        return Ok(());
    }
    if let Some(db) = logical_db {
        if transaction_status() == TransactionStatus::Idle {
            *snapshot = Default::default();
        }
        if first_word.eq_ignore_ascii_case("CREATE_REPLICATION_SLOT") && is_ro() {
            append_error_tx(
                tx,
                "25006",
                "read-only violation: cannot create a replication slot in a read-only session",
            );
            return Ok(());
        }
        if first_word.eq_ignore_ascii_case("DROP_REPLICATION_SLOT")
            && (is_ro() || snapshot.read_only || rt.check_transaction_write().is_err())
        {
            append_error_tx(
                tx,
                "25006",
                "read-only violation: cannot drop a replication slot in a read-only session or transaction",
            );
            return Ok(());
        }
        if super::super::replication::command(tx, rt, auth, db, snapshot, sql).await? {
            return Ok(());
        }
    }
    if state.sql_prepared_command(tx, sql, first_word).await?
        || ((first_word.eq_ignore_ascii_case("DECLARE")
            || first_word.eq_ignore_ascii_case("FETCH")
            || first_word.eq_ignore_ascii_case("MOVE")
            || first_word.eq_ignore_ascii_case("CLOSE"))
            && super::super::sql_session::cursors(tx, rt, auth, sql).await?)
        || ((first_word.eq_ignore_ascii_case("LISTEN")
            || first_word.eq_ignore_ascii_case("NOTIFY")
            || first_word.eq_ignore_ascii_case("UNLISTEN"))
            && super::super::sql_session::notifications(tx, sql).await?)
        || ((first_word.eq_ignore_ascii_case("SET")
            || first_word.eq_ignore_ascii_case("SHOW")
            || first_word.eq_ignore_ascii_case("RESET"))
            && super::super::sql_session::settings(tx, rt, sql).await?)
    {
        return Ok(());
    }
    if first_word.eq_ignore_ascii_case("SET") {
        if let Some(tag) = pg_session_compat_command_tag(sql) {
            append_command_complete_str(&mut tx.write_buf, tag);
            return Ok(());
        }
    }
    if let Some(lock) = locking_select(sql) {
        return run_locking_select_tx(tx, catalog, &lock).await;
    }
    let catalog_res = execute_with_pg_auth_context(auth, || match MetadataQuery::parse(sql) {
        Some(query) if query.arity() == 0 => query.read(rt, &[]).map(Some),
        _ => translate_pg_catalog_query(rt, sql),
    });
    let query_result = match catalog_res {
        Ok(Some(result)) => wrap_query_output(rt, catalog_query_result(sql, result)),
        Ok(None) => ExecutionPermit::with_scan_caller(tx.permit.as_mut(), || {
            run_pg_blocking(auth, || {
                crate::runtime::query_request::check_session_read_only_sql(sql, None)?;
                let res = rt.execute_client_query_under_commit_policy(sql)?;
                wrap_query_output(rt, res)
            })
        }),
        Err(err) => Err(err),
    };
    tx.clear_permit();
    emit_query_output_tx(tx, catalog, query_result).await
}

async fn run_locking_select_tx(
    tx: &mut PgTx,
    catalog: (&RedDBRuntime, Option<&PgAuthContext>),
    lock: &super::rewrite::PgLockingSelect<'_>,
) -> Result<(), PgWireError> {
    let (rt, auth) = catalog;
    if is_ro() {
        append_error_tx(
            tx,
            "25006",
            "read-only violation: cannot execute SELECT FOR UPDATE in a read-only session",
        );
        return Ok(());
    }
    let result = run_pg_blocking(auth, || {
        reddb_rql::modes::parse_multi(lock.body)
            .map_err(|e| e.to_string())
            .and_then(|expr| {
                exec_locking_select(rt, &expr, lock)
                    .and_then(|r| wrap_query_output(rt, r))
                    .map_err(|e| e.to_string())
            })
    });
    tx.clear_permit();
    match result {
        Ok(r) => emit_success_result_tx(tx, catalog, r.as_ref()).await,
        Err(e) => {
            append_error_tx(tx, classify_sqlstate(&e), &e);
            Ok(())
        }
    }
}

// Stack-only transient wrapper; keeping `Plain` unboxed avoids heap allocation for non-row DML/DDL.
#[allow(clippy::large_enum_variant)]
enum QueryOutput {
    Plain(RuntimeQueryResult),
    Owned(OwnedQueryResult),
}

impl AsRef<RuntimeQueryResult> for QueryOutput {
    #[inline]
    fn as_ref(&self) -> &RuntimeQueryResult {
        match self {
            Self::Plain(r) => r,
            Self::Owned(r) => r,
        }
    }
}

/// Preserves shared query-result memory budget enforcement for materialized reads
/// without allocating an `Arc<ResultOwner>` wrapper for non-row DML results.
#[inline]
fn wrap_query_output(
    rt: &RedDBRuntime,
    value: RuntimeQueryResult,
) -> crate::RedDBResult<QueryOutput> {
    if !value.is_materialized_read() {
        return Ok(QueryOutput::Plain(value));
    }
    rt.own_query_result(value).map(QueryOutput::Owned)
}

async fn emit_query_output_tx(
    tx: &mut PgTx,
    catalog: (&RedDBRuntime, Option<&PgAuthContext>),
    result: crate::RedDBResult<QueryOutput>,
) -> Result<(), PgWireError> {
    match result {
        Ok(output) => emit_result_frames_tx(tx, catalog, output.as_ref(), true).await,
        Err(error) => {
            append_error_tx(
                tx,
                classify_sqlstate(&error.to_string()),
                &crate::api::client_facing_message(&error),
            );
            Ok(())
        }
    }
}

pub(super) fn references_temporary_table(sql: &str) -> bool {
    SESSION
        .try_with(|session| {
            session.temporary.get().is_some_and(|tables| {
                tables
                    .lock()
                    .expect("session temporary tables")
                    .mentions(sql)
            })
        })
        .unwrap_or(false)
}

pub(super) fn execute_temporary(
    runtime: &RedDBRuntime,
    auth_context: Option<&PgAuthContext>,
    sql: &str,
    params: &[ParamValue],
) -> Option<crate::RedDBResult<RuntimeQueryResult>> {
    use crate::runtime::temporary_tables::TemporaryTables;
    let first = first_sql_word(sql);
    let may_create = first.eq_ignore_ascii_case("CREATE") && TemporaryTables::may_create(sql);
    if !may_create && !references_temporary_table(sql) {
        return None;
    }
    SESSION
        .try_with(|session| {
            let tables = session.temporary.get_or_init(Mutex::default);
            run_pg_blocking(auth_context, || {
                let values = params.iter().cloned().map(Value::from).collect::<Vec<_>>();
                tables
                    .lock()
                    .expect("session temporary tables")
                    .try_execute(runtime, sql, &values)
            })
            .transpose()
        })
        .ok()
        .flatten()
}

pub(super) fn recover_failed_transaction(
    runtime: &RedDBRuntime,
    auth_context: Option<&PgAuthContext>,
    sql: &str,
) -> Option<Result<RuntimeQueryResult, crate::RedDBError>> {
    if transaction_status() != TransactionStatus::Failed {
        return None;
    }
    use reddb_rql::ast::TxnControl;
    let sql = match reddb_rql::modes::parse_multi(sql) {
        Ok(QueryExpr::TransactionControl(TxnControl::Commit | TxnControl::Rollback)) => "ROLLBACK",
        Ok(QueryExpr::TransactionControl(TxnControl::RollbackToSavepoint(_))) => sql,
        _ => return Some(Err(crate::RedDBError::Query(FAILED_TRANSACTION.into()))),
    };
    let result = run_pg_blocking(auth_context, || runtime.execute_client_query(sql));
    if result.is_ok() {
        SESSION.with(|session| session.failed.store(false, Ordering::Relaxed));
    }
    Some(result)
}
