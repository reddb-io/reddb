use super::super::protocol::{
    write_frame, BackendMessage, ColumnDescriptor, PgWireError, TransactionStatus,
};
use super::super::returning;
use super::super::session::SESSION;
use super::super::types::PgOid;
use super::sqlstate::classify_sqlstate;
use super::transport::{execute_with_pg_auth_context, transaction_status, PgAuthContext, PgTx};
use crate::runtime::ai::pg_wire_ask_row_encoder::AskRow;
use crate::runtime::{RedDBRuntime, RuntimeQueryResult};
use crate::storage::query::unified::{UnifiedRecord, UnifiedResult};
use crate::wire::adaptive_buf::{AdaptiveWireSendBuf, WIRE_BUF_MAX};
use reddb_rql::ast::{InsertQuery, QueryExpr};
use reddb_types::Value;
use std::borrow::Cow;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use tokio::io::AsyncWrite;

#[inline]
fn push_cstring_sanitized(buf: &mut Vec<u8>, value: &str) {
    let bytes = value.as_bytes();
    if !bytes.contains(&0) {
        buf.extend_from_slice(bytes);
    } else {
        for &b in bytes {
            if b == 0 {
                buf.extend_from_slice(&[0xEF, 0xBF, 0xBD]);
            } else {
                buf.push(b);
            }
        }
    }
    buf.push(0);
}

#[inline]
pub(super) fn append_ready(buf: &mut Vec<u8>, status: TransactionStatus) {
    buf.extend_from_slice(&[b'Z', 0, 0, 0, 5, status.as_byte()]);
}

#[inline]
pub(super) fn append_parse_complete(buf: &mut Vec<u8>) {
    buf.extend_from_slice(&[b'1', 0, 0, 0, 4]);
}

#[inline]
pub(super) fn append_bind_complete(buf: &mut Vec<u8>) {
    buf.extend_from_slice(&[b'2', 0, 0, 0, 4]);
}

#[inline]
pub(super) fn append_close_complete(buf: &mut Vec<u8>) {
    buf.extend_from_slice(&[b'3', 0, 0, 0, 4]);
}

#[inline]
pub(super) fn append_no_data(buf: &mut Vec<u8>) {
    buf.extend_from_slice(&[b'n', 0, 0, 0, 4]);
}

#[inline]
pub(super) fn append_empty_query(buf: &mut Vec<u8>) {
    buf.extend_from_slice(&[b'I', 0, 0, 0, 4]);
}

#[inline]
pub(super) fn append_portal_suspended(buf: &mut Vec<u8>) {
    buf.extend_from_slice(&[b's', 0, 0, 0, 4]);
}

#[inline]
pub(super) fn append_command_complete_str(buf: &mut Vec<u8>, tag: &str) {
    let start = buf.len();
    buf.extend_from_slice(&[b'C', 0, 0, 0, 0]);
    push_cstring_sanitized(buf, tag);
    let len = (buf.len() - start - 1) as u32;
    buf[start + 1..start + 5].copy_from_slice(&len.to_be_bytes());
}

#[inline]
pub(super) fn append_command_complete_count(buf: &mut Vec<u8>, prefix: &[u8], count: u64) {
    let mut digits = [0u8; 20];
    let num = reddb_types::numeric::format_u64(&mut digits, count);
    let payload_len = prefix.len() + num.len() + 1;
    let total_len = (payload_len + 4) as u32;
    buf.reserve(1 + total_len as usize);
    buf.push(b'C');
    buf.extend_from_slice(&total_len.to_be_bytes());
    buf.extend_from_slice(prefix);
    buf.extend_from_slice(num);
    buf.push(0);
}

#[inline]
pub(super) fn append_parameter_description(buf: &mut Vec<u8>, oids: &[u32]) {
    let payload_len = 2 + oids.len() * 4;
    let total_len = (payload_len + 4) as u32;
    buf.reserve(1 + total_len as usize);
    buf.push(b't');
    buf.extend_from_slice(&total_len.to_be_bytes());
    buf.extend_from_slice(&(oids.len() as i16).to_be_bytes());
    for &oid in oids {
        buf.extend_from_slice(&oid.to_be_bytes());
    }
}

pub(super) fn append_row_description_descriptors(buf: &mut Vec<u8>, cols: &[ColumnDescriptor]) {
    let start = buf.len();
    buf.reserve(7 + cols.len() * 32);
    buf.extend_from_slice(&[b'T', 0, 0, 0, 0]);
    buf.extend_from_slice(&(cols.len() as i16).to_be_bytes());
    for col in cols {
        push_cstring_sanitized(buf, &col.name);
        buf.extend_from_slice(&col.table_oid.to_be_bytes());
        buf.extend_from_slice(&col.column_attr.to_be_bytes());
        buf.extend_from_slice(&col.type_oid.to_be_bytes());
        buf.extend_from_slice(&col.type_size.to_be_bytes());
        buf.extend_from_slice(&col.type_mod.to_be_bytes());
        buf.extend_from_slice(&col.format.to_be_bytes());
    }
    let len = (buf.len() - start - 1) as u32;
    buf[start + 1..start + 5].copy_from_slice(&len.to_be_bytes());
}

fn append_row_description_simple<'a>(
    buf: &mut Vec<u8>,
    cols: impl ExactSizeIterator<Item = (&'a str, u32)>,
) {
    let start = buf.len();
    let count = cols.len();
    buf.reserve(7 + count * 32);
    buf.extend_from_slice(&[b'T', 0, 0, 0, 0]);
    buf.extend_from_slice(&(count as i16).to_be_bytes());
    for (name, type_oid) in cols {
        push_cstring_sanitized(buf, name);
        buf.extend_from_slice(&0u32.to_be_bytes()); // table_oid
        buf.extend_from_slice(&0i16.to_be_bytes()); // column_attr
        buf.extend_from_slice(&type_oid.to_be_bytes());
        buf.extend_from_slice(&(-1i16).to_be_bytes()); // type_size
        buf.extend_from_slice(&(-1i32).to_be_bytes()); // type_mod
        buf.extend_from_slice(&0i16.to_be_bytes()); // format = text
    }
    let len = (buf.len() - start - 1) as u32;
    buf[start + 1..start + 5].copy_from_slice(&len.to_be_bytes());
}

pub(super) fn append_error_parts(buf: &mut Vec<u8>, severity: &str, code: &str, message: &str) {
    let start = buf.len();
    buf.extend_from_slice(&[b'E', 0, 0, 0, 0]);
    buf.push(b'S');
    push_cstring_sanitized(buf, severity);
    buf.push(b'V');
    push_cstring_sanitized(buf, severity);
    buf.push(b'C');
    push_cstring_sanitized(buf, code);
    buf.push(b'M');
    push_cstring_sanitized(buf, message);
    buf.push(0);
    let len = (buf.len() - start - 1) as u32;
    buf[start + 1..start + 5].copy_from_slice(&len.to_be_bytes());
}

pub(super) fn append_error_tx(tx: &mut PgTx, code: &str, message: &str) {
    if transaction_status() == TransactionStatus::InTransaction {
        SESSION.with(|session| session.failed.store(true, Ordering::Relaxed));
    }
    append_error_parts(&mut tx.write_buf, "ERROR", code, message);
}

pub(super) fn fail_tx(tx: &mut PgTx, code: &str, message: &str) -> bool {
    append_error_tx(tx, code, message);
    false
}

pub(super) async fn send_msg<S: AsyncWrite + Unpin>(
    stream: &mut S,
    msg: BackendMessage,
) -> Result<(), PgWireError> {
    write_frame(stream, &msg).await
}

pub(super) async fn send_fatal<S: AsyncWrite + Unpin>(
    stream: &mut S,
    code: &str,
    message: impl Into<String>,
) -> Result<(), PgWireError> {
    send_msg(
        stream,
        BackendMessage::ErrorResponse {
            severity: "FATAL".into(),
            code: code.into(),
            message: message.into(),
        },
    )
    .await
}

pub(super) async fn send_ready<S: AsyncWrite + Unpin>(stream: &mut S) -> Result<(), PgWireError> {
    send_msg(stream, BackendMessage::ReadyForQuery(transaction_status())).await
}

pub(in crate::wire::postgres) async fn send_error<S: AsyncWrite + Unpin>(
    stream: &mut S,
    code: &str,
    message: &str,
) -> Result<(), PgWireError> {
    if transaction_status() == TransactionStatus::InTransaction {
        SESSION.with(|session| session.failed.store(true, Ordering::Relaxed));
    }
    send_msg(
        stream,
        BackendMessage::ErrorResponse {
            severity: "ERROR".into(),
            code: code.to_string(),
            message: message.to_string(),
        },
    )
    .await
}

pub(super) fn col_desc(name: String, type_oid: u32) -> ColumnDescriptor {
    ColumnDescriptor {
        name,
        type_oid,
        type_size: -1,
        type_mod: -1,
        ..Default::default()
    }
}

pub(super) fn emit_insert_conflict_description_tx(
    tx: &mut PgTx,
    runtime: &RedDBRuntime,
    auth_context: Option<&PgAuthContext>,
    insert: &InsertQuery,
) -> Option<Arc<[ColumnDescriptor]>> {
    match insert_conflict_columns(runtime, auth_context, insert) {
        Ok(descriptors) => {
            append_row_description_descriptors(&mut tx.write_buf, &descriptors);
            Some(descriptors.into())
        }
        Err(error) => {
            let message = error.to_string();
            append_error_tx(tx, classify_sqlstate(&message), &message);
            None
        }
    }
}

pub(super) fn insert_conflict_columns(
    runtime: &RedDBRuntime,
    auth_context: Option<&PgAuthContext>,
    insert: &InsertQuery,
) -> crate::RedDBResult<Vec<ColumnDescriptor>> {
    execute_with_pg_auth_context(auth_context, || {
        let clause = insert
            .on_conflict
            .as_ref()
            .expect("prepared DO SELECT has conflict clause");
        let names = runtime.validate_insert_conflict_select(insert, clause)?;
        let contract = runtime.db().collection_contract_arc(&insert.table);
        let declared = contract
            .as_deref()
            .map(|c| c.declared_columns.as_slice())
            .unwrap_or_default();
        Ok::<_, crate::RedDBError>(
            names
                .into_iter()
                .map(|name| {
                    let type_oid = match name.as_str() {
                        "rid" | "created_at" | "updated_at" => PgOid::Int8.as_u32(),
                        _ => declared
                            .iter()
                            .find(|c| c.name == name)
                            .map_or(PgOid::Text.as_u32(), |c| {
                                super::super::catalog_views::pg_type_oid(&c.data_type)
                            }),
                    };
                    col_desc(name, type_oid)
                })
                .collect(),
        )
    })
}

pub(super) fn append_result_command_complete(buf: &mut Vec<u8>, result: &RuntimeQueryResult) {
    match result.statement_type {
        "select" => {
            append_command_complete_count(buf, b"SELECT ", result.result.records.len() as u64)
        }
        "insert" => append_command_complete_count(buf, b"INSERT 0 ", result.affected_rows),
        "update" => append_command_complete_count(buf, b"UPDATE ", result.affected_rows),
        "delete" => append_command_complete_count(buf, b"DELETE ", result.affected_rows),
        "merge" => append_command_complete_count(buf, b"MERGE ", result.affected_rows),
        "create table as populated" => {
            append_command_complete_count(buf, b"SELECT ", result.affected_rows)
        }
        "rollback_to_savepoint" => append_command_complete_str(buf, "ROLLBACK"),
        "release_savepoint" => append_command_complete_str(buf, "RELEASE"),
        "set_local_tenant" | "set_config" | "set_secret" | "set_kv" => {
            append_command_complete_str(buf, "SET")
        }
        other => {
            if other.len() <= 64 {
                let mut upper = [0u8; 64];
                for (dst, &b) in upper.iter_mut().zip(other.as_bytes()) {
                    *dst = b.to_ascii_uppercase();
                }
                let s = std::str::from_utf8(&upper[..other.len()])
                    .expect("invariant: statement_type is ASCII");
                append_command_complete_str(buf, s);
            } else {
                append_command_complete_str(buf, &other.to_uppercase());
            }
        }
    }
}

pub(super) async fn emit_query_outcome_tx(
    tx: &mut PgTx,
    catalog: (&RedDBRuntime, Option<&PgAuthContext>),
    result: crate::RedDBResult<RuntimeQueryResult>,
) -> Result<(), PgWireError> {
    match result {
        Ok(result) => emit_result_frames_tx(tx, catalog, &result, true).await,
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

pub(super) async fn emit_success_result_tx(
    tx: &mut PgTx,
    catalog: (&RedDBRuntime, Option<&PgAuthContext>),
    result: &RuntimeQueryResult,
) -> Result<(), PgWireError> {
    emit_result_frames_tx(tx, catalog, result, true).await
}

pub(super) async fn emit_result_frames_tx(
    tx: &mut PgTx,
    catalog: (&RedDBRuntime, Option<&PgAuthContext>),
    result: &RuntimeQueryResult,
    include_row_desc: bool,
) -> Result<(), PgWireError> {
    if result.statement == "ask" {
        let row = ask_query_result_to_pg_wire_row(result)
            .ok_or_else(|| PgWireError::Protocol("ASK result missing row body".to_string()))?;
        if include_row_desc {
            append_ask_row_description(&mut tx.write_buf);
        }
        append_raw_data_row(&mut tx.write_buf, &row.cells);
        append_command_complete_str(&mut tx.write_buf, "SELECT 1");
        return Ok(());
    }
    if result_returns_rows(result) {
        if include_row_desc {
            append_result_row_description(&mut tx.write_buf, catalog, result);
        }
        emit_result_data_rows_range_tx(tx, &result.result, 0, result.result.records.len()).await?;
    }
    append_result_command_complete(&mut tx.write_buf, result);
    Ok(())
}

#[derive(Debug, Clone, Copy)]
pub(super) enum RowPortalCommand {
    Select,
    Insert,
    Update,
    Delete,
}

impl RowPortalCommand {
    pub(super) fn append_tag(self, buf: &mut Vec<u8>, rows: usize) {
        let prefix: &[u8] = match self {
            Self::Select => b"SELECT ",
            Self::Insert => b"INSERT 0 ",
            Self::Update => b"UPDATE ",
            Self::Delete => b"DELETE ",
        };
        append_command_complete_count(buf, prefix, rows as u64);
    }
}

pub(super) enum PortalExecution {
    Complete { rows: Option<RowPortalCommand> },
    Suspended { next_row_offset: usize },
}

pub(super) async fn emit_portal_execution_tx(
    tx: &mut PgTx,
    catalog: (&RedDBRuntime, Option<&PgAuthContext>),
    result: &RuntimeQueryResult,
    row_description_sent: bool,
    row_offset: usize,
    max_rows: u32,
    result_columns: Option<&[ColumnDescriptor]>,
) -> Result<PortalExecution, String> {
    if result.statement != "ask" && result_returns_rows(result) {
        return emit_row_returning_portal_execution_tx(
            tx,
            catalog,
            result,
            row_description_sent,
            row_offset,
            max_rows,
            result_columns,
        )
        .await;
    }
    emit_result_frames_tx(tx, catalog, result, !row_description_sent)
        .await
        .map_err(|err| err.to_string())?;
    Ok(PortalExecution::Complete { rows: None })
}

async fn emit_row_returning_portal_execution_tx(
    tx: &mut PgTx,
    catalog: (&RedDBRuntime, Option<&PgAuthContext>),
    result: &RuntimeQueryResult,
    row_description_sent: bool,
    row_offset: usize,
    max_rows: u32,
    result_columns: Option<&[ColumnDescriptor]>,
) -> Result<PortalExecution, String> {
    fn to_s(err: impl std::fmt::Display) -> String {
        err.to_string()
    }
    if !row_description_sent && result_columns.is_none() && result.statement_type != "insert" {
        append_result_row_description(&mut tx.write_buf, catalog, result);
    }
    let remaining = result.result.records.len().saturating_sub(row_offset);
    let rows_to_emit = if max_rows == 0 {
        remaining
    } else {
        remaining.min(max_rows as usize)
    };
    if let Some(columns) = result_columns {
        let est = rows_to_emit
            .saturating_mul(columns.len().saturating_mul(16).max(32))
            .min(WIRE_BUF_MAX);
        if tx.write_buf.capacity() - tx.write_buf.len() < est {
            tx.write_buf.reserve(est);
        }
        for row in result
            .result
            .records
            .iter()
            .skip(row_offset)
            .take(rows_to_emit)
        {
            let fields = columns.iter().map(|col| (Some(col), row.get(&col.name)));
            returning::append_encoded_row(&mut tx.write_buf, fields)?;
            if tx.pending_bytes() >= WIRE_BUF_MAX {
                tx.flush_buf().await.map_err(to_s)?;
            }
        }
    } else {
        emit_result_data_rows_range_tx(tx, &result.result, row_offset, rows_to_emit)
            .await
            .map_err(to_s)?;
    }
    let next_row_offset = row_offset + rows_to_emit;
    if max_rows > 0 && rows_to_emit == max_rows as usize {
        append_portal_suspended(&mut tx.write_buf);
        Ok(PortalExecution::Suspended { next_row_offset })
    } else {
        let command = match result.statement_type {
            "insert" => RowPortalCommand::Insert,
            "update" => RowPortalCommand::Update,
            "delete" => RowPortalCommand::Delete,
            _ => RowPortalCommand::Select,
        };
        command.append_tag(&mut tx.write_buf, rows_to_emit);
        Ok(PortalExecution::Complete {
            rows: Some(command),
        })
    }
}

pub(super) fn append_row_description_for_result(
    buf: &mut Vec<u8>,
    catalog: (&RedDBRuntime, Option<&PgAuthContext>),
    result: &RuntimeQueryResult,
) {
    if result.statement == "ask" {
        append_ask_row_description(buf);
    } else if result_returns_rows(result) {
        append_result_row_description(buf, catalog, result);
    } else {
        append_no_data(buf);
    }
}

#[inline]
pub(super) fn result_returns_rows(result: &RuntimeQueryResult) -> bool {
    result.statement_type == "select"
        || (!result.result.columns.is_empty()
            && matches!(
                result.statement_type,
                "insert" | "update" | "delete" | "merge"
            ))
}

fn effective_result_columns(result: &UnifiedResult) -> Cow<'_, [String]> {
    if result.columns.is_empty() {
        Cow::Owned(
            result
                .records
                .first()
                .map(|r| {
                    r.column_names()
                        .into_iter()
                        .map(|k| k.to_string())
                        .collect()
                })
                .unwrap_or_default(),
        )
    } else {
        Cow::Borrowed(&result.columns)
    }
}

pub(super) fn append_result_row_description(
    buf: &mut Vec<u8>,
    catalog: (&RedDBRuntime, Option<&PgAuthContext>),
    response: &RuntimeQueryResult,
) {
    let result = &response.result;
    if response.statement_type == "select" && result.records.is_empty() {
        let (runtime, auth) = catalog;
        let columns = execute_with_pg_auth_context(auth, || {
            let shape = reddb_rql::modes::parse_multi(&response.query).ok()?;
            let columns = returning::describe_table_fields(runtime, &shape)?;
            (result.columns.is_empty()
                || result
                    .columns
                    .iter()
                    .eq(columns.iter().map(|column| &column.name)))
            .then_some(columns)
        });
        if let Some(columns) = columns {
            append_row_description_descriptors(buf, &columns);
            return;
        }
    }
    let columns = effective_result_columns(result);
    if response.statement == "join" && columns.iter().any(|name| name.contains('.')) {
        let mut descriptors: Vec<ColumnDescriptor> = columns
            .iter()
            .enumerate()
            .map(|(index, col)| {
                let oid = infer_column_oid(result, index, col);
                col_desc(col.clone(), oid)
            })
            .collect();
        if let Ok(QueryExpr::Join(join)) = reddb_rql::modes::parse_multi(&response.query) {
            if join.return_items.len() == descriptors.len() {
                for (descriptor, item) in descriptors.iter_mut().zip(&join.return_items) {
                    if let reddb_rql::ast::SelectItem::Expr {
                        expr:
                            reddb_rql::ast::Expr::Column {
                                field: reddb_rql::ast::FieldRef::TableColumn { column, .. },
                                ..
                            },
                        alias: None,
                    } = item
                    {
                        descriptor.name.clone_from(column);
                    }
                }
            }
        }
        append_row_description_descriptors(buf, &descriptors);
        return;
    }
    let iter = columns
        .iter()
        .enumerate()
        .map(|(index, col)| (col.as_str(), infer_column_oid(result, index, col)));
    append_row_description_simple(buf, iter);
}

#[inline]
fn infer_column_oid(result: &UnifiedResult, index: usize, col: &str) -> u32 {
    result
        .records
        .iter()
        .filter_map(|row| result_column_value(row, index, col))
        .find(|value| !matches!(value, Value::Null))
        .map(PgOid::from_value)
        .unwrap_or(PgOid::Text)
        .as_u32()
}

pub(super) async fn emit_result_data_rows_range_tx(
    tx: &mut PgTx,
    result: &UnifiedResult,
    row_offset: usize,
    row_count: usize,
) -> Result<(), PgWireError> {
    let columns = effective_result_columns(result);
    let est = row_count
        .saturating_mul(columns.len().saturating_mul(16).max(32))
        .min(WIRE_BUF_MAX);
    if tx.write_buf.capacity() - tx.write_buf.len() < est {
        tx.write_buf.reserve(est);
    }
    for record in result.records.iter().skip(row_offset).take(row_count) {
        let fields = columns
            .iter()
            .enumerate()
            .map(|(index, col)| (None, result_column_value(record, index, col)));
        returning::append_encoded_row(&mut tx.write_buf, fields).map_err(PgWireError::Protocol)?;
        if tx.pending_bytes() >= WIRE_BUF_MAX {
            tx.flush_buf().await?;
        }
    }
    Ok(())
}

#[cfg(test)]
pub(super) async fn emit_success_result<S: AsyncWrite + Unpin>(
    stream: &mut S,
    catalog: (&RedDBRuntime, Option<&PgAuthContext>),
    result: &RuntimeQueryResult,
) -> Result<(), PgWireError> {
    let (sink, mut rx) = tokio::io::duplex(1024 * 1024);
    let mut tx = PgTx::new_for_test(sink);
    emit_success_result_tx(&mut tx, catalog, result).await?;
    tx.flush_buf().await?;
    drop(tx);
    tokio::io::copy(&mut rx, stream).await?;
    Ok(())
}

/// Compatibility helper used by `sql_session.rs` cursor fetches on generic `AsyncWrite`.
pub(in crate::wire::postgres) async fn emit_result_row_description<S: AsyncWrite + Unpin>(
    stream: &mut S,
    catalog: (&RedDBRuntime, Option<&PgAuthContext>),
    response: &RuntimeQueryResult,
) -> Result<(), PgWireError> {
    use tokio::io::AsyncWriteExt;
    let mut buf = Vec::with_capacity(256);
    append_result_row_description(&mut buf, catalog, response);
    stream.write_all(&buf).await?;
    Ok(())
}

/// Compatibility helper used by `sql_session.rs` cursor fetches on generic `AsyncWrite`.
pub(in crate::wire::postgres) async fn emit_result_data_rows_range<S: AsyncWrite + Unpin>(
    stream: &mut S,
    result: &UnifiedResult,
    row_offset: usize,
    row_count: usize,
) -> Result<(), PgWireError> {
    let columns = effective_result_columns(result);
    let mut send = AdaptiveWireSendBuf::new();
    send.reserve_batch(row_count.saturating_mul(columns.len().saturating_mul(16).max(32)));
    for record in result.records.iter().skip(row_offset).take(row_count) {
        let fields = columns
            .iter()
            .enumerate()
            .map(|(index, col)| (None, result_column_value(record, index, col)));
        returning::append_encoded_row(send.as_mut_vec(), fields).map_err(PgWireError::Protocol)?;
        if send.len() >= WIRE_BUF_MAX {
            send.flush_chunk(stream).await?;
        }
    }
    send.flush_chunk(stream).await?;
    Ok(())
}

pub(super) fn append_ask_row_description(buf: &mut Vec<u8>) {
    let cols = crate::runtime::ai::pg_wire_ask_row_encoder::columns();
    append_row_description_simple(buf, cols.iter().map(|c| (c.name, c.oid.as_u32())));
}

fn append_raw_data_row(buf: &mut Vec<u8>, cells: &[Option<Vec<u8>>]) {
    let start = buf.len();
    buf.extend_from_slice(&[b'D', 0, 0, 0, 0]);
    buf.extend_from_slice(&(cells.len() as i16).to_be_bytes());
    for cell in cells {
        match cell {
            None => buf.extend_from_slice(&(-1i32).to_be_bytes()),
            Some(bytes) => {
                buf.extend_from_slice(&(bytes.len() as i32).to_be_bytes());
                buf.extend_from_slice(bytes);
            }
        }
    }
    let len = (buf.len() - start - 1) as u32;
    buf[start + 1..start + 5].copy_from_slice(&len.to_be_bytes());
}

fn ask_query_result_to_pg_wire_row(result: &RuntimeQueryResult) -> Option<AskRow> {
    if result.statement != "ask" {
        return None;
    }
    let ask = crate::presentation::query_result::ask_result_from_unified_result(&result.result)?;
    Some(crate::runtime::ai::pg_wire_ask_row_encoder::encode(&ask))
}

#[inline]
fn result_column_value<'a>(
    record: &'a UnifiedRecord,
    index: usize,
    label: &str,
) -> Option<&'a Value> {
    if record
        .columns()
        .get(index)
        .is_some_and(|name| &**name == label)
    {
        if let Some(value) = record.schema_values().get(index) {
            return Some(value);
        }
    }
    record.get(label)
}
