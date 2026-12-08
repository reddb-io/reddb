//! CSV transfer over PG-wire. Filesystem COPY keeps its existing native syntax.
use super::protocol::{read_frame, write_frame, BackendMessage, FrontendMessage, PgWireError};
use super::server::{
    classify_sqlstate, execute_with_pg_auth_context, run_runtime_blocking, send_error,
    PgAuthContext,
};
use super::types::value_to_pg_wire_bytes;
use crate::runtime::RedDBRuntime;
use reddb_rql::ast::{InsertEntityType, InsertQuery, QueryExpr};
use reddb_rql::{Lexer, Token};
use reddb_types::Value;
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt};

const MAX_IMPORT_BYTES: usize = 4 * 1024 * 1024;
const MAX_IMPORT_CELLS: usize = 100_000;

enum CopyCommand<'a> {
    Import { table: String, columns: Vec<String> },
    Export(&'a str),
}

fn identifier(token: &Token) -> Option<String> {
    match token {
        Token::Ident(name) => Some(name.to_ascii_lowercase()),
        Token::QuotedIdent(name) => Some(name.clone()),
        _ => None,
    }
}

fn parse(sql: &str) -> Option<Result<CopyCommand<'_>, &'static str>> {
    let sql = sql.trim_end().trim_end_matches(';').trim_end();
    if !sql
        .split_ascii_whitespace()
        .next()?
        .eq_ignore_ascii_case("copy")
    {
        return None;
    }
    let tokens = Lexer::new(sql).tokenize().ok()?;
    let (_, tokens) = tokens.split_last()?; // EOF
    let marker = |name: &str, t: &Token| matches!(t, Token::Ident(value) if value.eq_ignore_ascii_case(name));
    let last = tokens
        .iter()
        .rposition(|t| marker("stdout", &t.token) || marker("stdin", &t.token))?;
    let result = (|| {
        let [with, open, format, csv, close] = &tokens[last + 1..] else {
            return Err("PG-wire COPY currently requires WITH (FORMAT csv)");
        };
        if with.token != Token::With
            || open.token != Token::LParen
            || format.token != Token::Format
            || !marker("csv", &csv.token)
            || close.token != Token::RParen
        {
            return Err("PG-wire COPY currently requires WITH (FORMAT csv)");
        }
        let [_, target @ .., direction] = &tokens[..last] else {
            return Err("expected a COPY source or target");
        };
        if marker("stdin", &tokens[last].token) {
            if direction.token != Token::From {
                return Err("COPY STDIN requires FROM");
            }
            let (table, rest) = target.split_first().ok_or("expected a COPY table")?;
            let table = identifier(&table.token).ok_or("unsupported COPY table name")?;
            let mut columns = Vec::new();
            if !rest.is_empty() {
                let [open, list @ .., close] = rest else {
                    return Err("invalid COPY column list");
                };
                if open.token != Token::LParen
                    || close.token != Token::RParen
                    || list.is_empty()
                    || list.len() % 2 == 0
                {
                    return Err("invalid COPY column list");
                }
                for (i, token) in list.iter().enumerate() {
                    if i % 2 == 0 {
                        columns.push(identifier(&token.token).ok_or("invalid COPY column name")?);
                    } else if token.token != Token::Comma {
                        return Err("invalid COPY column list");
                    }
                }
            }
            Ok(CopyCommand::Import { table, columns })
        } else {
            let [open, first, .., close] = target else {
                return Err("COPY TO STDOUT requires a parenthesized SELECT");
            };
            if direction.token != Token::To
                || open.token != Token::LParen
                || first.token != Token::Select
                || close.token != Token::RParen
            {
                return Err("COPY TO STDOUT requires a parenthesized SELECT");
            }
            let query = &sql[first.start.offset as usize..close.start.offset as usize];
            Ok(CopyCommand::Export(query.trim_end()))
        }
    })();
    Some(result)
}

pub(super) async fn handle<S: AsyncRead + AsyncWrite + Unpin>(
    stream: &mut S,
    runtime: &RedDBRuntime,
    auth: Option<&PgAuthContext>,
    sql: &str,
) -> Result<bool, PgWireError> {
    match parse(sql) {
        None => return Ok(false),
        Some(Err(message)) => send_error(stream, "0A000", message).await?,
        Some(Ok(CopyCommand::Import { table, columns })) => {
            import(stream, runtime, auth, table, columns).await?
        }
        Some(Ok(CopyCommand::Export(query))) => export(stream, runtime, auth, query).await?,
    }
    Ok(true)
}

async fn import<S: AsyncRead + AsyncWrite + Unpin>(
    stream: &mut S,
    runtime: &RedDBRuntime,
    auth: Option<&PgAuthContext>,
    table: String,
    columns: Vec<String>,
) -> Result<(), PgWireError> {
    use crate::RedDBError;
    if runtime.check_transaction_write().is_err() {
        return send_error(
            stream,
            "25006",
            "cannot execute COPY FROM in a read-only transaction",
        )
        .await;
    }
    let insert = execute_with_pg_auth_context(auth, || {
        let contract = runtime
            .db()
            .collection_contract_arc(&table)
            .filter(|c| !c.declared_columns.is_empty())
            .ok_or_else(|| RedDBError::Query(format!("not found: {table}")))?;
        let columns = if columns.is_empty() {
            contract
                .declared_columns
                .iter()
                .map(|column| column.name.clone())
                .collect()
        } else {
            columns
        };
        let mut seen = std::collections::HashSet::new();
        for column in &columns {
            if !seen.insert(column) || !contract.declared_columns.iter().any(|c| &c.name == column)
            {
                return Err(RedDBError::Query(format!("invalid COPY column {column:?}")));
            }
        }
        let insert = InsertQuery {
            table,
            entity_type: InsertEntityType::Row,
            columns,
            values: Vec::new(),
            value_exprs: Vec::new(),
            source: None,
            on_conflict: None,
            returning: None,
            ttl_ms: None,
            expires_at_ms: None,
            with_metadata: Vec::new(),
            auto_embed: None,
            suppress_events: false,
        };
        runtime
            .check_query_privilege(&QueryExpr::Insert(insert.clone()))
            .map_err(|error| RedDBError::Query(format!("permission denied: {error}")))?;
        Ok::<_, RedDBError>(insert)
    });
    let mut insert = match insert {
        Ok(insert) => insert,
        Err(error) => {
            return send_error(
                stream,
                classify_sqlstate(&error.to_string()),
                &error.to_string(),
            )
            .await
        }
    };
    let count = u16::try_from(insert.columns.len())
        .map_err(|_| PgWireError::Protocol("too many COPY columns".into()))?;
    write_frame(stream, &BackendMessage::CopyIn(count)).await?;
    stream.flush().await?;
    let mut bytes = Vec::new();
    let mut oversized = false;
    loop {
        match read_frame(stream).await? {
            FrontendMessage::Unknown { tag: b'd', payload } => {
                if bytes.len() + payload.len() > MAX_IMPORT_BYTES {
                    oversized = true;
                    bytes.clear();
                } else if !oversized {
                    bytes.extend(payload);
                }
            }
            FrontendMessage::Unknown { tag: b'c', payload } if payload.is_empty() => break,
            FrontendMessage::Unknown { tag: b'f', .. } => {
                return send_error(stream, "57014", "COPY canceled by client").await;
            }
            FrontendMessage::Flush | FrontendMessage::Sync => {}
            FrontendMessage::Terminate => return Err(PgWireError::Eof),
            _ => {
                return Err(PgWireError::Protocol(
                    "unexpected message during COPY FROM STDIN".into(),
                ))
            }
        }
    }
    if oversized {
        return send_error(stream, "54000", "COPY exceeds the input byte limit").await;
    }
    insert.values = match decode_rows(&bytes, usize::from(count)) {
        Ok(rows) => rows,
        Err(message) => return send_error(stream, "22P04", message).await,
    };
    let rows = insert.values.len();
    if rows != 0 {
        let result = run_runtime_blocking(|| {
            execute_with_pg_auth_context(auth, || {
                runtime.execute_query_expr(QueryExpr::Insert(insert))
            })
        });
        if let Err(error) = result {
            let message = error.to_string();
            return send_error(stream, classify_sqlstate(&message), &message).await;
        }
    }
    write_frame(
        stream,
        &BackendMessage::CommandComplete(format!("COPY {rows}")),
    )
    .await
}

fn decode_rows(bytes: &[u8], columns: usize) -> Result<Vec<Vec<Value>>, &'static str> {
    let text = std::str::from_utf8(bytes).map_err(|_| "COPY data is not UTF-8")?;
    if text.contains('\0') {
        return Err("COPY data includes a zero byte");
    }
    let mut input = text.chars().peekable();
    let mut rows = Vec::new();
    while input.peek().is_some() {
        // Older psql versions can send the marker in a CopyData frame.
        // It is special only outside quotes and at the start of a record.
        let mut marker = input.clone();
        if marker.next() == Some('\\')
            && marker.next() == Some('.')
            && matches!(marker.next(), None | Some('\r' | '\n'))
        {
            break;
        }
        if rows.len() >= MAX_IMPORT_CELLS / columns {
            return Err("COPY exceeds the input cell limit");
        }
        let mut row = Vec::new();
        loop {
            let mut field = String::new();
            let quoted = input.next_if_eq(&'"').is_some();
            if quoted {
                loop {
                    match input.next() {
                        Some('"') if input.next_if_eq(&'"').is_none() => break,
                        Some(c) => field.push(c),
                        None => return Err("unterminated quoted CSV field"),
                    }
                }
            } else {
                while let Some(c) = input.next_if(|c| !matches!(c, ',' | '\r' | '\n')) {
                    if c == '"' {
                        return Err("unexpected quote in CSV field");
                    }
                    field.push(c);
                }
            }
            row.push(if !quoted && field.is_empty() {
                Value::Null
            } else {
                Value::text(field)
            });
            match input.next() {
                Some(',') if row.len() < columns => continue,
                Some(',') => return Err("extra data after last expected column"),
                Some('\r') => {
                    input.next_if_eq(&'\n');
                }
                Some('\n') | None => {}
                _ => return Err("unexpected data after quoted CSV field"),
            }
            if row.len() != columns {
                return Err("missing data for a COPY column");
            }
            rows.push(row);
            break;
        }
    }
    Ok(rows)
}

async fn export<S: AsyncWrite + Unpin>(
    stream: &mut S,
    runtime: &RedDBRuntime,
    auth: Option<&PgAuthContext>,
    query: &str,
) -> Result<(), PgWireError> {
    let result = run_runtime_blocking(|| {
        execute_with_pg_auth_context(auth, || {
            runtime
                .execute_query(query)
                .and_then(|result| runtime.own_query_result(result))
        })
    });
    let result = match result {
        Ok(result) => result,
        Err(error) => {
            let message = error.to_string();
            return send_error(stream, classify_sqlstate(&message), &message).await;
        }
    };
    let count = u16::try_from(result.result.columns.len())
        .map_err(|_| PgWireError::Protocol("too many COPY columns".into()))?;
    write_frame(stream, &BackendMessage::CopyOut(count)).await?;
    for row in &result.result.records {
        let mut line = Vec::new();
        for (i, name) in result.result.columns.iter().enumerate() {
            if i != 0 {
                line.push(b',');
            }
            if let Some(bytes) = row.get(name).and_then(value_to_pg_wire_bytes) {
                let quote = bytes.is_empty()
                    || bytes == b"\\."
                    || bytes
                        .iter()
                        .any(|c| matches!(c, b'"' | b',' | b'\r' | b'\n'));
                if quote {
                    line.push(b'"');
                    for byte in bytes {
                        if byte == b'"' {
                            line.push(b'"');
                        }
                        line.push(byte);
                    }
                    line.push(b'"');
                } else {
                    line.extend(bytes);
                }
            }
        }
        line.push(b'\n');
        write_frame(stream, &BackendMessage::CopyData(line)).await?;
    }
    write_frame(stream, &BackendMessage::CopyDone).await?;
    write_frame(
        stream,
        &BackendMessage::CommandComplete(format!("COPY {}", result.result.records.len())),
    )
    .await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn csv_keeps_null_empty_and_multiline_values_distinct() {
        let rows =
            decode_rows(b"1,,\"\"\r\n2,\"a,b\nnext\",\"quoted\"\" text\"\n", 3).expect("valid CSV");
        assert_eq!(rows[0], [Value::text("1"), Value::Null, Value::text("")]);
        assert_eq!(
            rows[1],
            [
                Value::text("2"),
                Value::text("a,b\nnext"),
                Value::text("quoted\" text")
            ]
        );
        assert_eq!(
            decode_rows(b"\"\\.\"\n\\.\n", 1).expect("quoted data and a legacy end marker"),
            vec![vec![Value::text("\\.")]],
        );
        assert!(decode_rows(b"1,2,3", 2).is_err());
        assert!(decode_rows(b"1,\"unterminated", 2).is_err());
    }
}
