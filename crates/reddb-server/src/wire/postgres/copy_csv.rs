//! Streaming `COPY ... FROM STDIN` and `COPY (...) TO STDOUT` over PGWire.
//!
//! Supports PostgreSQL `FORMAT text` (default, tab-delimited with `\N` NULLs
//! and standard backslash escapes) and `FORMAT csv` (RFC-4180 / PG quoting,
//! custom `DELIMITER`, `NULL`, `HEADER`, `QUOTE`, `ESCAPE`, `ENCODING`), both
//! modern parenthesized `WITH (...)` / `(...)` syntax and legacy `psql` syntax.
//! Filesystem `COPY` keeps its existing native SQL handler.

use super::protocol::{
    read_copy_frame_into, write_frame, BackendMessage, CopyFrameKind, PgWireError,
};
use super::server::{
    classify_sqlstate, execute_with_pg_auth_context, run_runtime_blocking, send_error,
    PgAuthContext,
};
use super::types::value_to_pg_wire_bytes;
use crate::runtime::RedDBRuntime;
use reddb_rql::ast::{InsertEntityType, InsertQuery, QueryExpr};
use reddb_rql::{Lexer, Token};
use reddb_types::{DataType, Value};
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt};

/// Upper bound on streamed payload bytes for a single COPY FROM STDIN call
/// (128 MiB). Memory admission still bounds live resident memory below the
/// server budget.
const MAX_IMPORT_BYTES: usize = 128 * 1024 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CopyFormat {
    Text,
    Csv,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct CopyOptions {
    format: CopyFormat,
    delimiter: u8,
    null_string: String,
    header: bool,
    quote: u8,
    escape: u8,
}

impl CopyOptions {
    fn defaults_for(format: CopyFormat) -> Self {
        match format {
            CopyFormat::Text => Self {
                format,
                delimiter: b'\t',
                null_string: "\\N".to_string(),
                header: false,
                quote: b'"',
                escape: b'"',
            },
            CopyFormat::Csv => Self {
                format,
                delimiter: b',',
                null_string: String::new(),
                header: false,
                quote: b'"',
                escape: b'"',
            },
        }
    }
}

enum CopyCommand<'a> {
    Import {
        table: String,
        columns: Vec<String>,
        options: CopyOptions,
    },
    Export {
        query: &'a str,
        options: CopyOptions,
    },
}

fn identifier(sql: &str, spanned: &reddb_rql::lexer::Spanned) -> Option<String> {
    match &spanned.token {
        Token::Ident(name) => Some(name.to_ascii_lowercase()),
        Token::QuotedIdent(name) => Some(name.clone()),
        Token::String(_)
        | Token::Integer(_)
        | Token::Float(_)
        | Token::Comma
        | Token::LParen
        | Token::RParen
        | Token::Dot
        | Token::Eof => None,
        _ => {
            let start = spanned.start.offset as usize;
            let end = spanned.end.offset as usize;
            let raw = sql.get(start..end)?;
            let mut chars = raw.chars();
            let first = chars.next()?;
            if (first.is_ascii_alphabetic() || first == '_')
                && chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
            {
                Some(raw.to_ascii_lowercase())
            } else {
                None
            }
        }
    }
}

fn keyword_or_ident(sql: &str, spanned: &reddb_rql::lexer::Spanned) -> Option<String> {
    identifier(sql, spanned).map(|s| s.to_ascii_lowercase())
}

fn single_ascii_byte(value: &str, option: &'static str) -> Result<u8, &'static str> {
    let bytes = value.as_bytes();
    if bytes.len() != 1 || bytes[0] == b'\r' || bytes[0] == b'\n' || bytes[0] == 0 {
        return Err(option);
    }
    Ok(bytes[0])
}

fn parse_bool_option(token: &Token) -> Option<bool> {
    match token {
        Token::True => Some(true),
        Token::False => Some(false),
        Token::Integer(1) => Some(true),
        Token::Integer(0) => Some(false),
        Token::Ident(s) | Token::String(s) => match s.to_ascii_lowercase().as_str() {
            "true" | "t" | "on" | "1" | "yes" => Some(true),
            "false" | "f" | "off" | "0" | "no" => Some(false),
            _ => None,
        },
        _ => None,
    }
}

fn parse_copy_options(
    sql: &str,
    tokens: &[reddb_rql::lexer::Spanned],
) -> Result<CopyOptions, &'static str> {
    let mut format = CopyFormat::Text;
    let mut delimiter: Option<u8> = None;
    let mut null_string: Option<String> = None;
    let mut header = false;
    let mut quote: Option<u8> = None;
    let mut escape: Option<u8> = None;

    if tokens.is_empty() {
        return Ok(CopyOptions::defaults_for(CopyFormat::Text));
    }

    let mut slice = tokens;
    if slice.first().is_some_and(|t| t.token == Token::With) {
        slice = &slice[1..];
        if slice.is_empty() {
            return Err("COPY WITH requires options");
        }
    }

    if slice.first().is_some_and(|t| t.token == Token::LParen) {
        let [_, inner @ .., close] = slice else {
            return Err("unterminated COPY option list");
        };
        if close.token != Token::RParen {
            return Err("unterminated COPY option list");
        }
        let mut idx = 0;
        while idx < inner.len() {
            let name = keyword_or_ident(sql, &inner[idx]).ok_or("invalid COPY option name")?;
            idx += 1;
            match name.as_str() {
                "format" => {
                    let val = inner
                        .get(idx)
                        .and_then(|t| match &t.token {
                            Token::String(s) => Some(s.to_ascii_lowercase()),
                            _ => keyword_or_ident(sql, t),
                        })
                        .ok_or("COPY FORMAT requires text or csv")?;
                    idx += 1;
                    format = match val.as_str() {
                        "text" => CopyFormat::Text,
                        "csv" => CopyFormat::Csv,
                        "binary" => return Err("COPY FORMAT binary is not supported"),
                        _ => return Err("unsupported COPY FORMAT"),
                    };
                }
                "delimiter" => {
                    let Token::String(ref s) = inner
                        .get(idx)
                        .ok_or("COPY DELIMITER requires a string")?
                        .token
                    else {
                        return Err("COPY DELIMITER requires a single-character string");
                    };
                    idx += 1;
                    delimiter = Some(single_ascii_byte(
                        s.as_str(),
                        "COPY DELIMITER must be a single ASCII character",
                    )?);
                }
                "null" => {
                    let Token::String(ref s) =
                        inner.get(idx).ok_or("COPY NULL requires a string")?.token
                    else {
                        return Err("COPY NULL requires a string literal");
                    };
                    idx += 1;
                    null_string = Some(s.clone());
                }
                "header" => {
                    if let Some(tok) = inner.get(idx) {
                        if tok.token == Token::Comma {
                            header = true;
                        } else if let Some(flag) = parse_bool_option(&tok.token) {
                            header = flag;
                            idx += 1;
                        } else {
                            return Err("COPY HEADER requires a boolean value");
                        }
                    } else {
                        header = true;
                    }
                }
                "quote" => {
                    let Token::String(ref s) =
                        inner.get(idx).ok_or("COPY QUOTE requires a string")?.token
                    else {
                        return Err("COPY QUOTE requires a single-character string");
                    };
                    idx += 1;
                    quote = Some(single_ascii_byte(
                        s.as_str(),
                        "COPY QUOTE must be a single ASCII character",
                    )?);
                }
                "escape" => {
                    let Token::String(ref s) =
                        inner.get(idx).ok_or("COPY ESCAPE requires a string")?.token
                    else {
                        return Err("COPY ESCAPE requires a single-character string");
                    };
                    idx += 1;
                    escape = Some(single_ascii_byte(
                        s.as_str(),
                        "COPY ESCAPE must be a single ASCII character",
                    )?);
                }
                "encoding" => {
                    let Token::String(ref s) = inner
                        .get(idx)
                        .ok_or("COPY ENCODING requires a string")?
                        .token
                    else {
                        return Err("COPY ENCODING requires a string literal");
                    };
                    idx += 1;
                    let enc = s.to_ascii_lowercase();
                    if enc != "utf8" && enc != "utf-8" {
                        return Err("COPY ENCODING currently supports only UTF8");
                    }
                }
                _ => return Err("unsupported COPY option"),
            }
            if idx < inner.len() {
                if inner[idx].token != Token::Comma {
                    return Err("expected comma between COPY options");
                }
                idx += 1;
                if idx == inner.len() {
                    return Err("trailing comma in COPY options");
                }
            }
        }
    } else {
        // Legacy PostgreSQL syntax: `[CSV] [HEADER] [DELIMITER [AS] 'c'] [NULL [AS] 's'] ...`
        let mut idx = 0;
        while idx < slice.len() {
            let name = keyword_or_ident(sql, &slice[idx]).ok_or("invalid legacy COPY option")?;
            idx += 1;
            match name.as_str() {
                "csv" => format = CopyFormat::Csv,
                "binary" => return Err("COPY FORMAT binary is not supported"),
                "header" => header = true,
                "delimiter" => {
                    if slice.get(idx).is_some_and(|t| t.token == Token::As) {
                        idx += 1;
                    }
                    let Token::String(ref s) = slice
                        .get(idx)
                        .ok_or("COPY DELIMITER requires a string")?
                        .token
                    else {
                        return Err("COPY DELIMITER requires a single-character string");
                    };
                    idx += 1;
                    delimiter = Some(single_ascii_byte(
                        s.as_str(),
                        "COPY DELIMITER must be a single ASCII character",
                    )?);
                }
                "null" => {
                    if slice.get(idx).is_some_and(|t| t.token == Token::As) {
                        idx += 1;
                    }
                    let Token::String(ref s) =
                        slice.get(idx).ok_or("COPY NULL requires a string")?.token
                    else {
                        return Err("COPY NULL requires a string literal");
                    };
                    idx += 1;
                    null_string = Some(s.clone());
                }
                "quote" => {
                    if slice.get(idx).is_some_and(|t| t.token == Token::As) {
                        idx += 1;
                    }
                    let Token::String(ref s) =
                        slice.get(idx).ok_or("COPY QUOTE requires a string")?.token
                    else {
                        return Err("COPY QUOTE requires a single-character string");
                    };
                    idx += 1;
                    quote = Some(single_ascii_byte(
                        s.as_str(),
                        "COPY QUOTE must be a single ASCII character",
                    )?);
                }
                "escape" => {
                    if slice.get(idx).is_some_and(|t| t.token == Token::As) {
                        idx += 1;
                    }
                    let Token::String(ref s) =
                        slice.get(idx).ok_or("COPY ESCAPE requires a string")?.token
                    else {
                        return Err("COPY ESCAPE requires a single-character string");
                    };
                    idx += 1;
                    escape = Some(single_ascii_byte(
                        s.as_str(),
                        "COPY ESCAPE must be a single ASCII character",
                    )?);
                }
                "encoding" => {
                    let Token::String(ref s) = slice
                        .get(idx)
                        .ok_or("COPY ENCODING requires a string")?
                        .token
                    else {
                        return Err("COPY ENCODING requires a string literal");
                    };
                    idx += 1;
                    let enc = s.to_ascii_lowercase();
                    if enc != "utf8" && enc != "utf-8" {
                        return Err("COPY ENCODING currently supports only UTF8");
                    }
                }
                _ => return Err("unsupported COPY option"),
            }
        }
    }

    if format == CopyFormat::Text && (quote.is_some() || escape.is_some()) {
        return Err("COPY QUOTE and ESCAPE require FORMAT csv");
    }
    let mut opts = CopyOptions::defaults_for(format);
    if let Some(d) = delimiter {
        opts.delimiter = d;
    }
    if let Some(n) = null_string {
        opts.null_string = n;
    }
    opts.header = header;
    if let Some(q) = quote {
        opts.quote = q;
        opts.escape = escape.unwrap_or(q);
    } else if let Some(e) = escape {
        opts.escape = e;
    }
    if opts.format == CopyFormat::Csv && opts.delimiter == opts.quote {
        return Err("COPY DELIMITER and QUOTE cannot be the same character");
    }
    Ok(opts)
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
        let options = parse_copy_options(sql, &tokens[last + 1..])?;
        let [_, target @ .., direction] = &tokens[..last] else {
            return Err("expected a COPY source or target");
        };
        if marker("stdin", &tokens[last].token) {
            if direction.token != Token::From {
                return Err("COPY STDIN requires FROM");
            }
            let (table, rest) = if target.len() >= 3 && target[1].token == Token::Dot {
                let schema = identifier(sql, &target[0]).ok_or("unsupported COPY schema name")?;
                let tbl = identifier(sql, &target[2]).ok_or("unsupported COPY table name")?;
                let resolved = if schema.eq_ignore_ascii_case("public") {
                    tbl
                } else {
                    format!("{schema}.{tbl}")
                };
                (resolved, &target[3..])
            } else {
                let (first, rest) = target.split_first().ok_or("expected a COPY table")?;
                let tbl = identifier(sql, first).ok_or("unsupported COPY table name")?;
                (tbl, rest)
            };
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
                        columns.push(identifier(sql, token).ok_or("invalid COPY column name")?);
                    } else if token.token != Token::Comma {
                        return Err("invalid COPY column list");
                    }
                }
            }
            Ok(CopyCommand::Import {
                table,
                columns,
                options,
            })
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
            Ok(CopyCommand::Export {
                query: query.trim_end(),
                options,
            })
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
        Some(Ok(CopyCommand::Import {
            table,
            columns,
            options,
        })) => import(stream, runtime, auth, table, columns, options).await?,
        Some(Ok(CopyCommand::Export { query, options })) => {
            export(stream, runtime, auth, query, options).await?
        }
    }
    Ok(true)
}

/// Fast ASCII integer parser for plain unpadded `COPY` integer cells (falls
/// back to `str::parse::<i64>` for leading/trailing whitespace or edge values).
#[inline]
fn parse_copy_i64(s: &str) -> Result<i64, std::num::ParseIntError> {
    let bytes = s.as_bytes();
    if !bytes.is_empty() && bytes.len() <= 18 {
        let (neg, digits) = if bytes[0] == b'-' {
            (true, &bytes[1..])
        } else {
            (false, bytes)
        };
        if !digits.is_empty() {
            let mut acc: i64 = 0;
            let mut ok = true;
            for &b in digits {
                let d = b.wrapping_sub(b'0');
                if d > 9 {
                    ok = false;
                    break;
                }
                acc = acc * 10 + i64::from(d);
            }
            if ok {
                return Ok(if neg { -acc } else { acc });
            }
        }
    }
    s.trim().parse::<i64>()
}

/// Convert a single parsed COPY cell directly into the column's declared
/// `Value` type from a borrowed `&str` / `Cow<str>` slice so numeric, boolean,
/// and NULL cells incur ZERO intermediate `String` allocations.
fn coerce_copy_cell(
    raw: std::borrow::Cow<'_, str>,
    target_type: Option<DataType>,
) -> Result<Value, String> {
    let Some(dt) = target_type else {
        return Ok(Value::text_str(raw.as_ref()));
    };
    match dt {
        DataType::BigInt => parse_copy_i64(raw.as_ref())
            .map(Value::BigInt)
            .map_err(|_| format!("invalid input syntax for type bigint: {raw:?}")),
        DataType::Integer => parse_copy_i64(raw.as_ref())
            .map(Value::Integer)
            .map_err(|_| format!("invalid input syntax for type integer: {raw:?}")),
        DataType::UnsignedInteger => raw
            .trim()
            .parse::<u64>()
            .map(Value::UnsignedInteger)
            .map_err(|_| format!("invalid input syntax for type unsigned integer: {raw:?}")),
        DataType::Float => raw
            .trim()
            .parse::<f64>()
            .map(Value::Float)
            .map_err(|_| format!("invalid input syntax for type double precision: {raw:?}")),
        DataType::Boolean => {
            let trimmed = raw.trim();
            if trimmed.eq_ignore_ascii_case("t")
                || trimmed.eq_ignore_ascii_case("true")
                || trimmed.eq_ignore_ascii_case("y")
                || trimmed.eq_ignore_ascii_case("yes")
                || trimmed.eq_ignore_ascii_case("on")
                || trimmed == "1"
            {
                Ok(Value::Boolean(true))
            } else if trimmed.eq_ignore_ascii_case("f")
                || trimmed.eq_ignore_ascii_case("false")
                || trimmed.eq_ignore_ascii_case("n")
                || trimmed.eq_ignore_ascii_case("no")
                || trimmed.eq_ignore_ascii_case("off")
                || trimmed == "0"
            {
                Ok(Value::Boolean(false))
            } else {
                Err(format!("invalid input syntax for type boolean: {raw:?}"))
            }
        }
        DataType::Text => Ok(Value::text_str(raw.as_ref())),
        _ => Ok(Value::text_str(raw.as_ref())),
    }
}

/// Unescape a single PostgreSQL `FORMAT text` field. Borrows directly when no
/// backslash is present (zero heap allocation for numeric/bool/plain-text cells).
fn unescape_pg_text_field(raw: &str) -> Result<std::borrow::Cow<'_, str>, &'static str> {
    if !raw.as_bytes().contains(&b'\\') {
        return Ok(std::borrow::Cow::Borrowed(raw));
    }
    let bytes = raw.as_bytes();
    let mut out: Vec<u8> = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] != b'\\' {
            out.push(bytes[i]);
            i += 1;
            continue;
        }
        i += 1;
        if i >= bytes.len() {
            return Err("unterminated escape sequence in COPY text data");
        }
        match bytes[i] {
            b'b' => {
                out.push(0x08);
                i += 1;
            }
            b'f' => {
                out.push(0x0C);
                i += 1;
            }
            b'n' => {
                out.push(b'\n');
                i += 1;
            }
            b'r' => {
                out.push(b'\r');
                i += 1;
            }
            b't' => {
                out.push(b'\t');
                i += 1;
            }
            b'v' => {
                out.push(0x0B);
                i += 1;
            }
            b'0'..=b'7' => {
                let mut val: u16 = 0;
                let mut digits = 0;
                while i < bytes.len() && digits < 3 && (b'0'..=b'7').contains(&bytes[i]) {
                    val = val * 8 + u16::from(bytes[i] - b'0');
                    i += 1;
                    digits += 1;
                }
                if val == 0 || val > 255 {
                    return Err("invalid octal escape in COPY text data");
                }
                out.push(val as u8);
            }
            b'x' => {
                i += 1;
                let mut val: u8 = 0;
                let mut digits = 0;
                while i < bytes.len() && digits < 2 {
                    let digit = match bytes[i] {
                        b'0'..=b'9' => bytes[i] - b'0',
                        b'a'..=b'f' => bytes[i] - b'a' + 10,
                        b'A'..=b'F' => bytes[i] - b'A' + 10,
                        _ => break,
                    };
                    val = val * 16 + digit;
                    i += 1;
                    digits += 1;
                }
                if digits == 0 || val == 0 {
                    return Err("invalid hex escape in COPY text data");
                }
                out.push(val);
            }
            other => {
                out.push(other);
                i += 1;
            }
        }
    }
    String::from_utf8(out)
        .map(std::borrow::Cow::Owned)
        .map_err(|_| "COPY text escape produced invalid UTF-8")
}

/// Incremental streaming decoder for `COPY ... FROM STDIN` (`text` and `csv`).
/// Decodes cells directly into columnar `Vec<Value>` rows sharing one
/// `Arc<Vec<String>>` schema — zero per-row `CreateRowInput` or column-name
/// `String` clones.
struct StreamingCopyDecoder {
    options: CopyOptions,
    column_names: std::sync::Arc<Vec<String>>,
    column_types: Vec<Option<DataType>>,
    carry: Vec<u8>,
    header_pending: bool,
    eof_marker_seen: bool,
    total_bytes: usize,
    rows: Vec<Vec<Value>>,
}

impl StreamingCopyDecoder {
    fn new(
        column_names: std::sync::Arc<Vec<String>>,
        column_types: Vec<Option<DataType>>,
        options: CopyOptions,
    ) -> Self {
        let header_pending = options.header;
        Self {
            options,
            column_names,
            column_types,
            carry: Vec::new(),
            header_pending,
            eof_marker_seen: false,
            total_bytes: 0,
            rows: Vec::new(),
        }
    }

    #[cfg(test)]
    fn push_chunk(&mut self, chunk: &[u8]) -> Result<(), (&'static str, String)> {
        if self.eof_marker_seen || chunk.is_empty() {
            return Ok(());
        }
        let start = self.carry.len();
        self.carry.extend_from_slice(chunk);
        self.consume_appended(start)
    }

    /// Validate and drain bytes freshly appended into `self.carry[start..]`
    /// (zero-copy direct read from PGWire `CopyData` frames).
    fn consume_appended(&mut self, start: usize) -> Result<(), (&'static str, String)> {
        if self.eof_marker_seen {
            self.carry.truncate(start);
            return Ok(());
        }
        let added = &self.carry[start..];
        if added.is_empty() {
            return Ok(());
        }
        let added_len = added.len();
        self.total_bytes = self.total_bytes.saturating_add(added_len);
        if self.total_bytes > MAX_IMPORT_BYTES {
            return Err(("54000", "COPY exceeds the input byte limit".into()));
        }
        if added.contains(&0) {
            return Err(("22021", "COPY data includes a zero byte".into()));
        }
        if self.rows.capacity() == 0 && added_len >= 1024 {
            self.rows.reserve((added_len / 32).max(256));
        }
        match self.options.format {
            CopyFormat::Text => self.drain_text_lines(false),
            CopyFormat::Csv => self.drain_csv_records(false),
        }
    }

    fn finish(
        mut self,
    ) -> Result<(std::sync::Arc<Vec<String>>, Vec<Vec<Value>>), (&'static str, String)> {
        if !self.eof_marker_seen && !self.carry.is_empty() {
            match self.options.format {
                CopyFormat::Text => self.drain_text_lines(true)?,
                CopyFormat::Csv => self.drain_csv_records(true)?,
            }
        }
        Ok((self.column_names, self.rows))
    }

    fn drain_text_lines(&mut self, eof: bool) -> Result<(), (&'static str, String)> {
        let mut consumed = 0usize;
        let delim = self.options.delimiter;
        let expected_cols = self.column_names.len();

        loop {
            let remaining = &self.carry[consumed..];
            if remaining.is_empty() {
                break;
            }
            let newline_pos = remaining.iter().position(|&b| b == b'\n');
            let (line_bytes, advance) = match newline_pos {
                Some(pos) => {
                    let end = if pos > 0 && remaining[pos - 1] == b'\r' {
                        pos - 1
                    } else {
                        pos
                    };
                    (&remaining[..end], pos + 1)
                }
                None if eof => {
                    let end = if remaining.last() == Some(&b'\r') {
                        remaining.len() - 1
                    } else {
                        remaining.len()
                    };
                    (&remaining[..end], remaining.len())
                }
                None => break,
            };

            if line_bytes == b"\\." {
                self.eof_marker_seen = true;
                self.carry.clear();
                return Ok(());
            }

            let line = std::str::from_utf8(line_bytes)
                .map_err(|_| ("22021", "COPY data is not UTF-8".into()))?;
            let skip_header = self.header_pending;
            let mut row = if skip_header {
                Vec::new()
            } else {
                Vec::with_capacity(expected_cols)
            };
            let mut col_idx = 0usize;
            // Split on unescaped `delim` bytes so custom delimiters escaped with
            // `\` (e.g. `azul\|verde` under `DELIMITER '|'`) stay inside a
            // single field while `azul\\|verde` splits cleanly after `\\`.
            let mut field_start = 0usize;
            let mut idx = 0usize;
            while idx <= line_bytes.len() {
                if idx == line_bytes.len() || line_bytes[idx] == delim {
                    if col_idx >= expected_cols {
                        return Err(("22P04", "extra data after last expected column".into()));
                    }
                    let raw_field = &line[field_start..idx];
                    if !skip_header {
                        if raw_field == self.options.null_string {
                            row.push(Value::Null);
                        } else {
                            let unescaped = unescape_pg_text_field(raw_field)
                                .map_err(|msg| ("22P04", msg.to_string()))?;
                            let val = coerce_copy_cell(unescaped, self.column_types[col_idx])
                                .map_err(|msg| ("22P02", msg))?;
                            row.push(val);
                        }
                    }
                    col_idx += 1;
                    idx += 1;
                    field_start = idx;
                } else if line_bytes[idx] == b'\\' {
                    // Skip the backslash and its escaped byte so an escaped
                    // delimiter never terminates the field prematurely.
                    idx = (idx + 2).min(line_bytes.len());
                } else {
                    idx += 1;
                }
            }
            if col_idx < expected_cols {
                return Err(("22P04", "missing data for a COPY column".into()));
            }
            consumed += advance;
            if skip_header {
                self.header_pending = false;
            } else {
                self.rows.push(row);
            }
        }

        if consumed > 0 {
            self.carry.drain(..consumed);
        }
        Ok(())
    }

    fn drain_csv_records(&mut self, eof: bool) -> Result<(), (&'static str, String)> {
        let delim = self.options.delimiter;
        let quote = self.options.quote;
        let escape = self.options.escape;
        let expected_cols = self.column_names.len();
        let mut consumed = 0usize;
        let mut quoted_buf: Vec<u8> = Vec::new();

        while consumed < self.carry.len() {
            let slice = &self.carry[consumed..];
            // Legacy `\.` end-of-data marker at start of an unquoted record.
            if slice.starts_with(b"\\.") {
                match slice.get(2) {
                    None if eof => {
                        self.eof_marker_seen = true;
                        self.carry.clear();
                        return Ok(());
                    }
                    Some(b'\n') => {
                        self.eof_marker_seen = true;
                        self.carry.clear();
                        return Ok(());
                    }
                    Some(b'\r') => match slice.get(3) {
                        Some(b'\n') => {
                            self.eof_marker_seen = true;
                            self.carry.clear();
                            return Ok(());
                        }
                        None if !eof => break,
                        _ => {
                            self.eof_marker_seen = true;
                            self.carry.clear();
                            return Ok(());
                        }
                    },
                    None => break,
                    _ => {}
                }
            }

            // Try to parse one complete CSV record starting at `slice[0]`.
            let mut pos = 0usize;
            let skip_header = self.header_pending;
            let mut row: Vec<Value> = if skip_header {
                Vec::new()
            } else {
                Vec::with_capacity(expected_cols)
            };
            let mut col_idx = 0usize;
            let mut record_complete = false;

            loop {
                if pos < slice.len() && slice[pos] == quote {
                    pos += 1;
                    // Fast zero-copy path for standard unescaped quoted CSV
                    // fields (e.g. `"note-12345"`): scan straight to closing
                    // quote without copying byte-by-byte into `quoted_buf`.
                    let mut fast_slice: Option<&[u8]> = None;
                    let mut closed = false;
                    if escape == quote {
                        if let Some(rel) = slice[pos..].iter().position(|&b| b == quote) {
                            let close_idx = pos + rel;
                            if close_idx + 1 < slice.len() {
                                if slice[close_idx + 1] != quote {
                                    fast_slice = Some(&slice[pos..close_idx]);
                                    pos = close_idx + 1;
                                    closed = true;
                                }
                            } else if eof {
                                fast_slice = Some(&slice[pos..close_idx]);
                                pos = close_idx + 1;
                                closed = true;
                            }
                        }
                    }
                    if !closed {
                        quoted_buf.clear();
                        while pos < slice.len() {
                            let b = slice[pos];
                            if escape == quote {
                                if b == quote {
                                    if pos + 1 >= slice.len() {
                                        if eof {
                                            pos += 1;
                                            closed = true;
                                            break;
                                        } else {
                                            // Need next byte to disambiguate `""` vs end-of-field.
                                            break;
                                        }
                                    }
                                    if slice[pos + 1] == quote {
                                        quoted_buf.push(quote);
                                        pos += 2;
                                        continue;
                                    }
                                    pos += 1;
                                    closed = true;
                                    break;
                                }
                                quoted_buf.push(b);
                                pos += 1;
                            } else {
                                if b == escape {
                                    if pos + 1 >= slice.len() {
                                        if eof {
                                            return Err((
                                                "22P04",
                                                "unterminated quoted CSV field".into(),
                                            ));
                                        }
                                        break;
                                    }
                                    let next = slice[pos + 1];
                                    // Per PostgreSQL 18 `copyfromparse.c`, CSV ESCAPE
                                    // only escapes QUOTE or ESCAPE itself; before any
                                    // other byte the ESCAPE character stays literal.
                                    if next == quote || next == escape {
                                        quoted_buf.push(next);
                                        pos += 2;
                                    } else {
                                        quoted_buf.push(b);
                                        pos += 1;
                                    }
                                    continue;
                                }
                                if b == quote {
                                    pos += 1;
                                    closed = true;
                                    break;
                                }
                                quoted_buf.push(b);
                                pos += 1;
                            }
                        }
                    }
                    if !closed {
                        if eof {
                            return Err(("22P04", "unterminated quoted CSV field".into()));
                        }
                        break;
                    }
                    let field_bytes = fast_slice.unwrap_or(&quoted_buf);
                    let text = std::str::from_utf8(field_bytes)
                        .map_err(|_| ("22021", "COPY data is not UTF-8".into()))?;
                    if col_idx >= expected_cols {
                        return Err(("22P04", "extra data after last expected column".into()));
                    }
                    if !skip_header {
                        let val = coerce_copy_cell(
                            std::borrow::Cow::Borrowed(text),
                            self.column_types[col_idx],
                        )
                        .map_err(|msg| ("22P02", msg))?;
                        row.push(val);
                    }
                    col_idx += 1;

                    if pos >= slice.len() {
                        if eof {
                            record_complete = true;
                        }
                        break;
                    }
                    match slice[pos] {
                        b if b == delim => {
                            pos += 1;
                            if pos >= slice.len() && !eof {
                                break;
                            }
                            continue;
                        }
                        b'\n' => {
                            pos += 1;
                            record_complete = true;
                            break;
                        }
                        b'\r' => {
                            if pos + 1 >= slice.len() {
                                if eof {
                                    pos += 1;
                                    record_complete = true;
                                }
                                break;
                            }
                            pos += if slice[pos + 1] == b'\n' { 2 } else { 1 };
                            record_complete = true;
                            break;
                        }
                        _ => {
                            return Err(("22P04", "unexpected data after quoted CSV field".into()));
                        }
                    }
                } else {
                    let start = pos;
                    while pos < slice.len()
                        && slice[pos] != delim
                        && slice[pos] != b'\n'
                        && slice[pos] != b'\r'
                    {
                        if slice[pos] == quote {
                            return Err(("22P04", "unexpected quote in CSV field".into()));
                        }
                        pos += 1;
                    }
                    if pos >= slice.len() && !eof {
                        break;
                    }
                    let text = std::str::from_utf8(&slice[start..pos])
                        .map_err(|_| ("22021", "COPY data is not UTF-8".into()))?;
                    if col_idx >= expected_cols {
                        return Err(("22P04", "extra data after last expected column".into()));
                    }
                    if !skip_header {
                        if text == self.options.null_string {
                            row.push(Value::Null);
                        } else {
                            let val = coerce_copy_cell(
                                std::borrow::Cow::Borrowed(text),
                                self.column_types[col_idx],
                            )
                            .map_err(|msg| ("22P02", msg))?;
                            row.push(val);
                        }
                    }
                    col_idx += 1;
                    if pos >= slice.len() {
                        record_complete = true;
                        break;
                    }
                    match slice[pos] {
                        b if b == delim => {
                            pos += 1;
                            if pos >= slice.len() && !eof {
                                break;
                            }
                            continue;
                        }
                        b'\n' => {
                            pos += 1;
                            record_complete = true;
                            break;
                        }
                        b'\r' => {
                            if pos + 1 >= slice.len() {
                                if eof {
                                    pos += 1;
                                    record_complete = true;
                                }
                                break;
                            }
                            pos += if slice[pos + 1] == b'\n' { 2 } else { 1 };
                            record_complete = true;
                            break;
                        }
                        _ => unreachable!(),
                    }
                }
            }

            if !record_complete {
                break;
            }
            if col_idx < expected_cols {
                return Err(("22P04", "missing data for a COPY column".into()));
            }
            consumed += pos;
            if skip_header {
                self.header_pending = false;
            } else {
                self.rows.push(row);
            }
        }

        if consumed > 0 {
            self.carry.drain(..consumed);
        }
        Ok(())
    }
}

async fn import<S: AsyncRead + AsyncWrite + Unpin>(
    stream: &mut S,
    runtime: &RedDBRuntime,
    auth: Option<&PgAuthContext>,
    table: String,
    columns: Vec<String>,
    options: CopyOptions,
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
    if let Err(error) = runtime.check_direct_write() {
        return send_error(stream, "0A000", &error.to_string()).await;
    }
    let validated = execute_with_pg_auth_context(auth, || {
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
        let mut column_types = Vec::with_capacity(columns.len());
        for column in &columns {
            if !seen.insert(column) {
                return Err(RedDBError::Query(format!("invalid COPY column {column:?}")));
            }
            let Some(declared) = contract.declared_columns.iter().find(|c| &c.name == column)
            else {
                return Err(RedDBError::Query(format!("invalid COPY column {column:?}")));
            };
            let declared_base = declared
                .sql_type
                .as_ref()
                .map(|t| t.base_name())
                .unwrap_or_else(|| declared.data_type.to_ascii_uppercase());
            let target_type = match declared_base.as_str() {
                "BIGINT" | "INT8" | "BIGSERIAL" => Some(DataType::BigInt),
                "INTEGER" | "INT" | "INT4" | "SMALLINT" | "INT2" | "SERIAL" => {
                    Some(DataType::Integer)
                }
                "UNSIGNED" | "UINT64" | "UNSIGNED INTEGER" => Some(DataType::UnsignedInteger),
                "FLOAT" | "FLOAT4" | "FLOAT8" | "REAL" | "DOUBLE" | "DOUBLE PRECISION" => {
                    Some(DataType::Float)
                }
                "BOOLEAN" | "BOOL" => Some(DataType::Boolean),
                "TEXT" | "STRING" => Some(DataType::Text),
                _ => None,
            };
            column_types.push(target_type);
        }
        let insert = InsertQuery {
            table: table.clone(),
            entity_type: InsertEntityType::Row,
            columns: columns.clone(),
            values: Vec::new(),
            value_exprs: Vec::new(),
            source: None,
            on_conflict: None,
            returning: None,
            keyword_names: Vec::new(),
            ttl_ms: None,
            expires_at_ms: None,
            with_metadata: Vec::new(),
            auto_embed: None,
            suppress_events: false,
        };
        runtime
            .check_query_privilege(&QueryExpr::Insert(insert))
            .map_err(|error| RedDBError::Query(format!("permission denied: {error}")))?;
        Ok::<_, RedDBError>((columns, column_types))
    });
    let (column_names, column_types) = match validated {
        Ok(pair) => pair,
        Err(error) => {
            return send_error(
                stream,
                classify_sqlstate(&error.to_string()),
                &error.to_string(),
            )
            .await;
        }
    };

    let count = u16::try_from(column_names.len())
        .map_err(|_| PgWireError::Protocol("too many COPY columns".into()))?;
    write_frame(stream, &BackendMessage::CopyIn(count)).await?;
    stream.flush().await?;

    let mut decoder =
        StreamingCopyDecoder::new(std::sync::Arc::new(column_names), column_types, options);
    let mut stream_error: Option<(&'static str, String)> = None;
    let mut discard_buf: Vec<u8> = Vec::new();

    loop {
        let start = if stream_error.is_none() {
            decoder.carry.len()
        } else {
            discard_buf.clear();
            0
        };
        let dst = if stream_error.is_none() {
            &mut decoder.carry
        } else {
            &mut discard_buf
        };
        match read_copy_frame_into(stream, dst).await? {
            CopyFrameKind::CopyData => {
                if stream_error.is_none() {
                    if let Err(err) = decoder.consume_appended(start) {
                        decoder.rows.clear();
                        decoder.carry.clear();
                        stream_error = Some(err);
                    }
                }
            }
            CopyFrameKind::CopyDone => break,
            CopyFrameKind::CopyFail(reason) => {
                let msg = if reason.is_empty() {
                    "COPY canceled by client".to_string()
                } else {
                    format!("COPY canceled by client: {reason}")
                };
                return send_error(stream, "57014", &msg).await;
            }
            CopyFrameKind::Flush | CopyFrameKind::Sync => {}
            CopyFrameKind::Other(b'X') => return Err(PgWireError::Eof),
            CopyFrameKind::Other(_) => {
                return Err(PgWireError::Protocol(
                    "unexpected message during COPY FROM STDIN".into(),
                ));
            }
        }
    }

    if let Some((sqlstate, message)) = stream_error {
        return send_error(stream, sqlstate, &message).await;
    }

    let (column_names, rows) = match decoder.finish() {
        Ok(pair) => pair,
        Err((sqlstate, message)) => return send_error(stream, sqlstate, &message).await,
    };

    let inserted = if rows.is_empty() {
        0
    } else {
        let result = run_runtime_blocking(|| {
            execute_with_pg_auth_context(auth, || {
                runtime
                    .write_under_commit_policy(
                        || {
                            runtime.create_rows_batch_columnar_count(
                                table,
                                column_names,
                                rows,
                                false,
                            )
                        },
                        Result::is_ok,
                    )
                    .and_then(|inserted| inserted)
            })
        });
        match result {
            Ok(n) => n,
            Err(error) => {
                let message = error.to_string();
                return send_error(stream, classify_sqlstate(&message), &message).await;
            }
        }
    };

    write_frame(
        stream,
        &BackendMessage::CommandComplete(format!("COPY {inserted}")),
    )
    .await
}

fn escape_pg_text_bytes(bytes: &[u8], delimiter: u8, out: &mut Vec<u8>) {
    for &b in bytes {
        match b {
            b'\\' => out.extend_from_slice(b"\\\\"),
            b'\t' => out.extend_from_slice(b"\\t"),
            b'\n' => out.extend_from_slice(b"\\n"),
            b'\r' => out.extend_from_slice(b"\\r"),
            0x08 => out.extend_from_slice(b"\\b"),
            0x0C => out.extend_from_slice(b"\\f"),
            0x0B => out.extend_from_slice(b"\\v"),
            c if c == delimiter => {
                out.push(b'\\');
                out.push(c);
            }
            _ => out.push(b),
        }
    }
}

async fn export<S: AsyncWrite + Unpin>(
    stream: &mut S,
    runtime: &RedDBRuntime,
    auth: Option<&PgAuthContext>,
    query: &str,
    options: CopyOptions,
) -> Result<(), PgWireError> {
    let result = run_runtime_blocking(|| {
        execute_with_pg_auth_context(auth, || {
            runtime
                .execute_query_under_commit_policy(query)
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
    if options.header {
        let mut header_line = Vec::new();
        for (i, name) in result.result.columns.iter().enumerate() {
            if i != 0 {
                header_line.push(options.delimiter);
            }
            header_line.extend_from_slice(name.as_bytes());
        }
        header_line.push(b'\n');
        write_frame(stream, &BackendMessage::CopyData(header_line)).await?;
    }
    for row in &result.result.records {
        let mut line = Vec::new();
        for (i, name) in result.result.columns.iter().enumerate() {
            if i != 0 {
                line.push(options.delimiter);
            }
            match options.format {
                CopyFormat::Csv => {
                    if let Some(bytes) = row.get(name).and_then(value_to_pg_wire_bytes) {
                        let quote_byte = options.quote;
                        let escape_byte = options.escape;
                        let needs_quote = bytes.is_empty()
                            || bytes == b"\\."
                            || bytes == options.null_string.as_bytes()
                            || bytes.iter().any(|&c| {
                                c == quote_byte
                                    || c == options.delimiter
                                    || c == b'\r'
                                    || c == b'\n'
                            });
                        if needs_quote {
                            line.push(quote_byte);
                            for byte in bytes {
                                if byte == quote_byte || byte == escape_byte {
                                    line.push(escape_byte);
                                }
                                line.push(byte);
                            }
                            line.push(quote_byte);
                        } else {
                            line.extend(bytes);
                        }
                    } else {
                        line.extend_from_slice(options.null_string.as_bytes());
                    }
                }
                CopyFormat::Text => {
                    if let Some(bytes) = row.get(name).and_then(value_to_pg_wire_bytes) {
                        escape_pg_text_bytes(&bytes, options.delimiter, &mut line);
                    } else {
                        line.extend_from_slice(options.null_string.as_bytes());
                    }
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

    fn decode_with(
        chunks: &[&[u8]],
        cols: &[(&str, Option<DataType>)],
        options: CopyOptions,
    ) -> Result<Vec<Vec<Value>>, (&'static str, String)> {
        let names = std::sync::Arc::new(cols.iter().map(|(n, _)| (*n).to_string()).collect());
        let types = cols.iter().map(|(_, t)| *t).collect();
        let mut dec = StreamingCopyDecoder::new(names, types, options);
        for chunk in chunks {
            dec.push_chunk(chunk)?;
        }
        Ok(dec.finish()?.1)
    }

    #[test]
    fn csv_keeps_null_empty_and_multiline_values_distinct() {
        let cols = [("a", None), ("b", None), ("c", None)];
        let rows = decode_with(
            &[b"1,,\"\"\r\n2,\"a,b\nnext\",\"quoted\"\" text\"\n"],
            &cols,
            CopyOptions::defaults_for(CopyFormat::Csv),
        )
        .expect("valid CSV");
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
            decode_with(
                &[b"\"\\.\"\n\\.\n"],
                &[("a", None)],
                CopyOptions::defaults_for(CopyFormat::Csv)
            )
            .expect("quoted data and legacy end marker"),
            vec![vec![Value::text("\\.")]],
        );
        assert!(decode_with(
            &[b"1,2,3"],
            &[("a", None), ("b", None)],
            CopyOptions::defaults_for(CopyFormat::Csv)
        )
        .is_err());
        assert!(decode_with(
            &[b"1,\"unterminated"],
            &[("a", None), ("b", None)],
            CopyOptions::defaults_for(CopyFormat::Csv)
        )
        .is_err());
    }

    #[test]
    fn text_format_decodes_escapes_nulls_types_and_split_frames() {
        let cols = [
            ("id", Some(DataType::BigInt)),
            ("label", Some(DataType::Text)),
            ("active", Some(DataType::Boolean)),
            ("note", Some(DataType::Text)),
        ];
        // Split right in the middle of a row, escape sequence, and `\N` NULL.
        let chunks: &[&[u8]] = &[
            b"42\thello\\tworld\\n",
            b"line2\tt\t\\N\n99\tback\\\\slash\tf\t\\x41\\102\n\\.\n",
        ];
        let rows = decode_with(chunks, &cols, CopyOptions::defaults_for(CopyFormat::Text))
            .expect("valid text COPY");
        assert_eq!(rows.len(), 2);
        assert_eq!(
            rows[0],
            vec![
                Value::BigInt(42),
                Value::text("hello\tworld\nline2"),
                Value::Boolean(true),
                Value::Null,
            ]
        );
        assert_eq!(
            rows[1],
            vec![
                Value::BigInt(99),
                Value::text("back\\slash"),
                Value::Boolean(false),
                Value::text("AB"),
            ]
        );
    }

    #[test]
    fn parser_accepts_text_default_csv_with_header_and_legacy_syntax() {
        let Some(Ok(CopyCommand::Import {
            table,
            columns,
            options,
        })) = parse("COPY public.ledger (id, amount) FROM STDIN;")
        else {
            panic!("expected default text COPY");
        };
        assert_eq!(table, "ledger");
        assert_eq!(columns, vec!["id", "amount"]);
        assert_eq!(options.format, CopyFormat::Text);
        assert_eq!(options.delimiter, b'\t');
        assert_eq!(options.null_string, "\\N");

        let Some(Ok(CopyCommand::Import { options, .. })) =
            parse("COPY ledger FROM STDIN (FORMAT csv, HEADER true, DELIMITER ';', NULL 'NULL')")
        else {
            panic!("expected CSV COPY with parenthesized options");
        };
        assert_eq!(options.format, CopyFormat::Csv);
        assert!(options.header);
        assert_eq!(options.delimiter, b';');
        assert_eq!(options.null_string, "NULL");

        let Some(Ok(CopyCommand::Import { options, .. })) =
            parse("COPY ledger FROM STDIN WITH CSV HEADER DELIMITER '|' NULL 'NA'")
        else {
            panic!("expected legacy CSV COPY");
        };
        assert_eq!(options.format, CopyFormat::Csv);
        assert!(options.header);
        assert_eq!(options.delimiter, b'|');
        assert_eq!(options.null_string, "NA");

        assert!(matches!(
            parse("COPY ledger FROM STDIN WITH (FORMAT binary)"),
            Some(Err(_))
        ));
    }

    #[test]
    fn csv_header_and_split_quoted_chunks_stream_cleanly() {
        let cols = [
            ("id", Some(DataType::Integer)),
            ("body", Some(DataType::Text)),
        ];
        let mut opts = CopyOptions::defaults_for(CopyFormat::Csv);
        opts.header = true;
        let chunks: &[&[u8]] = &[b"id,body\r\n1,\"hel", b"lo\"\"w", b"orld\"\r\n2,plain\n"];
        let rows = decode_with(chunks, &cols, opts).expect("valid split CSV");
        assert_eq!(rows.len(), 2);
        assert_eq!(
            rows[0],
            vec![Value::Integer(1), Value::text("hello\"world")]
        );
        assert_eq!(rows[1], vec![Value::Integer(2), Value::text("plain")]);
    }

    async fn write_client_frame<W: AsyncWrite + Unpin>(stream: &mut W, tag: u8, payload: &[u8]) {
        let len = u32::try_from(payload.len() + 4).unwrap().to_be_bytes();
        stream.write_all(&[tag]).await.unwrap();
        stream.write_all(&len).await.unwrap();
        stream.write_all(payload).await.unwrap();
        stream.flush().await.unwrap();
    }

    async fn read_backend_tag_and_body<R: AsyncRead + Unpin>(stream: &mut R) -> (u8, Vec<u8>) {
        use tokio::io::AsyncReadExt;
        let mut header = [0u8; 5];
        stream.read_exact(&mut header).await.unwrap();
        let len = u32::from_be_bytes([header[1], header[2], header[3], header[4]]) as usize;
        let mut body = vec![0u8; len - 4];
        stream.read_exact(&mut body).await.unwrap();
        (header[0], body)
    }

    #[tokio::test]
    async fn pgwire_copy_from_stdin_text_csv_copyfail_and_error_drain() {
        let rt = std::sync::Arc::new(RedDBRuntime::in_memory().expect("in_memory"));
        rt.execute_query(
            "CREATE TABLE ledger (id BIGINT PRIMARY KEY, label TEXT NOT NULL, active BOOLEAN)",
        )
        .expect("create table");

        // 1. Default FORMAT text with split frames + NULLs + escapes.
        let (mut client, mut server) = tokio::io::duplex(64 * 1024);
        let rt_clone = std::sync::Arc::clone(&rt);
        let handle_task = tokio::spawn(async move {
            handle(
                &mut server,
                &rt_clone,
                None,
                "COPY public.ledger (id, label, active) FROM STDIN;",
            )
            .await
        });
        let (tag, _) = read_backend_tag_and_body(&mut client).await;
        assert_eq!(tag, b'G', "server must send CopyInResponse");
        write_client_frame(&mut client, b'd', b"1\talpha\\t1\tt\n2\tbe").await;
        write_client_frame(&mut client, b'd', b"ta\t\\N\n").await;
        write_client_frame(&mut client, b'c', b"").await;
        let (tag, body) = read_backend_tag_and_body(&mut client).await;
        assert_eq!(tag, b'C');
        assert_eq!(&body, b"COPY 2\0");
        assert!(handle_task.await.unwrap().unwrap());

        // 2. FORMAT csv with HEADER true.
        let (mut client, mut server) = tokio::io::duplex(64 * 1024);
        let rt_clone = std::sync::Arc::clone(&rt);
        let handle_task = tokio::spawn(async move {
            handle(
                &mut server,
                &rt_clone,
                None,
                "COPY ledger FROM STDIN WITH (FORMAT csv, HEADER true)",
            )
            .await
        });
        assert_eq!(read_backend_tag_and_body(&mut client).await.0, b'G');
        write_client_frame(&mut client, b'd', b"id,label,active\n3,\"gamma,3\",false\n").await;
        write_client_frame(&mut client, b'c', b"").await;
        let (tag, body) = read_backend_tag_and_body(&mut client).await;
        assert_eq!(tag, b'C');
        assert_eq!(&body, b"COPY 1\0");
        assert!(handle_task.await.unwrap().unwrap());

        // 3. CopyFail must roll back atomically (0 rows added).
        let (mut client, mut server) = tokio::io::duplex(64 * 1024);
        let rt_clone = std::sync::Arc::clone(&rt);
        let handle_task = tokio::spawn(async move {
            handle(&mut server, &rt_clone, None, "COPY ledger FROM STDIN").await
        });
        assert_eq!(read_backend_tag_and_body(&mut client).await.0, b'G');
        write_client_frame(&mut client, b'd', b"99\tshould_abort\tt\n").await;
        write_client_frame(&mut client, b'f', b"client aborted\0").await;
        let (tag, body) = read_backend_tag_and_body(&mut client).await;
        assert_eq!(tag, b'E', "CopyFail must yield ErrorResponse");
        assert!(String::from_utf8_lossy(&body).contains("57014"));
        assert!(handle_task.await.unwrap().unwrap());

        // 4. Mid-stream parse error must drain trailing CopyData until CopyDone
        //    and leave 0 rows inserted from the failed COPY.
        let (mut client, mut server) = tokio::io::duplex(64 * 1024);
        let rt_clone = std::sync::Arc::clone(&rt);
        let handle_task = tokio::spawn(async move {
            handle(&mut server, &rt_clone, None, "COPY ledger FROM STDIN").await
        });
        assert_eq!(read_backend_tag_and_body(&mut client).await.0, b'G');
        write_client_frame(&mut client, b'd', b"100\tvalid_row\tt\n101\tmissing_col\n").await;
        write_client_frame(&mut client, b'd', b"102\ttrailing_after_err\tf\n").await;
        write_client_frame(&mut client, b'c', b"").await;
        let (tag, body) = read_backend_tag_and_body(&mut client).await;
        assert_eq!(
            tag, b'E',
            "malformed row must yield ErrorResponse after drain"
        );
        assert!(String::from_utf8_lossy(&body).contains("22P04"));
        assert!(handle_task.await.unwrap().unwrap());

        // Verify only the 3 rows from the two successful COPYs exist.
        let res = rt
            .execute_query("SELECT id, label, active FROM ledger ORDER BY id ASC")
            .expect("select after copy");
        assert_eq!(res.result.records.len(), 3);
        assert_eq!(res.result.records[0].get("id"), Some(&Value::BigInt(1)));
        assert_eq!(
            res.result.records[0].get("label"),
            Some(&Value::text("alpha\t1"))
        );
        assert_eq!(res.result.records[1].get("active"), Some(&Value::Null));
        assert_eq!(
            res.result.records[2].get("label"),
            Some(&Value::text("gamma,3"))
        );
    }

    #[test]
    fn csv_custom_escape_preserves_literal_escape_before_non_quote_chars() {
        let cols = [
            ("id", Some(DataType::Integer)),
            ("val", Some(DataType::Text)),
        ];
        let mut opts = CopyOptions::defaults_for(CopyFormat::Csv);
        opts.escape = b'!';
        let rows = decode_with(
            &[b"1,\"literal!x\"\n2,\"a!\"b\"\n3,\"a!!b\"\n4,\"tail!!\"\n"],
            &cols,
            opts,
        )
        .expect("PG 18 CSV ESCAPE semantics");
        assert_eq!(rows[0], vec![Value::Integer(1), Value::text("literal!x")]);
        assert_eq!(rows[1], vec![Value::Integer(2), Value::text("a\"b")]);
        assert_eq!(rows[2], vec![Value::Integer(3), Value::text("a!b")]);
        assert_eq!(rows[3], vec![Value::Integer(4), Value::text("tail!")]);
    }

    #[test]
    fn text_custom_delimiter_escapes_on_export_and_splits_unescaped_on_import() {
        let cols = [
            ("id", Some(DataType::Integer)),
            ("label", Some(DataType::Text)),
            ("extra", Some(DataType::Text)),
        ];
        let mut opts = CopyOptions::defaults_for(CopyFormat::Text);
        opts.delimiter = b'|';

        // Export must escape `|` as `\|` and `\` as `\\`.
        let mut escaped = Vec::new();
        escape_pg_text_bytes(b"azul|verde", b'|', &mut escaped);
        assert_eq!(escaped, b"azul\\|verde");
        escaped.clear();
        escape_pg_text_bytes(b"azul\\", b'|', &mut escaped);
        assert_eq!(escaped, b"azul\\\\");

        // Import must keep `azul\|verde` in a single column and split `azul\\|verde` into two.
        let rows = decode_with(
            &[b"1|azul\\|verde|ok\n2|azul\\\\|verde\n3|\\N|tail\\|end\n"],
            &cols,
            opts,
        )
        .expect("PG 18 text custom DELIMITER semantics");
        assert_eq!(
            rows[0],
            vec![
                Value::Integer(1),
                Value::text("azul|verde"),
                Value::text("ok")
            ]
        );
        assert_eq!(
            rows[1],
            vec![
                Value::Integer(2),
                Value::text("azul\\"),
                Value::text("verde")
            ]
        );
        assert_eq!(
            rows[2],
            vec![Value::Integer(3), Value::Null, Value::text("tail|end")]
        );
    }

    #[tokio::test]
    async fn pgwire_copy_round_trip_custom_text_delimiter_and_csv_escape() {
        let rt = std::sync::Arc::new(RedDBRuntime::in_memory().expect("in_memory"));
        rt.execute_query("CREATE TABLE items (id BIGINT PRIMARY KEY, status TEXT, note TEXT)")
            .expect("create table");
        rt.execute_query(
            "INSERT INTO items (id, status, note) VALUES \
             (1, 'azul|verde', 'literal!x'), \
             (2, 'back\\slash', 'quote\"and!bang'), \
             (3, 'plain', NULL)",
        )
        .expect("seed rows");

        // 1. Export TEXT with DELIMITER '|' and re-import into a copy table.
        rt.execute_query(
            "CREATE TABLE items_text_rt (id BIGINT PRIMARY KEY, status TEXT, note TEXT)",
        )
        .expect("create text copy table");
        let (mut client, mut server) = tokio::io::duplex(64 * 1024);
        let rt_clone = std::sync::Arc::clone(&rt);
        let export_task = tokio::spawn(async move {
            handle(
                &mut server,
                &rt_clone,
                None,
                "COPY (SELECT id, status, note FROM items ORDER BY id ASC) TO STDOUT WITH (FORMAT text, DELIMITER '|')",
            )
            .await
        });
        assert_eq!(read_backend_tag_and_body(&mut client).await.0, b'H');
        let mut wire_payload = Vec::new();
        loop {
            let (tag, body) = read_backend_tag_and_body(&mut client).await;
            match tag {
                b'd' => wire_payload.extend_from_slice(&body),
                b'c' => break,
                other => panic!("unexpected tag {other}"),
            }
        }
        let (tag, body) = read_backend_tag_and_body(&mut client).await;
        assert_eq!(tag, b'C');
        assert_eq!(&body, b"COPY 3\0");
        assert!(export_task.await.unwrap().unwrap());
        assert!(
            String::from_utf8_lossy(&wire_payload).contains("azul\\|verde"),
            "TEXT export with DELIMITER '|' must escape '|' as '\\|': {:?}",
            String::from_utf8_lossy(&wire_payload)
        );

        let (mut client, mut server) = tokio::io::duplex(64 * 1024);
        let rt_clone = std::sync::Arc::clone(&rt);
        let import_task = tokio::spawn(async move {
            handle(
                &mut server,
                &rt_clone,
                None,
                "COPY items_text_rt (id, status, note) FROM STDIN WITH (FORMAT text, DELIMITER '|')",
            )
            .await
        });
        assert_eq!(read_backend_tag_and_body(&mut client).await.0, b'G');
        write_client_frame(&mut client, b'd', &wire_payload).await;
        write_client_frame(&mut client, b'c', b"").await;
        let (tag, body) = read_backend_tag_and_body(&mut client).await;
        assert_eq!(tag, b'C');
        assert_eq!(&body, b"COPY 3\0");
        assert!(import_task.await.unwrap().unwrap());

        let got = rt
            .execute_query("SELECT id, status, note FROM items_text_rt ORDER BY id ASC")
            .expect("select round-trip text");
        assert_eq!(got.result.records.len(), 3);
        assert_eq!(
            got.result.records[0].get("status"),
            Some(&Value::text("azul|verde"))
        );
        assert_eq!(
            got.result.records[0].get("note"),
            Some(&Value::text("literal!x"))
        );
        assert_eq!(
            got.result.records[1].get("status"),
            Some(&Value::text("back\\slash"))
        );
        assert_eq!(
            got.result.records[1].get("note"),
            Some(&Value::text("quote\"and!bang"))
        );
        assert_eq!(got.result.records[2].get("note"), Some(&Value::Null));

        // 2. Import CSV with ESCAPE '!' containing quoted `"literal!x"` and `"quote!"and!!bang"`.
        rt.execute_query(
            "CREATE TABLE items_csv_rt (id BIGINT PRIMARY KEY, status TEXT, note TEXT)",
        )
        .expect("create csv copy table");
        let (mut client, mut server) = tokio::io::duplex(64 * 1024);
        let rt_clone = std::sync::Arc::clone(&rt);
        let csv_task = tokio::spawn(async move {
            handle(
                &mut server,
                &rt_clone,
                None,
                "COPY items_csv_rt (id, status, note) FROM STDIN WITH (FORMAT csv, QUOTE '\"', ESCAPE '!')",
            )
            .await
        });
        assert_eq!(read_backend_tag_and_body(&mut client).await.0, b'G');
        write_client_frame(
            &mut client,
            b'd',
            b"1,\"ok\",\"literal!x\"\n2,\"ok\",\"quote!\"and!!bang\"\n",
        )
        .await;
        write_client_frame(&mut client, b'c', b"").await;
        let (tag, body) = read_backend_tag_and_body(&mut client).await;
        assert_eq!(tag, b'C');
        assert_eq!(&body, b"COPY 2\0");
        assert!(csv_task.await.unwrap().unwrap());

        let got_csv = rt
            .execute_query("SELECT id, note FROM items_csv_rt ORDER BY id ASC")
            .expect("select round-trip csv");
        assert_eq!(got_csv.result.records.len(), 2);
        assert_eq!(
            got_csv.result.records[0].get("note"),
            Some(&Value::text("literal!x"))
        );
        assert_eq!(
            got_csv.result.records[1].get("note"),
            Some(&Value::text("quote\"and!bang"))
        );
    }
}
