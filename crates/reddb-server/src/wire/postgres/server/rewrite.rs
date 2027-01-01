use super::super::types::PgOid;
use crate::runtime::RedDBRuntime;
use reddb_rql::ast::{QueryExpr, TableSource};

pub(super) struct PgLockingSelect<'a> {
    pub(super) body: &'a str,
    pub(super) relation: Option<String>,
    pub(super) nowait: bool,
}

#[inline]
pub(super) fn first_sql_word(sql: &str) -> &str {
    sql.trim_start()
        .split(|c: char| !c.is_ascii_alphanumeric() && c != '_')
        .next()
        .unwrap_or("")
}

pub(super) fn locking_select(sql: &str) -> Option<PgLockingSelect<'_>> {
    use reddb_rql::lexer::{Lexer, Token};
    let sql = sql.trim().trim_end_matches(';').trim_end();
    if !sql.get(..6)?.eq_ignore_ascii_case("select")
        || !sql
            .as_bytes()
            .windows(3)
            .any(|word| word.eq_ignore_ascii_case(b"for"))
    {
        return None;
    }
    let tokens = Lexer::new(sql).tokenize().ok()?;
    let (_, mut tokens) = tokens.split_last()?;
    let nowait =
        matches!(&tokens.last()?.token, Token::Ident(word) if word.eq_ignore_ascii_case("NOWAIT"));
    if nowait {
        tokens = &tokens[..tokens.len() - 1];
    }
    let relation = match tokens {
        [rest @ .., of, name] if of.token == Token::Of => {
            let name = pg_ident_name(&name.token)?;
            tokens = rest;
            Some(name)
        }
        _ => None,
    };
    let prefix = match tokens {
        [.., prefix, no, key, strength]
            if prefix.token == Token::For
                && matches!(&no.token, Token::Ident(word) if word.eq_ignore_ascii_case("NO"))
                && key.token == Token::Key
                && strength.token == Token::Update =>
        {
            prefix
        }
        [.., prefix, strength] if prefix.token == Token::For && strength.token == Token::Update => {
            prefix
        }
        _ => return None,
    };
    Some(PgLockingSelect {
        body: &sql[..prefix.start.offset as usize],
        relation,
        nowait,
    })
}

pub(super) fn pg_scalar_select_param_index(sql: &str) -> Option<usize> {
    let trimmed = sql.trim().trim_end_matches(';').trim();
    if !trimmed.get(..7)?.eq_ignore_ascii_case("select ") {
        return None;
    }
    let body = &trimmed[7..];
    let param = if body
        .get(..5)
        .is_some_and(|s| s.eq_ignore_ascii_case("cast("))
    {
        let inner = body[5..].strip_suffix(')')?;
        let end = inner
            .as_bytes()
            .windows(4)
            .position(|s| s.eq_ignore_ascii_case(b" as "))?;
        &inner[..end]
    } else {
        body.trim()
    };
    let digits = param.strip_prefix('$')?;
    let n = digits.parse::<usize>().ok()?;
    n.checked_sub(1)
}

fn skip_pg_single_quoted_string(bytes: &[u8], mut pos: usize) -> usize {
    pos += 1;
    while pos < bytes.len() {
        if bytes[pos] == b'\'' {
            pos += 1;
            if pos < bytes.len() && bytes[pos] == b'\'' {
                pos += 1;
                continue;
            }
            break;
        }
        pos += 1;
    }
    pos
}

fn for_each_pg_param_cast(sql: &str, mut f: impl FnMut(usize, usize, usize, usize)) {
    let bytes = sql.as_bytes();
    let mut pos = 0;
    while pos < bytes.len() {
        if bytes[pos] == b'\'' {
            pos = skip_pg_single_quoted_string(bytes, pos);
            continue;
        }
        if bytes[pos] != b'$' {
            pos += 1;
            continue;
        }
        let param_start = pos;
        pos += 1;
        let digits_start = pos;
        while pos < bytes.len() && bytes[pos].is_ascii_digit() {
            pos += 1;
        }
        if digits_start == pos {
            continue;
        }
        if pos + 2 <= bytes.len() && &bytes[pos..pos + 2] == b"::" {
            let param_end = pos;
            pos += 2;
            let type_start = pos;
            pos = pg_parameter_cast_end(bytes, pos);
            if type_start != pos {
                f(param_start, param_end, type_start, pos);
            }
        }
    }
}

pub(crate) fn rewrite_pg_parameter_casts(sql: &str) -> String {
    let mut out = String::with_capacity(sql.len());
    let mut cursor = 0;
    for_each_pg_param_cast(sql, |param_start, param_end, _, cast_end| {
        out.push_str(&sql[cursor..param_start]);
        out.push_str(&sql[param_start..param_end]);
        cursor = cast_end;
    });
    out.push_str(&sql[cursor..]);
    out
}

pub(crate) fn infer_pg_cast_param_type_oids(sql: &str) -> Vec<(usize, u32)> {
    let mut out = Vec::new();
    for_each_pg_param_cast(sql, |param_start, param_end, type_start, cast_end| {
        if let Some(idx) = sql[param_start + 1..param_end]
            .parse::<usize>()
            .ok()
            .and_then(|i| i.checked_sub(1))
        {
            if let Some(oid) = pg_cast_type_oid(&sql[type_start..cast_end]) {
                out.push((idx, oid));
            }
        }
    });
    out
}

fn match_ascii_keyword_word(bytes: &[u8], mut pos: usize, word: &[u8]) -> Option<usize> {
    let ws_start = pos;
    while pos < bytes.len() && bytes[pos].is_ascii_whitespace() {
        pos += 1;
    }
    if pos == ws_start || pos + word.len() > bytes.len() {
        return None;
    }
    if !bytes[pos..pos + word.len()].eq_ignore_ascii_case(word) {
        return None;
    }
    let after = pos + word.len();
    if after < bytes.len() && (bytes[after].is_ascii_alphanumeric() || bytes[after] == b'_') {
        return None;
    }
    Some(after)
}

fn pg_parameter_cast_end(bytes: &[u8], mut pos: usize) -> usize {
    let start = pos;
    while pos < bytes.len()
        && (bytes[pos].is_ascii_alphanumeric() || matches!(bytes[pos], b'_' | b'.'))
    {
        pos += 1;
    }
    if pos == start {
        return pos;
    }
    let head = &bytes[start..pos];
    let short_head = head.rsplit(|b| *b == b'.').next().unwrap_or(head);
    if short_head.eq_ignore_ascii_case(b"double") {
        if let Some(next) = match_ascii_keyword_word(bytes, pos, b"precision") {
            pos = next;
        }
    } else if short_head.eq_ignore_ascii_case(b"character") {
        if let Some(next) = match_ascii_keyword_word(bytes, pos, b"varying") {
            pos = next;
        }
    }
    if pos < bytes.len() && bytes[pos] == b'(' {
        let mut scan = pos + 1;
        let mut saw_digit = false;
        while scan < bytes.len() {
            match bytes[scan] {
                b'0'..=b'9' => {
                    saw_digit = true;
                    scan += 1;
                }
                b',' | b' ' | b'\t' => scan += 1,
                b')' if saw_digit => {
                    pos = scan + 1;
                    break;
                }
                _ => break,
            }
        }
    }
    if short_head.eq_ignore_ascii_case(b"timestamp") || short_head.eq_ignore_ascii_case(b"time") {
        if let Some(after_q) = match_ascii_keyword_word(bytes, pos, b"with")
            .or_else(|| match_ascii_keyword_word(bytes, pos, b"without"))
        {
            if let Some(after_time) = match_ascii_keyword_word(bytes, after_q, b"time") {
                if let Some(after_zone) = match_ascii_keyword_word(bytes, after_time, b"zone") {
                    pos = after_zone;
                }
            }
        }
    }
    if bytes[pos..].starts_with(b"[]") {
        pos += 2;
    }
    pos
}

pub(in crate::wire::postgres) fn pg_cast_type_oid(ty: &str) -> Option<u32> {
    let trimmed = ty.trim();
    if let Some(element) = trimmed.strip_suffix("[]") {
        return super::super::types::pg_array_oid(pg_cast_type_oid(element)?);
    }
    let parsed = reddb_types::SqlTypeName::parse_declared(trimmed);
    let normalized = parsed
        .name
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .to_ascii_lowercase();
    let short = normalized.rsplit('.').next().unwrap_or(normalized.as_str());
    let oid = match short {
        "bool" | "boolean" => PgOid::Bool,
        "int2" | "smallint" | "smallserial" | "serial2" => PgOid::Int2,
        "int" | "int4" | "integer" | "serial" | "serial4" => PgOid::Int4,
        "int8" | "bigint" | "bigserial" | "serial8" => PgOid::Int8,
        "float4" | "real" => PgOid::Float4,
        "float" | "float8" | "double" | "double precision" | "doubleprecision" => PgOid::Float8,
        "numeric" | "decimal" => PgOid::Numeric,
        "bytea" | "blob" | "bytes" => PgOid::Bytea,
        "json" => PgOid::Json,
        "jsonb" => PgOid::Jsonb,
        "text" | "string" => PgOid::Text,
        "varchar" | "character varying" | "char" | "character" | "bpchar" => PgOid::Varchar,
        "uuid" => PgOid::Uuid,
        "date" => PgOid::Date,
        "time" | "time without time zone" | "time with time zone" | "timetz" => PgOid::Time,
        "timestamp" | "timestamp without time zone" => PgOid::Timestamp,
        "timestamptz"
        | "timestampz"
        | "timestamp with time zone"
        | "timestamp_ms"
        | "timestampms" => PgOid::TimestampTz,
        "vector" => PgOid::Vector,
        _ => return None,
    };
    Some(oid.as_u32())
}

pub(crate) fn is_row_returning_query(sql: &str) -> bool {
    let s = sql.trim_start();
    ["select", "with", "ask", "search", "vector", "hybrid"]
        .iter()
        .any(|p| s.get(..p.len()).is_some_and(|h| h.eq_ignore_ascii_case(p)))
}

pub(super) fn is_ask_query(sql: &str) -> bool {
    sql.trim_start()
        .get(..3)
        .is_some_and(|h| h.eq_ignore_ascii_case("ask"))
}

pub(super) fn pg_ident_name(token: &reddb_rql::Token) -> Option<String> {
    match token {
        reddb_rql::Token::Ident(n) => Some(n.to_ascii_lowercase()),
        reddb_rql::Token::QuotedIdent(n) => Some(n.clone()),
        _ => None,
    }
}

fn pg_quote_ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

fn pg_quoted_table_cols(
    rt: &RedDBRuntime,
    table: &str,
    qual: Option<&str>,
    allow_empty: bool,
) -> Option<String> {
    let contract = rt.db().collection_contract_arc(table)?;
    let cols = &contract.table_def.as_ref()?.columns;
    if !allow_empty && cols.is_empty() {
        return None;
    }
    let pfx = qual
        .map(|q| format!("{}.", pg_quote_ident(q)))
        .unwrap_or_default();
    Some(
        cols.iter()
            .map(|c| format!("{pfx}{}", pg_quote_ident(&c.name)))
            .collect::<Vec<_>>()
            .join(", "),
    )
}

#[inline]
fn may_have_select_wildcard(sql: &str) -> bool {
    let bytes = sql.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'*' {
            let mut prev = i;
            while prev > 0 && bytes[prev - 1].is_ascii_whitespace() {
                prev -= 1;
            }
            let mut next = i + 1;
            while next < bytes.len() && bytes[next].is_ascii_whitespace() {
                next += 1;
            }
            let is_paren_star =
                prev > 0 && bytes[prev - 1] == b'(' && next < bytes.len() && bytes[next] == b')';
            if !is_paren_star {
                return true;
            }
        }
        i += 1;
    }
    false
}

pub(super) fn pg_expand_sql(rt: &RedDBRuntime, sql: &str) -> Option<String> {
    pg_insert_columns(rt, sql).or_else(|| pg_expand_select_wildcards(rt, sql))
}

pub(super) fn pg_expand_select_wildcards(rt: &RedDBRuntime, sql: &str) -> Option<String> {
    if !may_have_select_wildcard(sql) {
        return None;
    }
    pg_declared_table_star(rt, sql).or_else(|| pg_qualified_wildcards(rt, sql))
}

pub(super) fn pg_insert_columns(runtime: &RedDBRuntime, sql: &str) -> Option<String> {
    use reddb_rql::{Lexer, Token};
    if !sql
        .get(..6)
        .is_some_and(|p| p.eq_ignore_ascii_case("insert"))
    {
        return None;
    }
    let rest = sql[6..].trim_start();
    if let Some(after_into) = rest
        .get(..4)
        .filter(|p| p.eq_ignore_ascii_case("into"))
        .map(|_| rest[4..].trim_start())
    {
        if after_into
            .as_bytes()
            .first()
            .is_some_and(|b| b.is_ascii_alphabetic() || *b == b'_')
        {
            let id_end = after_into
                .bytes()
                .position(|b| !(b.is_ascii_alphanumeric() || b == b'_' || b == b'.'))
                .unwrap_or(after_into.len());
            if after_into[id_end..].trim_start().starts_with('(') {
                return None;
            }
        }
    }
    let mut tokens = Lexer::new(sql);
    if tokens.next_token().ok()?.token != Token::Insert
        || tokens.next_token().ok()?.token != Token::Into
    {
        return None;
    }
    let name = pg_ident_name(&tokens.next_token().ok()?.token)?;
    let values = tokens.next_token().ok()?;
    if values.token != Token::Values {
        return None;
    }
    let columns = pg_quoted_table_cols(runtime, &name, None, true)?;
    let (prefix, suffix) = sql.split_at_checked(values.start.offset as usize)?;
    Some(format!("{prefix}({columns}) {suffix}"))
}

fn pg_declared_table_star(runtime: &RedDBRuntime, sql: &str) -> Option<String> {
    use reddb_rql::{Lexer, Token};
    if !may_have_select_wildcard(sql) || locking_select(sql).is_some() {
        return None;
    }
    let tokens = Lexer::new(sql).tokenize().ok()?;
    let [select, star, from, ..] = tokens.as_slice() else {
        return None;
    };
    if select.token != Token::Select || star.token != Token::Star || from.token != Token::From {
        return None;
    }
    let QueryExpr::Table(query) = reddb_rql::modes::parse_multi(sql).ok()? else {
        return None;
    };
    if !matches!(query.source, None | Some(TableSource::Name(_))) {
        return None;
    }
    let projection = pg_quoted_table_cols(runtime, &query.table, None, false)?;
    let mut expanded = sql.to_owned();
    expanded.replace_range(
        star.start.offset as usize..star.end.offset as usize,
        &projection,
    );
    Some(expanded)
}

fn pg_qualified_wildcards(runtime: &RedDBRuntime, sql: &str) -> Option<String> {
    use reddb_rql::{Lexer, Token};
    if !may_have_select_wildcard(sql) {
        return None;
    }
    let tokens = Lexer::new(sql).tokenize().ok()?;
    if !matches!(tokens.first()?.token, Token::Select) {
        return None;
    }
    let mut depth = 0usize;
    let mut stars = Vec::new();
    for parts in tokens.windows(5) {
        let [previous, name, dot, star, next] = parts else {
            continue;
        };
        match previous.token {
            Token::LParen => depth = depth.checked_add(1)?,
            Token::RParen => depth = depth.checked_sub(1)?,
            Token::From if depth == 0 => break,
            _ => {}
        }
        if depth != 0
            || !matches!(
                previous.token,
                Token::Select | Token::Distinct | Token::Comma
            )
            || dot.token != Token::Dot
            || star.token != Token::Star
            || !matches!(next.token, Token::Comma | Token::From)
        {
            continue;
        }
        let Some(qualifier) = pg_ident_name(&name.token) else {
            continue;
        };
        stars.push((
            name.start.offset as usize..star.end.offset as usize,
            qualifier,
        ));
    }
    if stars.is_empty() {
        return None;
    }
    let mut shape_sql = sql.to_owned();
    for (span, _) in stars.iter().rev() {
        shape_sql.replace_range(span.clone(), "1");
    }
    let syntax = locking_select(&shape_sql).map_or(shape_sql.as_str(), |lock| lock.body);
    let shape = reddb_rql::modes::parse_multi(syntax).ok()?;
    let mut nodes = vec![&shape];
    let mut inputs = Vec::new();
    while let Some(node) = nodes.pop() {
        match node {
            QueryExpr::Join(join) => nodes.extend([join.left.as_ref(), join.right.as_ref()]),
            QueryExpr::Table(t) if matches!(t.source, None | Some(TableSource::Name(_))) => {
                inputs.push(t)
            }
            _ => return None,
        }
    }
    let mut output = sql.to_owned();
    for (span, qualifier) in stars.into_iter().rev() {
        let mut matches = inputs
            .iter()
            .filter(|table| table.alias.as_ref().unwrap_or(&table.table) == &qualifier);
        let table = matches.next()?;
        if matches.next().is_some() {
            return None;
        }
        let columns = pg_quoted_table_cols(runtime, &table.table, Some(&qualifier), false)?;
        output.replace_range(span, &columns);
    }
    Some(output)
}

pub(crate) fn pg_query_body(mut sql: &str) -> Result<&str, &'static str> {
    loop {
        sql = sql.trim_start_matches(|c: char| c.is_ascii_whitespace() || c == ';');
        if let Some(comment) = sql.strip_prefix("--") {
            sql = comment.find(['\r', '\n']).map_or("", |end| &comment[end..]);
        } else if let Some(comment) = sql.strip_prefix("/*") {
            let bytes = comment.as_bytes();
            let mut depth = 1;
            let mut pos = 0;
            while depth > 0 {
                match bytes.get(pos..pos + 2) {
                    Some(b"/*") => {
                        depth += 1;
                        pos += 2;
                    }
                    Some(b"*/") => {
                        depth -= 1;
                        pos += 2;
                    }
                    Some(_) => pos += 1,
                    None => return Err("unterminated /* comment"),
                }
            }
            sql = &comment[pos..];
        } else {
            return Ok(sql);
        }
    }
}

pub(crate) fn pg_prepared_body(sql: &str) -> Result<&str, &'static str> {
    let query = pg_query_body(sql)?;
    if !query.contains(';') {
        return Ok(query);
    }
    let statements = pg_query_statements(query);
    if let [statement] = statements.as_slice() {
        Ok(statement.trim_end())
    } else {
        Err("cannot insert multiple commands into a prepared statement")
    }
}

pub(crate) fn pg_query_statements<'a>(body: &'a str) -> Vec<&'a str> {
    let mut statements = Vec::new();
    let mut push = |slice: Option<&'a str>| {
        if let Some(stmt) = slice.filter(|s| !pg_query_body(s).is_ok_and(str::is_empty)) {
            statements.push(stmt);
        }
    };
    if body.contains(';') {
        if let Ok(tokens) = reddb_rql::Lexer::new(body).tokenize() {
            let mut start = 0;
            for token in tokens {
                if token.token == reddb_rql::Token::Semi {
                    let end = token.start.offset as usize;
                    push(body.get(start..end));
                    start = end + 1;
                }
            }
            push(body.get(start..));
        }
    }
    if statements.is_empty() {
        statements.push(body);
    }
    statements
}

pub(super) fn sets_local_tenant(sql: &str) -> bool {
    let trimmed = sql.trim_start();
    if !trimmed
        .get(..3)
        .is_some_and(|p| p.eq_ignore_ascii_case("set"))
    {
        return false;
    }
    !matches!(
        crate::runtime::impl_core::parse_set_local_tenant(sql),
        Ok(None)
    )
}

pub(crate) fn is_reddb_set(sql: &str) -> bool {
    let mut lexer = reddb_rql::Lexer::new(sql);
    let mut word = || {
        lexer
            .next_token()
            .map(|token| token.token.to_string().to_ascii_uppercase())
            .unwrap_or_default()
    };
    if word() != "SET" {
        return false;
    }
    match word().as_str() {
        "CONFIG" | "SECRET" | "KV" => true,
        "LOCAL" => word() == "TENANT",
        _ => false,
    }
}

pub(crate) fn pg_session_compat_command_tag(sql: &str) -> Option<&'static str> {
    let trimmed = sql.trim().trim_end_matches(';');
    if trimmed
        .get(..4)
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case("set "))
        && !is_reddb_set(sql)
    {
        return Some("SET");
    }
    None
}

pub(crate) fn parse_pg_bool_setting(value: Option<&str>) -> bool {
    value.map(str::trim).is_some_and(|raw| {
        raw.eq_ignore_ascii_case("on")
            || raw.eq_ignore_ascii_case("true")
            || raw == "1"
            || raw.eq_ignore_ascii_case("yes")
    })
}

pub(super) fn is_pg_copy_from(sql: &str) -> bool {
    use reddb_rql::{Lexer, Token};
    if !first_sql_word(sql).eq_ignore_ascii_case("COPY") {
        return false;
    }
    Lexer::new(sql).tokenize().is_ok_and(|tokens| {
        tokens.first().is_some_and(|t| {
            matches!(&t.token, Token::Ident(w) if w.eq_ignore_ascii_case("COPY"))
                || t.token.to_string().eq_ignore_ascii_case("COPY")
        }) && tokens.iter().any(|t| t.token == Token::From)
    })
}

pub(super) fn is_pg_publication_ddl(sql: &str) -> bool {
    use reddb_rql::{Lexer, Token};
    let first = first_sql_word(sql);
    if !(first.eq_ignore_ascii_case("CREATE")
        || first.eq_ignore_ascii_case("DROP")
        || first.eq_ignore_ascii_case("ALTER"))
    {
        return false;
    }
    Lexer::new(sql).tokenize().is_ok_and(|tokens| {
        tokens
            .first()
            .is_some_and(|t| matches!(t.token, Token::Create | Token::Drop | Token::Alter))
            && tokens.iter().any(
                |t| matches!(&t.token, Token::Ident(w) if w.eq_ignore_ascii_case("PUBLICATION")),
            )
    })
}
