//! Conservative client classification. Unknown SQL stays on the writer.

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SqlRoute {
    Replica,
    Primary,
    Begin,
    End,
    Session,
}

pub fn sql_route(sql: &str) -> SqlRoute {
    let Some(mut tokens) = sql_tokens(sql) else {
        return SqlRoute::Primary;
    };
    if tokens.last().is_some_and(|token| token == ";") {
        tokens.pop();
    }
    let Some(first) = tokens.first().map(String::as_str) else {
        return SqlRoute::Primary;
    };
    if first == "BEGIN"
        || first == "START" && tokens.get(1).is_some_and(|token| token == "TRANSACTION")
    {
        return SqlRoute::Begin;
    }
    if matches!(first, "SET" | "USE" | "PREPARE" | "DECLARE" | "LISTEN") {
        return SqlRoute::Session;
    }
    if tokens.iter().any(|token| token == ";") {
        return SqlRoute::Session;
    }
    if matches!(first, "COMMIT" | "ROLLBACK") && tokens.iter().any(|token| token == "CHAIN") {
        return SqlRoute::Begin;
    }
    if first == "COMMIT" || first == "ROLLBACK" && !tokens.iter().any(|token| token == "TO") {
        return SqlRoute::End;
    }
    if first == "KV" {
        return if is_strict_readonly_kv_query(sql) {
            SqlRoute::Replica
        } else {
            SqlRoute::Primary
        };
    }
    if first != "SELECT" {
        return SqlRoute::Primary;
    }
    for (index, token) in tokens.iter().enumerate() {
        if matches!(
            token.as_str(),
            "INSERT"
                | "UPDATE"
                | "DELETE"
                | "CREATE"
                | "ALTER"
                | "DROP"
                | "INTO"
                | "FOR"
                | "LOCK"
                | "CALL"
                | "EXECUTE"
                | "SET"
                | "QUEUE"
                | "COPY"
                | "["
                | "]"
        ) {
            return SqlRoute::Primary;
        }
        if tokens.get(index + 1).is_some_and(|next| next == "(")
            && token
                .as_bytes()
                .first()
                .is_some_and(|byte| byte.is_ascii_alphabetic() || *byte == b'_' || *byte == b'#')
            && !matches!(
                token.as_str(),
                "COUNT"
                    | "SUM"
                    | "MIN"
                    | "MAX"
                    | "AVG"
                    | "LOWER"
                    | "UPPER"
                    | "LENGTH"
                    | "COALESCE"
                    | "ABS"
                    | "ROUND"
                    | "CAST"
                    | "IN"
                    | "EXISTS"
                    | "SELECT"
                    | "WHERE"
                    | "AND"
                    | "OR"
                    | "NOT"
                    | "FROM"
                    | "#value"
            )
        {
            return SqlRoute::Primary;
        }
    }
    SqlRoute::Replica
}

fn sql_tokens(sql: &str) -> Option<Vec<String>> {
    if sql.len() > 1_048_576 {
        return None;
    }
    let bytes = sql.as_bytes();
    let mut index = 0;
    let mut tokens = Vec::new();
    while index < bytes.len() {
        let byte = bytes[index];
        if byte.is_ascii_whitespace() {
            index += 1;
            continue;
        }
        if bytes[index..].starts_with(b"--") {
            index += 2;
            while index < bytes.len() && bytes[index] != b'\n' {
                index += 1;
            }
            continue;
        }
        if bytes[index..].starts_with(b"/*") {
            let mut depth = 1;
            index += 2;
            while index < bytes.len() && depth > 0 {
                if bytes[index..].starts_with(b"/*") {
                    depth += 1;
                    index += 2;
                } else if bytes[index..].starts_with(b"*/") {
                    depth -= 1;
                    index += 2;
                } else {
                    index += 1;
                }
                if depth > 64 {
                    return None;
                }
            }
            if depth != 0 {
                return None;
            }
            continue;
        }
        if matches!(byte, b'\'' | b'"' | b'`') {
            index += 1;
            let mut closed = false;
            while index < bytes.len() {
                if bytes[index] == b'\\' {
                    return None;
                }
                let current = bytes[index];
                index += 1;
                if current == byte {
                    if bytes.get(index) == Some(&byte) {
                        index += 1;
                        continue;
                    }
                    closed = true;
                    break;
                }
            }
            if !closed {
                return None;
            }
            tokens.push(
                if byte == b'\'' {
                    "#value"
                } else {
                    "#identifier"
                }
                .to_string(),
            );
            continue;
        }
        if byte.is_ascii_alphabetic() || byte == b'_' {
            let start = index;
            index += 1;
            while index < bytes.len()
                && (bytes[index].is_ascii_alphanumeric() || bytes[index] == b'_')
            {
                index += 1;
            }
            tokens.push(sql[start..index].to_ascii_uppercase());
        } else if byte.is_ascii() {
            tokens.push(char::from(byte).to_string());
            index += 1;
        } else {
            return None;
        }
    }
    Some(tokens)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum KvToken<'a> {
    /// Unquoted ASCII identifier or keyword: `[A-Za-z_][A-Za-z0-9_]*`.
    Ident(&'a str),
    /// Single-quoted string literal `'...'` (`''` escape allowed, no `\`, no NUL).
    /// Carries the raw inner slice between the outer quotes.
    SingleQuoted(&'a str),
    /// Double-quoted identifier `"..."` (`""` escape allowed, no `\`, no NUL,
    /// nonempty and without empty or `*` dot-separated segments).
    /// Carries the raw inner slice between the outer quotes.
    DoubleQuoted(&'a str),
    /// Non-negative ASCII integer literal `[0-9]+`.
    Uint(&'a str),
    /// `.`
    Dot,
    /// `;`
    Semi,
}

/// Strict raw-input lexer for read-only `KV GET` and `KV LIST` routing (`B-68`).
///
/// Unlike [`sql_tokens`], this lexer never drops comments, never folds quoted
/// literals, never splits multi-digit numbers, and fails closed (`None`) on any
/// punctuation, placeholder (`$`, `?`), comment (`--`, `/*`), backslash escape,
/// backtick, NUL byte, or non-ASCII byte outside quoted literals.
fn kv_read_tokens(sql: &str) -> Option<Vec<KvToken<'_>>> {
    if sql.len() > 1_048_576 {
        return None;
    }
    let bytes = sql.as_bytes();
    let mut index = 0;
    let mut tokens = Vec::new();
    while index < bytes.len() {
        let byte = bytes[index];
        if byte.is_ascii_whitespace() {
            index += 1;
            continue;
        }
        if byte == b'.' {
            tokens.push(KvToken::Dot);
            index += 1;
            continue;
        }
        if byte == b';' {
            tokens.push(KvToken::Semi);
            index += 1;
            continue;
        }
        if byte == b'\'' || byte == b'"' {
            let quote = byte;
            let inner_start = index + 1;
            index += 1;
            let mut closed_at = None;
            while index < bytes.len() {
                let current = bytes[index];
                if current == b'\\' || current == 0 {
                    return None;
                }
                if current == quote {
                    if bytes.get(index + 1) == Some(&quote) {
                        index += 2;
                        continue;
                    }
                    closed_at = Some(index);
                    index += 1;
                    break;
                }
                index += 1;
            }
            let end = closed_at?;
            let inner = &sql[inner_start..end];
            if quote == b'\'' {
                tokens.push(KvToken::SingleQuoted(inner));
            } else {
                let unescaped = unescape_doubled_quote(inner, '"');
                if unescaped.is_empty()
                    || unescaped.contains('\0')
                    || unescaped
                        .split('.')
                        .any(|part| part.is_empty() || part == "*")
                {
                    return None;
                }
                tokens.push(KvToken::DoubleQuoted(inner));
            }
            continue;
        }
        if byte.is_ascii_digit() {
            let start = index;
            index += 1;
            while index < bytes.len() && bytes[index].is_ascii_digit() {
                index += 1;
            }
            // Reject malformed tokens like `10abc`, `1e5`, `10_000`.
            if bytes
                .get(index)
                .is_some_and(|next| next.is_ascii_alphabetic() || *next == b'_')
            {
                return None;
            }
            tokens.push(KvToken::Uint(&sql[start..index]));
            continue;
        }
        if byte.is_ascii_alphabetic() || byte == b'_' {
            let start = index;
            index += 1;
            while index < bytes.len()
                && (bytes[index].is_ascii_alphanumeric() || bytes[index] == b'_')
            {
                index += 1;
            }
            tokens.push(KvToken::Ident(&sql[start..index]));
            continue;
        }
        // Fail closed on any comment starter (`--`, `/*`), operator (`=`, `:`),
        // placeholder (`$`, `?`), wildcard (`*`), bracket, backtick, or non-ASCII.
        return None;
    }
    Some(tokens)
}

fn unescape_doubled_quote(raw: &str, quote: char) -> String {
    let mut doubled = [0u8; 2];
    let byte = quote as u8;
    doubled[0] = byte;
    doubled[1] = byte;
    let needle = std::str::from_utf8(&doubled).expect("ASCII quote");
    let mut single = [0u8; 1];
    single[0] = byte;
    let replacement = std::str::from_utf8(&single).expect("ASCII quote");
    if raw.contains(needle) {
        raw.replace(needle, replacement)
    } else {
        raw.to_string()
    }
}

/// Mirror `impl_kv::is_red_config_name` plus the reserved `red.*` system namespace
/// (`red.config`, `red.vault`, `red.secret`, `red.secrets`, `red_config`) so
/// reserved system collections always fail closed to the primary.
fn is_reserved_kv_collection(collection: &str) -> bool {
    let normalized = collection.trim().trim_matches('.').to_ascii_lowercase();
    normalized == "red" || normalized == "red_config" || normalized.starts_with("red.")
}

fn kv_key_segment_text(token: KvToken<'_>) -> Option<String> {
    match token {
        KvToken::Ident(s) => (!s.is_empty()).then(|| s.to_string()),
        KvToken::DoubleQuoted(s) => {
            let value = unescape_doubled_quote(s, '"');
            (!value.is_empty()).then_some(value)
        }
        KvToken::SingleQuoted(s) => {
            let value = unescape_doubled_quote(s, '\'');
            (!value.is_empty()).then_some(value)
        }
        KvToken::Uint(_) | KvToken::Dot | KvToken::Semi => None,
    }
}

fn kv_collection_segment_text(token: KvToken<'_>) -> Option<String> {
    match token {
        KvToken::Ident(s) => (!s.is_empty()).then(|| s.to_string()),
        KvToken::DoubleQuoted(s) => {
            let value = unescape_doubled_quote(s, '"');
            (!value.is_empty()).then_some(value)
        }
        KvToken::SingleQuoted(_) | KvToken::Uint(_) | KvToken::Dot | KvToken::Semi => None,
    }
}

fn is_kv_list_clause_keyword(ident: &str) -> bool {
    ident.eq_ignore_ascii_case("PREFIX")
        || ident.eq_ignore_ascii_case("LIMIT")
        || ident.eq_ignore_ascii_case("OFFSET")
        || ident.eq_ignore_ascii_case("AS")
        || ident.eq_ignore_ascii_case("FORMAT")
}

/// Exact-grammar allow-list recognizer for strictly read-only `CollectionModel::KV`
/// commands (`KV GET` and `KV LIST`), matching `crates/reddb-rql/src/parser/kv.rs:50-204`.
///
/// Any unknown verb, extra clause, trailing token, comment, placeholder,
/// multi-statement semicolon, `VAULT` / `CONFIG` / `red.*` target, or ambiguous
/// syntax returns `false` so [`sql_route`] fails closed to [`SqlRoute::Primary`].
fn is_strict_readonly_kv_query(sql: &str) -> bool {
    let Some(mut tokens) = kv_read_tokens(sql) else {
        return false;
    };
    if tokens.last() == Some(&KvToken::Semi) {
        tokens.pop();
    }
    if tokens.contains(&KvToken::Semi) {
        return false;
    }
    let Some(KvToken::Ident(head)) = tokens.first().copied() else {
        return false;
    };
    if !head.eq_ignore_ascii_case("KV") {
        return false;
    }
    let Some(KvToken::Ident(verb)) = tokens.get(1).copied() else {
        return false;
    };

    if verb.eq_ignore_ascii_case("GET") {
        // Grammar (`parse_kv_key` for `CollectionModel::KV`):
        //   KV GET <segment> ( "." <segment> )*
        // No trailing tokens, clauses, or space-separated arguments allowed.
        let mut cursor = 2usize;
        let Some(first_tok) = tokens.get(cursor).copied() else {
            return false;
        };
        let Some(first_seg) = kv_key_segment_text(first_tok) else {
            return false;
        };
        cursor += 1;
        let mut has_dot = false;
        while tokens.get(cursor) == Some(&KvToken::Dot) {
            has_dot = true;
            cursor += 1;
            let Some(part_tok) = tokens.get(cursor).copied() else {
                return false;
            };
            if kv_key_segment_text(part_tok).is_none() {
                return false;
            }
            cursor += 1;
        }
        if cursor != tokens.len() {
            return false;
        }
        if has_dot && is_reserved_kv_collection(&first_seg) {
            return false;
        }
        return true;
    }

    if verb.eq_ignore_ascii_case("LIST") {
        // Grammar (`parse_keyed_list` for `CollectionModel::KV`):
        //   KV LIST <collection> [PREFIX <prefix>] [LIMIT <n>] [OFFSET <n>] [AS JSON | FORMAT JSON]
        let mut cursor = 2usize;
        let Some(first_tok) = tokens.get(cursor).copied() else {
            return false;
        };
        let Some(mut collection) = kv_collection_segment_text(first_tok) else {
            return false;
        };
        cursor += 1;
        while tokens.get(cursor) == Some(&KvToken::Dot) {
            cursor += 1;
            let Some(seg_tok) = tokens.get(cursor).copied() else {
                return false;
            };
            let Some(seg) = kv_collection_segment_text(seg_tok) else {
                return false;
            };
            collection.push('.');
            collection.push_str(&seg);
            cursor += 1;
        }
        if is_reserved_kv_collection(&collection) {
            return false;
        }

        let mut seen_prefix = false;
        let mut seen_limit = false;
        let mut seen_offset = false;
        let mut seen_format = false;

        while cursor < tokens.len() {
            let KvToken::Ident(kw) = tokens[cursor] else {
                return false;
            };
            if kw.eq_ignore_ascii_case("PREFIX") {
                if seen_prefix {
                    return false;
                }
                seen_prefix = true;
                cursor += 1;
                let Some(val_tok) = tokens.get(cursor).copied() else {
                    return false;
                };
                match val_tok {
                    KvToken::SingleQuoted(_) | KvToken::DoubleQuoted(_) => {}
                    KvToken::Ident(s) if !is_kv_list_clause_keyword(s) => {}
                    _ => return false,
                }
                cursor += 1;
            } else if kw.eq_ignore_ascii_case("LIMIT") {
                if seen_limit {
                    return false;
                }
                seen_limit = true;
                cursor += 1;
                let Some(KvToken::Uint(digits)) = tokens.get(cursor).copied() else {
                    return false;
                };
                if digits.parse::<usize>().is_err() {
                    return false;
                }
                cursor += 1;
            } else if kw.eq_ignore_ascii_case("OFFSET") {
                if seen_offset {
                    return false;
                }
                seen_offset = true;
                cursor += 1;
                let Some(KvToken::Uint(digits)) = tokens.get(cursor).copied() else {
                    return false;
                };
                if digits.parse::<usize>().is_err() {
                    return false;
                }
                cursor += 1;
            } else if kw.eq_ignore_ascii_case("AS") || kw.eq_ignore_ascii_case("FORMAT") {
                if seen_format {
                    return false;
                }
                seen_format = true;
                cursor += 1;
                let Some(KvToken::Ident(fmt)) = tokens.get(cursor).copied() else {
                    return false;
                };
                if !fmt.eq_ignore_ascii_case("JSON") {
                    return false;
                }
                cursor += 1;
            } else {
                return false;
            }
        }
        return true;
    }

    false
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shared_replica_sql_policy() {
        let cases: serde_json::Value = serde_json::from_str(include_str!(
            "../../../testdata/conformance/topology/sql-policy.json"
        ))
        .unwrap();
        for case in cases.as_array().unwrap() {
            let sql = case["sql"].as_str().unwrap();
            assert_eq!(
                sql_route(sql) == SqlRoute::Replica,
                case["replica_read"].as_bool().unwrap(),
                "{sql}"
            );
        }
    }

    #[test]
    fn mutations_locks_and_unknown_functions_stay_on_writer() {
        for sql in [
            "UPDATE users SET name = $1",
            "SELECT * FROM users FOR UPDATE",
            "SELECT nextval('counter')",
            "WITH x AS (DELETE FROM users) SELECT * FROM x",
        ] {
            assert_eq!(sql_route(sql), SqlRoute::Primary, "{sql}");
        }
        assert_eq!(
            sql_route("/* read */ SELECT COUNT(*) FROM users;"),
            SqlRoute::Replica
        );
        assert_eq!(
            sql_route("SELECT 'UPDATE; DELETE' AS text"),
            SqlRoute::Replica
        );
        assert_eq!(sql_route("/* transaction */ BEGIN"), SqlRoute::Begin);
        assert_eq!(sql_route("ROLLBACK TO SAVEPOINT nested"), SqlRoute::Primary);
        assert_eq!(sql_route("COMMIT"), SqlRoute::End);
        assert_eq!(sql_route("SELECT 1; BEGIN"), SqlRoute::Session);
    }

    #[test]
    fn b68_strict_readonly_kv_get_and_list_grammar_allows_exact_forms() {
        for sql in [
            // Bare default-collection KV GET forms
            "KV GET my_key",
            "kv get my_key;",
            "KV GET 'a:b'",
            "KV GET 'user:42:profile'",
            "KV GET 'a''b'",
            "KV GET \"my_key\"",
            // Dotted collection.key KV GET forms
            "KV GET bench_kv.k000001",
            "kv   get   sessions.abc123 ; ",
            "KV GET sessions.'a:b'",
            "KV GET sessions.'a;b'",
            "KV GET sessions.'café:1'",
            "KV GET \"sessions\".abc123",
            "KV GET \"sessions\".'a:b'",
            "KV GET settings.feature.flag",
            "KV GET red_cache.key_1",
            // Exact-grammar KV LIST forms
            "KV LIST bench_kv",
            "kv list bench_kv;",
            "KV LIST ns.bench_kv",
            "KV LIST \"bench_kv\"",
            "KV LIST bench_kv PREFIX user_",
            "KV LIST bench_kv PREFIX 'user:'",
            "KV LIST bench_kv PREFIX ''",
            "KV LIST bench_kv LIMIT 100",
            "KV LIST bench_kv OFFSET 20",
            "KV LIST bench_kv AS JSON",
            "KV LIST bench_kv FORMAT JSON",
            "KV LIST settings PREFIX 'feature.' LIMIT 10 OFFSET 2",
            "KV LIST settings PREFIX feature LIMIT 50 OFFSET 0 AS JSON;",
            "kv list settings format json limit 25 offset 5 prefix 'k:'",
        ] {
            assert_eq!(
                sql_route(sql),
                SqlRoute::Replica,
                "expected Replica route for valid read-only KV statement: {sql}"
            );
        }
    }

    #[test]
    fn b68_kv_mutations_vault_config_watch_and_adversarial_inputs_fail_closed() {
        for sql in [
            // KV mutations & unsupported verbs
            "KV PUT bench_kv.k1 = 'v1'",
            "KV SET bench_kv.k1 = 'v1'",
            "KV DEL bench_kv.k1",
            "KV DELETE bench_kv.k1",
            "KV INCR bench_kv.counter",
            "KV INCR bench_kv.counter BY 5",
            "KV DECR bench_kv.counter BY 2",
            "KV CAS bench_kv.k1 EXPECT 'a' SET 'b'",
            "KV INVALIDATE TAGS [env:prod] FROM bench_kv",
            "KV TTL bench_kv.k1",
            "KV MGET bench_kv.k1 bench_kv.k2",
            "KV EXISTS bench_kv.k1",
            "KV COUNT bench_kv",
            "KV EXPIRE bench_kv.k1 60",
            "KV TOUCH bench_kv.k1",
            // Watch & streaming verbs
            "KV WATCH bench_kv.k1",
            "KV WATCH bench_kv.*",
            "KV WATCH bench_kv.k1 FROM LSN 10",
            "WATCH bench_kv.k1",
            "WATCH user.*",
            // VAULT & CONFIG (audit/control side effects or reserved namespace)
            "VAULT GET secrets.api_key",
            "VAULT LIST secrets",
            "VAULT LIST secrets PREFIX api LIMIT 10",
            "VAULT UNSEAL secrets.api_key",
            "VAULT REVEAL secrets.api_key",
            "LIST VAULT secrets",
            "LIST KV bench_kv",
            "CONFIG GET app.flag",
            "CONFIG LIST app",
            "SHOW CONFIG",
            "KV GET red.config.ai",
            "KV GET red.anything",
            "KV GET RED.CONFIG.ai",
            "KV GET \"red.config\".ai",
            "KV GET 'red.config'.ai",
            "KV GET red_config.ai",
            "KV GET red.vault.api_key",
            "KV LIST red",
            "KV LIST red.config",
            "KV LIST \"red.config\"",
            "KV LIST \"red\".\"config\"",
            "KV LIST red_config",
            "KV LIST red.vault",
            // Trailing clauses / unsupported KV GET suffixes / space-separated args
            "KV GET bench_kv.k1 TOUCH",
            "KV GET bench_kv.k1 EXPIRE 60",
            "KV GET bench_kv.k1 SET 'x'",
            "KV GET bench_kv.k1 PUT 'x'",
            "KV GET bench_kv k1",
            "KV GET a b",
            "KV GET",
            "KV GET ''",
            "KV GET bench_kv.''",
            "KV GET .k1",
            "KV GET bench_kv.",
            "KV GET bench_kv..k1",
            "KV GET bench_kv:k1",
            "KV GET bench_kv.123",
            "KV GET `bench_kv`.k1",
            // Placeholders & backslash escapes
            "KV GET $1",
            "KV GET bench_kv.$1",
            "KV GET ?",
            "KV GET bench_kv.'a\\b'",
            "KV LIST bench_kv LIMIT $1",
            "KV LIST bench_kv PREFIX $1",
            "KV LIST bench_kv OFFSET ?",
            // Comments hiding or annotating KV commands fail closed
            "/* read */ KV GET bench_kv.k1",
            "KV /* inner */ GET bench_kv.k1",
            "KV GET bench_kv.k1 -- trailing comment",
            "KV LIST bench_kv /* comment */ LIMIT 10",
            // Malformed or extra KV LIST clauses
            "KV LIST",
            "KV LIST 'bench_kv'",
            "KV LIST bench_kv PREFIX",
            "KV LIST bench_kv PREFIX LIMIT",
            "KV LIST bench_kv LIMIT",
            "KV LIST bench_kv LIMIT -5",
            "KV LIST bench_kv LIMIT 1.5",
            "KV LIST bench_kv LIMIT 10abc",
            "KV LIST bench_kv OFFSET -1",
            "KV LIST bench_kv AS YAML",
            "KV LIST bench_kv FORMAT CSV",
            "KV LIST bench_kv AS",
            "KV LIST bench_kv FORMAT",
            "KV LIST bench_kv LIMIT 10 LIMIT 20",
            "KV LIST bench_kv PREFIX a PREFIX b",
            "KV LIST bench_kv AS JSON FORMAT JSON",
            "KV LIST bench_kv EXTRA",
            "KV LIST bench_kv.* LIMIT 10",
            // Non-ASCII lookalike verb
            "KV GET bench_kv.k1",
            // Other model DSLs stay strictly on Primary
            "SEARCH VECTOR docs [0.1, 0.2] LIMIT 5",
            "MATCH (n:User) RETURN n",
            "FIND DOCUMENT orders WHERE total > 10",
            "TIMESERIES SELECT avg(v) FROM metrics",
        ] {
            assert_eq!(
                sql_route(sql),
                SqlRoute::Primary,
                "expected Primary fail-closed route for: {sql}"
            );
        }

        // Multi-statement strings with interior semicolons must never route to Replica
        for sql in [
            "KV GET bench_kv.k1; DROP TABLE users",
            "KV GET bench_kv.k1; KV PUT bench_kv.k1 = 'x'",
            "SELECT 1; KV GET bench_kv.k1",
            "KV GET bench_kv.k1;;",
            "; KV GET bench_kv.k1",
        ] {
            assert_ne!(
                sql_route(sql),
                SqlRoute::Replica,
                "multi-statement SQL must never route to Replica: {sql}"
            );
        }
    }
}
