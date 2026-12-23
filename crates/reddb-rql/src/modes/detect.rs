//! Query Mode Detection
//!
//! Automatically detects the query language based on syntax patterns.

use crate::lexer::Lexer;

/// Supported query modes
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QueryMode {
    /// SQL-style: SELECT ... FROM ... WHERE
    Sql,
    /// Gremlin traversal: g.V().out().has(...)
    Gremlin,
    /// Cypher pattern matching: MATCH (a)-[r]->(b) RETURN
    Cypher,
    /// SPARQL RDF queries: SELECT ?var WHERE { ... }
    Sparql,
    /// Path queries: PATH FROM ... TO ... VIA
    Path,
    /// Natural language queries
    Natural,
    /// Unknown mode
    Unknown,
}

/// Read one command word past whitespace and comments, leaving the original
/// suffix for the next word. Stop at punctuation rather than consuming it.
pub fn split_command_word(input: &str) -> (&str, &str) {
    let input = Lexer::after_trivia(input);
    let end = input
        .find(|c: char| !c.is_alphanumeric() && c != '_')
        .unwrap_or(input.len());
    input.split_at(end)
}

/// The runtime must retain the WITH prelude instead of dispatching just its body.
pub fn has_with_prefix(input: &str) -> bool {
    split_command_word(input).0.eq_ignore_ascii_case("with")
}

// Only command words need normalizing. As in the lexer, all keywords fit
// in 16 ASCII bytes. An oversized word must never match a truncated prefix.
fn lowercase_keyword<'a>(word: &str, buf: &'a mut [u8; 16]) -> &'a str {
    let len = if word.is_ascii() {
        let Some(bytes) = buf.get_mut(..word.len()) else {
            return "";
        };
        bytes.copy_from_slice(word.as_bytes());
        bytes.make_ascii_lowercase();
        bytes.len()
    } else {
        // Preserve Unicode lowercase mappings to ASCII (e.g. K -> k).
        let mut len = 0;
        for ch in word.chars().flat_map(char::to_lowercase) {
            if !ch.is_ascii() || len == buf.len() {
                return "";
            }
            buf[len] = ch as u8;
            len += 1;
        }
        len
    };
    std::str::from_utf8(&buf[..len]).expect("keyword contains only ASCII")
}

/// Detect the query mode from input string
pub fn detect_mode(input: &str) -> QueryMode {
    let trimmed = Lexer::after_trivia(input).trim_end();

    // Check for quoted natural language (starts with quote)
    if trimmed.starts_with('"') || trimmed.starts_with('\'') {
        return QueryMode::Natural;
    }

    // Gremlin: starts with g. or __.
    if trimmed.starts_with("g.") || trimmed.starts_with("G.") || trimmed.starts_with("__.") {
        return QueryMode::Gremlin;
    }

    // Split only the command words. The SQL parser still receives the original
    // source, including comments, literals and offsets.
    let (head, rest) = split_command_word(trimmed);
    let mut head_buf = [0; 16];
    let head = lowercase_keyword(head, &mut head_buf);
    if matches!(head, "path" | "paths") && !rest.is_empty() {
        return QueryMode::Path;
    }

    // SPARQL here only reads, so the values of a write needn't be searched.
    if matches!(head, "insert" | "update" | "delete") && !rest.is_empty() {
        if has_sparql_pattern(trimmed) {
            let accepted = super::sparql::SparqlParser::parse(trimmed).is_ok();
            eprintln!("LANGUAGE DIFFERS accepted before: {accepted} {trimmed}");
            if accepted {
                std::process::abort();
            }
        }
        return QueryMode::Sql;
    }

    // SPARQL: has ?variable pattern or PREFIX keyword
    if (head == "prefix" && !rest.is_empty()) || has_sparql_pattern(trimmed) {
        return QueryMode::Sparql;
    }

    // Cypher: MATCH keyword at start
    if head == "match" && !rest.is_empty() {
        return QueryMode::Cypher;
    }

    if (!rest.is_empty()
        && matches!(
            head,
            "select"
                | "with"
                | "from"
                | "insert"
                | "update"
                | "delete"
                | "truncate"
                | "create"
                | "drop"
                | "alter"
                | "vector"
                | "hybrid"
                | "graph"
                | "queue"
                | "tree"
                | "hll"
                | "sketch"
                | "filter"
                | "vault"
                | "search"
                | "ask"
                | "kv"
                | "zrank"
                | "zrange"
        ))
        || matches!(
            head,
            "call"
                | "begin"
                | "start"
                | "commit"
                | "rollback"
                | "savepoint"
                | "release"
                | "end"
                | "vacuum"
                | "analyze"
                | "reset"
                | "checkpoint"
                | "checkout"
                | "merge"
                | "cherry"
                | "revert"
                | "resolve"
                | "scrub"
                | "fork"
                | "promote"
                | "copy"
                | "refresh"
                | "explain"
                | "grant"
                | "revoke"
                | "attach"
                | "detach"
                | "simulate"
                | "lint"
                | "migrate"
                | "apply"
                | "events"
                | "describe"
                | "desc"
        )
    {
        return QueryMode::Sql;
    }

    // Some command verbs also start natural-language queries (e.g. "show me").
    let (second, tail) = split_command_word(rest);
    let mut second_buf = [0; 16];
    let second = lowercase_keyword(second, &mut second_buf);
    let sql = match head {
        "show" => matches!(
            second,
            "create"
                | "function"
                | "functions"
                | "config"
                | "configs"
                | "collections"
                | "tables"
                | "queues"
                | "vectors"
                | "documents"
                | "timeseries"
                | "graphs"
                | "kv"
                | "kvs"
                | "vaults"
                | "schema"
                | "indices"
                | "indexes"
                | "sample"
                | "secret"
                | "secrets"
                | "stats"
                | "tenant"
                | "policies"
                | "effective"
        ),
        "set" => matches!(second, "config" | "secret" | "kv" | "tenant"),
        "list" => matches!(second, "vault" | "kv" | "config"),
        "unseal" | "purge" => second == "vault",
        "rotate" | "history" | "watch" => matches!(second, "vault" | "config"),
        "put" | "get" | "incr" | "decr" | "add" => second == "config",
        "invalidate" => matches!(second, "config" | "tags"),
        "rank" => matches!(second, "of" | "range"),
        "approx" | "approximate" => {
            second == "rank" && split_command_word(tail).0.eq_ignore_ascii_case("of")
        }
        _ => false,
    };
    if sql {
        return QueryMode::Sql;
    }

    // Natural language detection: common question words and patterns
    if is_natural_language(trimmed, head, rest) {
        return QueryMode::Natural;
    }

    QueryMode::Unknown
}

fn contains_ignore_ascii_case(input: &str, pattern: &str) -> bool {
    input
        .as_bytes()
        .windows(pattern.len())
        .any(|window| window.eq_ignore_ascii_case(pattern.as_bytes()))
}

/// Check for SPARQL-specific patterns
fn has_sparql_pattern(input: &str) -> bool {
    if !input
        .as_bytes()
        .iter()
        .any(|b| matches!(b, b'?' | b'{' | b':'))
    {
        return false;
    }
    let mut has_question_mark = false;
    let mut has_prefixed_name = false;
    for chunk in unquoted_chunks(input) {
        if chunk.split('?').skip(1).any(is_sparql_variable_start)
            || (chunk.contains('{')
                && (contains_ignore_ascii_case(chunk, " where {")
                    || contains_ignore_ascii_case(chunk, " where{")))
            || chunk.contains(":<")
            || chunk.contains("> :")
        {
            return true;
        }
        has_question_mark |= chunk.contains('?');
        has_prefixed_name |= chunk.split(" :").skip(1).any(is_sparql_variable_start);
    }
    has_question_mark && has_prefixed_name
}

fn unquoted_chunks(mut query: &str) -> impl Iterator<Item = &str> {
    std::iter::from_fn(move || {
        if query.is_empty() {
            return None;
        }
        let Some(open) = query.find(['\'', '"', '-', '/']) else {
            return Some(std::mem::take(&mut query));
        };
        let plain = &query[..open];
        let rest = &query[open..];
        if rest.starts_with("--") || rest.starts_with("/*") {
            query = Lexer::after_trivia(rest);
            return Some(plain);
        }
        let quote = char::from(query.as_bytes()[open]);
        if matches!(quote, '-' | '/') {
            query = &rest[1..];
            return Some(plain);
        }
        let quoted = &query[open + 1..];
        let mut chars = quoted.char_indices().peekable();
        query = "";
        while let Some((index, ch)) = chars.next() {
            if ch == '\\' {
                chars.next();
            } else if ch == quote {
                if chars.peek().is_some_and(|(_, next)| *next == quote) {
                    chars.next();
                } else {
                    query = &quoted[index + 1..];
                    break;
                }
            }
        }
        Some(plain)
    })
}

fn is_sparql_variable_start(input: &str) -> bool {
    input
        .chars()
        .next()
        .and_then(|ch| ch.to_lowercase().next())
        .is_some_and(|ch| ch.is_ascii_alphabetic() || ch == '_')
}

/// Detect natural language patterns
fn is_natural_language(input: &str, head: &str, rest: &str) -> bool {
    let question_starters = [
        "find", "show", "list", "what", "which", "where", "how", "who", "get", "give", "tell",
        "display", "search", "look",
    ];
    if rest.starts_with(' ') && question_starters.contains(&head) {
        return true;
    }

    // Common natural language verbs/phrases
    let nl_patterns = [
        " with ",
        " for ",
        " that ",
        " have ",
        " has ",
        " can ",
        " are ",
        " is ",
        " all ",
        " me ",
        " the ",
        " from ",
        " to ",
        " on ",
        " in ",
        "vulnerable",
        "credential",
        "password",
        "user",
        "host",
        "service",
        "connected",
        "reachable",
        "exposed",
        "critical",
    ];

    // Count distinct patterns, even when a word occurs more than once.
    nl_patterns
        .iter()
        .filter(|pattern| contains_ignore_ascii_case(input, pattern))
        .nth(1)
        .is_some()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mixed_case_detection_preserves_word_boundaries_and_precedence() {
        for (input, expected) in [
            ("aPpRoXiMaTe/* rank */RaNk\tOf x", QueryMode::Sql),
            ("sHoW -- types\nCoLlEcTiOnS", QueryMode::Sql),
            ("SELECT ' WhErE {' /* ?s */ FROM t", QueryMode::Sql),
            ("SeLeCt * wHeRe { :x :y :z }", QueryMode::Sparql),
            ("SeLeCt * WhErE{ :x :y :z }", QueryMode::Sparql),
            ("SeLeCt ? FROM t WHERE id = ?1", QueryMode::Sql),
            ("SELECT ?É FROM t", QueryMode::Sql),
            ("SELECT ?İ FROM t", QueryMode::Sparql),
            ("SELECT ? :K", QueryMode::Sparql),
            ("KV GET t", QueryMode::Sql),
            ("LOOK For abc", QueryMode::Natural),
            ("abc UsEr HoSt", QueryMode::Natural),
            ("abc UsEr UsEr", QueryMode::Unknown),
            ("selectÁ x", QueryMode::Unknown),
            ("approximate_long_identifier rank of x", QueryMode::Unknown),
        ] {
            assert_eq!(detect_mode(input), expected, "{input}");
        }
    }

    #[test]
    fn test_sql_detection() {
        assert_eq!(
            detect_mode("SELECT * FROM users WHERE id = 1"),
            QueryMode::Sql
        );
        assert_eq!(detect_mode("select name, age from hosts"), QueryMode::Sql);
        assert_eq!(
            detect_mode("FROM hosts h WHERE h.os = 'Linux'"),
            QueryMode::Sql
        );
        assert_eq!(
            detect_mode("INSERT INTO users VALUES (1, 'alice')"),
            QueryMode::Sql
        );
        assert_eq!(
            detect_mode("UPDATE hosts SET status = 'active'"),
            QueryMode::Sql
        );
        assert_eq!(
            detect_mode("DELETE FROM logs WHERE age > 30"),
            QueryMode::Sql
        );
        assert_eq!(
            detect_mode("QUEUE GROUP CREATE tasks workers"),
            QueryMode::Sql
        );
        assert_eq!(
            detect_mode("EVENTS BACKFILL users TO audit"),
            QueryMode::Sql
        );
        assert_eq!(detect_mode("TREE VALIDATE forest.org"), QueryMode::Sql);
        assert_eq!(
            detect_mode("VECTOR SEARCH embeddings SIMILAR TO [1.0, 0.0] LIMIT 5"),
            QueryMode::Sql
        );
        assert_eq!(
            detect_mode("HYBRID FROM hosts VECTOR SEARCH embeddings SIMILAR TO [1.0, 0.0] LIMIT 5"),
            QueryMode::Sql
        );
        assert_eq!(
            detect_mode("ASK 'what happened on host 10.0.0.1?' USING groq"),
            QueryMode::Sql
        );
        assert_eq!(
            detect_mode("SELECT name FROM t WHERE id = ?"),
            QueryMode::Sql
        );
        assert_eq!(
            detect_mode("SELECT name FROM t WHERE id = ?1"),
            QueryMode::Sql
        );
        assert_eq!(
            detect_mode("SELECT 'O''Brien' ~ '(?i)where {' AS matched"),
            QueryMode::Sql
        );
        assert_eq!(
            detect_mode("SELECT COUNT(*) FILTER (WHERE n :: text ~ ?) FROM t"),
            QueryMode::Sql
        );
        assert_eq!(
            detect_mode("INSERT INTO t (id, name) VALUES (?, ?)"),
            QueryMode::Sql
        );
        assert_eq!(
            detect_mode("SET SECRET red.secret.api = 'x'"),
            QueryMode::Sql
        );
        assert_eq!(detect_mode("SHOW SECRET red.secret"), QueryMode::Sql);
        assert_eq!(detect_mode("SHOW SECRETS"), QueryMode::Sql);
        assert_eq!(detect_mode("VAULT PUT secrets.api = 'x'"), QueryMode::Sql);
        assert_eq!(
            detect_mode("LIST KV settings PREFIX feature LIMIT 10"),
            QueryMode::Sql
        );
        assert_eq!(detect_mode("SHOW SAMPLE users"), QueryMode::Sql);
        assert_eq!(detect_mode("SHOW TABLES"), QueryMode::Sql);
        assert_eq!(detect_mode("SHOW QUEUES"), QueryMode::Sql);
        assert_eq!(detect_mode("SHOW VECTORS"), QueryMode::Sql);
        assert_eq!(detect_mode("SHOW DOCUMENTS"), QueryMode::Sql);
        assert_eq!(detect_mode("SHOW TIMESERIES"), QueryMode::Sql);
        assert_eq!(detect_mode("SHOW GRAPHS"), QueryMode::Sql);
        assert_eq!(detect_mode("SHOW KV"), QueryMode::Sql);
        assert_eq!(detect_mode("SHOW KVS"), QueryMode::Sql);
        assert_eq!(detect_mode("SHOW CONFIGS"), QueryMode::Sql);
        assert_eq!(detect_mode("SHOW VAULTS"), QueryMode::Sql);
        assert_eq!(detect_mode("SHOW SCHEMA users"), QueryMode::Sql);
        assert_eq!(detect_mode("SHOW CREATE TABLE users"), QueryMode::Sql);
        assert_eq!(detect_mode("DESCRIBE users"), QueryMode::Sql);
        assert_eq!(detect_mode("DESC users"), QueryMode::Sql);
        assert_eq!(detect_mode("SHOW INDICES"), QueryMode::Sql);
        assert_eq!(detect_mode("SHOW INDEXES"), QueryMode::Sql);
        assert_eq!(detect_mode("SHOW STATS users"), QueryMode::Sql);
        assert_eq!(detect_mode("EXPLAIN MIGRATION *"), QueryMode::Sql);
    }

    #[test]
    fn test_gremlin_detection() {
        assert_eq!(detect_mode("g.V()"), QueryMode::Gremlin);
        assert_eq!(detect_mode("g.V().hasLabel('host')"), QueryMode::Gremlin);
        assert_eq!(
            detect_mode("g.V().out('connects').in('has_service')"),
            QueryMode::Gremlin
        );
        assert_eq!(
            detect_mode("g.E().hasLabel('auth_access')"),
            QueryMode::Gremlin
        );
        assert_eq!(
            detect_mode("__.out('knows').has('name', 'bob')"),
            QueryMode::Gremlin
        );
        assert_eq!(
            detect_mode("g.V('host:10.0.0.1').repeat(out()).times(3)"),
            QueryMode::Gremlin
        );
    }

    #[test]
    fn test_cypher_detection() {
        assert_eq!(
            detect_mode("MATCH (a)-[r]->(b) RETURN a, b"),
            QueryMode::Cypher
        );
        assert_eq!(
            detect_mode("MATCH (h:Host)-[:HAS_SERVICE]->(s:Service)"),
            QueryMode::Cypher
        );
        assert_eq!(
            detect_mode("match (n) where n.ip = '10.0.0.1' return n"),
            QueryMode::Cypher
        );
        assert_eq!(
            detect_mode("MATCH(a:User) RETURN a.name"),
            QueryMode::Cypher
        );
    }

    #[test]
    fn test_sparql_detection() {
        assert_eq!(
            detect_mode("SELECT ?name WHERE { ?s :name ?name }"),
            QueryMode::Sparql
        );
        assert_eq!(
            detect_mode("PREFIX ex: <http://example.org/> SELECT ?x WHERE { ?x ex:type ?t }"),
            QueryMode::Sparql
        );
        assert_eq!(
            detect_mode("SELECT ?host ?ip WHERE { ?host :hasIP ?ip }"),
            QueryMode::Sparql
        );
        assert_eq!(
            detect_mode("SELECT ?x WHERE { ?x rdf:type :Foo }"),
            QueryMode::Sparql
        );
    }

    #[test]
    fn test_path_detection() {
        assert_eq!(
            detect_mode("PATH FROM host('10.0.0.1') TO host('10.0.0.2')"),
            QueryMode::Path
        );
        assert_eq!(
            detect_mode("PATHS ALL FROM credential('admin') TO host('db')"),
            QueryMode::Path
        );
        assert_eq!(
            detect_mode("path from user('root') to service('ssh') via auth_access"),
            QueryMode::Path
        );
    }

    #[test]
    fn test_natural_detection() {
        assert_eq!(
            detect_mode("find all hosts with ssh open"),
            QueryMode::Natural
        );
        assert_eq!(
            detect_mode("show me vulnerable services"),
            QueryMode::Natural
        );
        assert_eq!(
            detect_mode("what credentials can reach the database?"),
            QueryMode::Natural
        );
        assert_eq!(
            detect_mode("list users with weak passwords"),
            QueryMode::Natural
        );
        assert_eq!(
            detect_mode("\"find hosts connected to 10.0.0.1\""),
            QueryMode::Natural
        );
        assert_eq!(
            detect_mode("which hosts have critical vulnerabilities?"),
            QueryMode::Natural
        );
    }

    #[test]
    fn test_edge_cases() {
        // Empty input
        assert_eq!(detect_mode(""), QueryMode::Unknown);

        // Just whitespace
        assert_eq!(detect_mode("   "), QueryMode::Unknown);

        // Case insensitivity
        assert_eq!(detect_mode("SELECT"), QueryMode::Unknown); // No space after
        assert_eq!(
            detect_mode("SELECT\n -- projection\n id FROM t"),
            QueryMode::Sql
        );
        assert_eq!(detect_mode("G.V()"), QueryMode::Gremlin);
        assert_eq!(detect_mode("Match (a) RETURN a"), QueryMode::Cypher);
    }
}
