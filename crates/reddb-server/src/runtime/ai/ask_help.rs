//! Help pages for ASK's how-to and change answers (ADR 0088).
//!
//! The pages hold only the statement examples of RedDB's own docs, and only
//! those the production parser accepts. `prompts/ask_help_pages.txt` is
//! generated: the test below rebuilds it from `docs/` and fails when it is
//! stale. To refresh it, run that test with `REDDB_UPDATE_ASK_HELP=1`.

const PAGES: &str = include_str!("prompts/ask_help_pages.txt");

/// Page name and what it explains. The router picks by this text.
pub const TOPICS: &[(&str, &str)] = &[
    ("query_data", "Read rows: filter, sort, group, join, count"),
    ("change_rows", "Add, edit or delete rows"),
    (
        "create_table",
        "Create, change or drop a table; column types, keys, defaults",
    ),
    (
        "expire_rows",
        "Make rows disappear by themselves after some time (TTL)",
    ),
    (
        "indexes",
        "Create an index so lookups on a column are fast",
    ),
    (
        "views",
        "Views, and materialized views: saved precomputed results that can be refreshed",
    ),
    (
        "transactions",
        "Transactions: begin, commit, rollback, savepoints, isolation",
    ),
    (
        "queues",
        "Queues: create, push, priority, retries, dead letter queue, fanout to subscribers, consumer groups",
    ),
    (
        "events",
        "React to inserts, updates or deletes in a table by sending a message to a queue",
    ),
    (
        "documents",
        "Store and query JSON documents without a fixed schema",
    ),
    (
        "key_value",
        "Key-value pairs, flags, settings, counters, cache entries",
    ),
    (
        "graphs",
        "Graphs: nodes, edges, paths, neighbours, ranking of nodes",
    ),
    (
        "similar_meaning",
        "Find items with similar meaning: embeddings and vector search",
    ),
    (
        "text_search",
        "Search words in text, fuzzy search, search across everything",
    ),
    (
        "time_series",
        "Readings and events over time: time series, hypertables split by day, downsampling",
    ),
    ("metrics", "Counters, gauges and dashboards of metrics"),
    (
        "past_data",
        "See data as it was before, at an older commit or moment; branches, checkpoints, merge",
    ),
    (
        "row_security",
        "Each user or tenant sees only their own rows",
    ),
    (
        "users_permissions",
        "Create users, roles, permissions, read-only access",
    ),
    ("secrets", "Store secrets and keys safely in the vault"),
    (
        "migrations",
        "Versioned schema changes: create, apply and undo migrations",
    ),
    (
        "ai_columns",
        "Let AI fill, embed or moderate columns automatically",
    ),
    ("maps", "Places and distances: spatial search"),
    (
        "estimates",
        "Fast approximate counts of distinct or frequent items",
    ),
    ("functions", "Built-in functions and stored functions"),
    (
        "append_only",
        "Tables where rows can never be edited or deleted",
    ),
];

/// The examples of one page, or nothing for an unknown name.
pub fn page(name: &str) -> &'static str {
    PAGES
        .split("=== ")
        .filter_map(|section| section.strip_prefix(name))
        .find(|text| text.starts_with(['\r', '\n']))
        .map(str::trim)
        .unwrap_or("")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runtime::ai::ask_rql_planner::validate_candidate;

    /// Longest text one page may have, shared by its docs files.
    const PAGE_BYTES: usize = 7000;

    /// Docs files behind each page, relative to `docs/legacy`.
    const SOURCES: &[(&str, &[&str])] = &[
        ("query_data", &["query/select"]),
        (
            "change_rows",
            &["query/insert", "query/update", "query/delete"],
        ),
        ("create_table", &["query/create-table", "query/ddl"]),
        (
            "expire_rows",
            &["data-models/partition-ttl", "query/create-table"],
        ),
        ("indexes", &["query/create-index"]),
        (
            "views",
            &["query/views", "data-models/continuous-aggregates"],
        ),
        ("transactions", &["query/transactions"]),
        ("queues", &["data-models/queues"]),
        ("events", &["query/events", "data-models/events"]),
        (
            "documents",
            &[
                "getting-started/quickstart-document",
                "data-models/documents",
            ],
        ),
        ("key_value", &["data-models/key-value", "data-models/cache"]),
        (
            "graphs",
            &[
                "getting-started/quickstart-graph",
                "query/graph-commands",
                "data-models/graphs",
            ],
        ),
        (
            "similar_meaning",
            &[
                "getting-started/quickstart-vector",
                "query/search-commands",
                "data-models/vectors",
            ],
        ),
        ("text_search", &["query/search-commands"]),
        (
            "time_series",
            &[
                "getting-started/quickstart-timeseries",
                "data-models/hypertables",
                "data-models/timeseries",
            ],
        ),
        ("metrics", &["data-models/metrics"]),
        (
            "past_data",
            &["getting-started/quickstart-vcs", "guides/git-for-data"],
        ),
        ("row_security", &["security/rls", "security/multi-tenancy"]),
        (
            "users_permissions",
            &["security/rbac", "guides/permissions-cookbook"],
        ),
        ("secrets", &["security/vault"]),
        ("migrations", &["migrations/commands"]),
        ("ai_columns", &["query/ai-policy"]),
        ("maps", &["query/spatial-search"]),
        ("estimates", &["query/probabilistic-commands"]),
        (
            "functions",
            &["query/scalar-functions", "query/stored-functions"],
        ),
        ("append_only", &["data-models/append-only-tables"]),
    ];

    fn without_comment(line: &str) -> &str {
        let mut quoted = false;
        for (index, byte) in line.bytes().enumerate() {
            match byte {
                b'\'' => quoted = !quoted,
                b'-' if !quoted && line[index..].starts_with("--") => {
                    return line[..index].trim_end();
                }
                _ => {}
            }
        }
        line.trim_end()
    }

    /// Split at `;`, then at blank lines, then at lines that start a statement.
    fn split(text: &str, level: usize) -> Vec<String> {
        let mut parts = vec![String::new()];
        let mut quoted = false;
        for (index, ch) in text.char_indices() {
            quoted ^= ch == '\'';
            let rest = &text[index + ch.len_utf8()..];
            let cut = match level {
                0 => ch == ';',
                1 => ch == '\n' && rest.starts_with('\n'),
                _ => ch == '\n' && !rest.starts_with(char::is_whitespace),
            };
            if cut && !quoted {
                parts.push(String::new());
            } else {
                parts.last_mut().unwrap().push(ch);
            }
        }
        parts
    }

    fn accepted(text: &str, level: usize, out: &mut Vec<String>) {
        let text = text.trim().trim_end_matches(';').trim_end();
        if text.is_empty() {
            return;
        }
        if validate_candidate(text).is_ok() {
            if !out.iter().any(|seen| seen == text) {
                out.push(text.to_string());
            }
        } else if level < 3 {
            for part in split(text, level) {
                accepted(&part, level + 1, out);
            }
        }
    }

    /// The accepted examples of one docs file, under their headings.
    fn examples(markdown: &str, limit: usize) -> String {
        let mut out = String::new();
        let mut heading = "";
        let mut block: Option<Option<String>> = None;
        for line in markdown.lines() {
            if let Some(language) = line.strip_prefix("```") {
                let Some(open) = block.take() else {
                    let shown = matches!(language.trim(), "" | "sql" | "rql" | "text");
                    block = Some(shown.then(String::new));
                    continue;
                };
                let mut statements = Vec::new();
                accepted(&open.unwrap_or_default(), 0, &mut statements);
                if statements.is_empty() {
                    continue;
                }
                let mut example = String::new();
                if !heading.is_empty() {
                    example.push_str(&format!("# {heading}\n"));
                }
                for statement in statements {
                    example.push_str(&format!("{statement};\n"));
                }
                if out.len() + example.len() > limit {
                    break;
                }
                out.push_str(&example);
                heading = "";
            } else if let Some(open) = &mut block {
                if let Some(code) = open {
                    code.push_str(without_comment(line));
                    code.push('\n');
                }
            } else if line.starts_with('#') {
                heading = line.trim_matches(['#', ' ']);
            }
        }
        out
    }

    #[test]
    fn help_pages_match_the_docs() {
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
        let mut built = String::new();
        for ((topic, _), (name, files)) in TOPICS.iter().zip(SOURCES) {
            assert_eq!(topic, name, "TOPICS and SOURCES list the same pages");
            built.push_str(&format!("=== {name}\n"));
            for file in *files {
                let path = root.join(format!("docs/legacy/{file}.md"));
                let markdown = std::fs::read_to_string(&path)
                    .unwrap_or_else(|err| panic!("{}: {err}", path.display()));
                built.push_str(&examples(&markdown, PAGE_BYTES / files.len()));
            }
        }
        assert_eq!(TOPICS.len(), SOURCES.len());
        if std::env::var_os("REDDB_UPDATE_ASK_HELP").is_some() {
            let target = root.join("crates/reddb-server/src/runtime/ai/prompts/ask_help_pages.txt");
            std::fs::write(target, &built).unwrap();
            return;
        }
        assert!(
            PAGES.replace("\r\n", "\n") == built,
            "ask_help_pages.txt is stale; run this test with REDDB_UPDATE_ASK_HELP=1"
        );
    }

    #[test]
    fn every_page_has_examples() {
        for (name, _) in TOPICS {
            assert!(page(name).contains(';'), "{name} has no example");
        }
        assert_eq!(page("unknown"), "");
    }
}
