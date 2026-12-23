//! Only include guides whose SQL fences contain complete frontend statements.
//! Grammar templates, expected errors and server-only commands need other checks.
use reddb_rql::{parse_frontend, Lexer, Token};
use std::{fs, path::Path};

#[test]
fn parse_documented_sql() {
    // Nested SELECTs can exceed the default Windows test stack in debug builds.
    std::thread::Builder::new()
        .stack_size(16 * 1024 * 1024)
        .spawn(check_articles)
        .unwrap()
        .join()
        .unwrap();
}

fn check_articles() {
    let docs = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../docs/legacy");
    let mut total = 0;
    for article in [
        "data-models/append-only-tables.md",
        "data-models/continuous-aggregates.md",
        "data-models/graphs.md",
        "data-models/hypertables.md",
        "data-models/vectors.md",
        "guides/logs-quickstart.md",
        "guides/permissions-cookbook.md",
        "guides/using-reddb-for-logs.md",
        "migrations/commands.md",
        "migrations/multi-tenancy.md",
        "query/ai-policy.md",
        "query/views.md",
        "security/rbac.md",
        "security/rls.md",
    ] {
        let source = fs::read_to_string(docs.join(article)).expect(article);
        let mut lines = source.lines().enumerate();
        let before = total;
        while let Some((line, fence)) = lines.next() {
            if fence != "```sql" {
                continue;
            }
            let mut sql = String::new();
            loop {
                let (_, text) = lines
                    .next()
                    .unwrap_or_else(|| panic!("{article}: unclosed SQL fence"));
                if text == "```" {
                    break;
                }
                sql.push_str(text);
                sql.push('\n');
            }
            // Split on real terminators, preserving quotes, comments and multiline SQL.
            let tokens = Lexer::new(&sql)
                .tokenize()
                .unwrap_or_else(|err| panic!("{article}:{}: {err}", line + 2));
            for statement in tokens.split(|t| matches!(t.token, Token::Semi | Token::Eof)) {
                if let (Some(first), Some(last)) = (statement.first(), statement.last()) {
                    let query = &sql[first.start.offset as usize..last.end.offset as usize];
                    parse_frontend(query).unwrap_or_else(|err| {
                        panic!(
                            "{article}:{}: {err}\n{query}",
                            line + 1 + first.start.line as usize
                        )
                    });
                    total += 1;
                }
            }
        }
        assert!(total > before, "{article} has no SQL examples");
    }
    println!("Parsed {total} documented statements");
}
