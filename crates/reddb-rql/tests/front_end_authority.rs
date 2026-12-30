use std::fs;
use std::path::{Path, PathBuf};

fn repo_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(Path::parent)
        .expect("")
        .to_path_buf()
}

fn read(path: impl AsRef<Path>) -> String {
    fs::read_to_string(path.as_ref())
        .unwrap_or_else(|err| panic!("read {}: {err}", path.as_ref().display()))
}

fn non_test_source(text: &str) -> &str {
    text.split("#[cfg(test)]").next().unwrap_or(text)
}

fn rust_files_under(root: &Path) -> Vec<PathBuf> {
    let mut out = Vec::new();
    let mut stack = vec![root.to_path_buf()];
    while let Some(path) = stack.pop() {
        let entries = fs::read_dir(&path).unwrap_or_else(|err| panic!("{} {err}", path.display()));
        for entry in entries {
            let path = entry.expect("").path();
            if path.is_dir() {
                stack.push(path);
            } else if path.extension().and_then(|ext| ext.to_str()) == Some("rs") {
                out.push(path);
            }
        }
    }
    out
}

fn declares_type(text: &str, name: &str) -> bool {
    ["enum", "struct"].iter().any(|kind| {
        [" ", "{", "<", "("]
            .iter()
            .any(|suffix| text.contains(&format!("{kind} {name}{suffix}")))
    })
}

fn declares_fn(text: &str, name: &str) -> bool {
    text.contains(&format!("fn {name}("))
}

#[test]
fn rql_crate_owns_the_query_front_end() {
    let root = repo_root();
    let src = root.join("crates/reddb-rql/src");

    let lexer_rs = read(src.join("lexer.rs"));
    for name in ["Token", "Spanned", "LexerError"] {
        assert!(declares_type(&lexer_rs, name));
    }
    assert!(declares_type(&lexer_rs, "Lexer"));

    let error_rs = read(src.join("parser/error.rs"));
    for name in ["ParseErrorKind", "SafeTokenDisplay"] {
        assert!(declares_type(&error_rs, name));
    }

    let core_rs = read(src.join("core.rs"));
    assert!(declares_type(&core_rs, "QueryExpr"));
    let ast_rs = read(src.join("ast.rs"));
    assert!(declares_type(&ast_rs, "ExprSubquery"));

    let sql_rs = read(src.join("sql.rs"));
    for name in ["SqlCommand", "FrontendStatement"] {
        assert!(declares_type(&sql_rs, name));
    }
    assert!(declares_fn(&sql_rs, "parse_frontend"));

    let analyzer_rs = read(src.join("analyzer.rs"));
    for name in [
        "analyze_create_table",
        "resolve_sql_type_name",
        "resolve_declared_data_type",
    ] {
        assert!(declares_fn(&analyzer_rs, name));
    }

    let typing_rs = read(src.join("expr_typing.rs"));
    for name in ["TypedExpr", "TypedExprKind"] {
        assert!(declares_type(&typing_rs, name));
    }
    assert!(declares_fn(&typing_rs, "type_expr"));

    let lowering_rs = read(src.join("sql_lowering.rs"));
    for name in ["filter_to_expr", "expr_to_filter"] {
        assert!(declares_fn(&lowering_rs, name));
    }

    let filter_rank_rs = read(src.join("optimizer/filter_rank.rs"));
    for name in ["FilterRanker", "RankedFilter", "RankingConfig"] {
        assert!(declares_type(&filter_rank_rs, name));
    }
    let decorrelate_rs = read(src.join("optimizer/decorrelate.rs"));
    for name in ["Decorrelator", "SubqueryAnalysis"] {
        assert!(declares_type(&decorrelate_rs, name));
    }
    let stats_rs = read(src.join("optimizer/stats.rs"));
    assert!(declares_type(&stats_rs, "StatsCollector"));
}

#[test]
fn server_must_not_redeclare_the_query_front_end() {
    let root = repo_root();
    let server_src = root.join("crates/reddb-server/src");
    const TYPE_NAMES: &[&str] = &[
        "Lexer",
        "LexerError",
        "Spanned",
        "ParseErrorKind",
        "SafeTokenDisplay",
        "QueryExpr",
        "ExprSubquery",
        "SqlCommand",
        "FrontendStatement",
        "TypedExpr",
        "TypedExprKind",
        "FilterRanker",
        "RankedFilter",
        "RankingConfig",
        "Decorrelator",
        "SubqueryAnalysis",
        "StatsCollector",
    ];
    const FRONT_END_FNS: &[&str] = &[
        "parse_frontend",
        "analyze_create_table",
        "resolve_sql_type_name",
        "resolve_declared_data_type",
        "type_expr",
        "filter_to_expr",
        "expr_to_filter",
    ];

    for path in rust_files_under(&server_src) {
        let raw = read(&path);
        let text = non_test_source(&raw);
        let rel = path.strip_prefix(&root).unwrap_or(path.as_path());

        for name in TYPE_NAMES {
            assert!(!declares_type(text, name));
        }
        for name in FRONT_END_FNS {
            assert!(!declares_fn(text, name));
        }
    }
}

#[test]
fn server_has_no_query_front_end_shims() {
    let root = repo_root();
    let query = root.join("crates/reddb-server/src/storage/query");
    for shim in [
        "lexer.rs",
        "parser.rs",
        "ast.rs",
        "analyzer.rs",
        "expr_typing.rs",
        "filter_optimizer.rs",
        "optimizer.rs",
        "modes.rs",
        "renderer.rs",
        "sql.rs",
        "sql_lowering.rs",
        "planner/optimizer.rs",
        "planner/pathkeys.rs",
        "planner/projections.rs",
        "planner/rewriter.rs",
    ] {
        assert!(!query.join(shim).exists());
    }

    let retired_modules = [
        "analyzer",
        "ast",
        "expr_typing",
        "filter_optimizer",
        "lexer",
        "modes",
        "optimizer",
        "parser",
        "renderer",
        "sql",
        "sql_lowering",
    ];
    let retired_planner_modules = ["optimizer", "pathkeys", "projections", "rewriter"];
    let mut violations = Vec::new();
    for dir in [
        root.join("crates/reddb-server/src"),
        root.join("crates/reddb-server/tests"),
        root.join("crates/reddb-client/src"),
        root.join("crates/reddb-client/tests"),
        root.join("tests"),
        root.join("examples"),
        root.join("drivers"),
        root.join("fuzz"),
    ] {
        if !dir.exists() {
            continue;
        }
        for path in rust_files_under(&dir) {
            for (line_index, line) in read(&path).lines().enumerate() {
                let line = line.trim_start();
                if line.starts_with("//") {
                    continue;
                }
                let has_retired_module = retired_modules
                    .iter()
                    .any(|module| line.contains(&format!("storage::query::{module}")));
                let has_retired_planner_module = retired_planner_modules
                    .iter()
                    .any(|module| line.contains(&format!("storage::query::planner::{module}")));
                if has_retired_module || has_retired_planner_module {
                    let rel = path.strip_prefix(&root).unwrap_or(path.as_path());
                    violations.push(format!("{}:{}:{line}", rel.display(), line_index + 1));
                }
            }
        }
    }
    assert!(violations.is_empty());

    let query_mod = read(query.join("mod.rs"));
    for retired_module in retired_modules {
        assert!(!query_mod.contains(&format!("pub mod {retired_module};")));
    }
}
