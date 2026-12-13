//! Conformance test runner for the RQL parser.

mod support {
    #[path = "../support/parser_hardening/mod.rs"]
    pub mod parser_hardening;
}

use std::path::{Path, PathBuf};

use reddb_rql::ast::{QueryExpr, QueryWithCte};
use reddb_rql::parser::{self, ParseError, ParseErrorKind, Parser, ParserLimits};
use serde::Deserialize;
use support::parser_hardening::secret_redactor::{find_unmasked_secrets, UnmaskedHit};

#[derive(Debug, Deserialize)]
struct ConformanceCase {
    input: String,
    input_repeat_count: Option<usize>,
    input_prefix: Option<String>,
    input_suffix: Option<String>,
    expected_kind: Option<String>,
    expected_error_substring: Option<String>,
    expected_error_kind: Option<String>,
    max_depth: Option<usize>,
    max_input_bytes: Option<usize>,
    max_identifier_chars: Option<usize>,
    source: String,
    kind: String,
}

impl ConformanceCase {
    fn expanded_input(&self) -> String {
        format!(
            "{}{}{}",
            self.input_prefix.as_deref().unwrap_or(""),
            self.input.repeat(self.input_repeat_count.unwrap_or(1)),
            self.input_suffix.as_deref().unwrap_or("")
        )
    }

    fn parse(&self, input: &str) -> Result<QueryWithCte, ParseError> {
        if self.max_depth.is_none()
            && self.max_input_bytes.is_none()
            && self.max_identifier_chars.is_none()
        {
            return parser::parse(input);
        }
        let mut limits = ParserLimits::default();
        if let Some(v) = self.max_depth {
            limits.max_depth = v;
        }
        if let Some(v) = self.max_input_bytes {
            limits.max_input_bytes = v;
        }
        if let Some(v) = self.max_identifier_chars {
            limits.max_identifier_chars = v;
        }
        Parser::with_limits(input, limits)?.parse_with_cte()
    }
}

fn variant_name(q: &QueryExpr) -> &'static str {
    use QueryExpr::*;
    match q {
        Table(_) => "Table",
        Graph(_) => "Graph",
        Join(_) => "Join",
        Path(_) => "Path",
        Vector(_) => "Vector",
        Hybrid(_) => "Hybrid",
        Insert(_) => "Insert",
        Update(_) => "Update",
        Delete(_) => "Delete",
        CreateTable(_) => "CreateTable",
        DropTable(_) => "DropTable",
        DropGraph(_) => "DropGraph",
        DropVector(_) => "DropVector",
        DropDocument(_) => "DropDocument",
        DropKv(_) => "DropKv",
        DropCollection(_) => "DropCollection",
        Truncate(_) => "Truncate",
        AlterTable(_) => "AlterTable",
        GraphCommand(_) => "GraphCommand",
        SearchCommand(_) => "SearchCommand",
        Ask(_) => "Ask",
        CreateIndex(_) => "CreateIndex",
        DropIndex(_) => "DropIndex",
        ProbabilisticCommand(_) => "ProbabilisticCommand",
        CreateTimeSeries(_) => "CreateTimeSeries",
        DropTimeSeries(_) => "DropTimeSeries",
        CreateQueue(_) => "CreateQueue",
        AlterQueue(_) => "AlterQueue",
        DropQueue(_) => "DropQueue",
        QueueCommand(_) => "QueueCommand",
        CreateTree(_) => "CreateTree",
        DropTree(_) => "DropTree",
        TreeCommand(_) => "TreeCommand",
        SetConfig { .. } => "SetConfig",
        ShowConfig { .. } => "ShowConfig",
        SetSecret { .. } => "SetSecret",
        DeleteSecret { .. } => "DeleteSecret",
        ShowSecrets { .. } => "ShowSecrets",
        SetTenant(_) => "SetTenant",
        ShowTenant => "ShowTenant",
        ExplainAlter(_) => "ExplainAlter",
        CreateMigration(_) => "CreateMigration",
        ApplyMigration(_) => "ApplyMigration",
        RollbackMigration(_) => "RollbackMigration",
        ExplainMigration(_) => "ExplainMigration",
        Explain(_) => "Explain",
        TransactionControl(_) => "TransactionControl",
        MaintenanceCommand(_) => "MaintenanceCommand",
        CreateSchema(_) => "CreateSchema",
        DropSchema(_) => "DropSchema",
        CreateSequence(_) => "CreateSequence",
        DropSequence(_) => "DropSequence",
        CopyFrom(_) => "CopyFrom",
        CreateView(_) => "CreateView",
        DropView(_) => "DropView",
        RefreshMaterializedView(_) => "RefreshMaterializedView",
        CreatePolicy(_) => "CreatePolicy",
        DropPolicy(_) => "DropPolicy",
        CreateServer(_) => "CreateServer",
        DropServer(_) => "DropServer",
        CreateForeignTable(_) => "CreateForeignTable",
        DropForeignTable(_) => "DropForeignTable",
        Grant(_) => "Grant",
        Revoke(_) => "Revoke",
        CreateIamPolicy { .. } => "CreateIamPolicy",
        DropIamPolicy { .. } => "DropIamPolicy",
        AttachPolicy { .. } => "AttachPolicy",
        DetachPolicy { .. } => "DetachPolicy",
        ShowPolicies { .. } => "ShowPolicies",
        ShowEffectivePermissions { .. } => "ShowEffectivePermissions",
        SimulatePolicy { .. } => "SimulatePolicy",
        _ => "Unknown",
    }
}

fn collect_toml_cases(dir: &Path, out: &mut Vec<PathBuf>) {
    for entry in
        std::fs::read_dir(dir).unwrap_or_else(|e| panic!("cannot read {}: {e}", dir.display()))
    {
        let path = entry.unwrap().path();
        if path.is_dir() {
            collect_toml_cases(&path, out);
        } else if path.extension().is_some_and(|x| x == "toml") {
            out.push(path);
        }
    }
}

fn conformance_cases() -> Vec<(PathBuf, ConformanceCase)> {
    let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/conformance");
    let mut entries = Vec::new();
    collect_toml_cases(&dir, &mut entries);
    entries.sort();
    assert!(
        !entries.is_empty(),
        "no *.toml cases found in {}",
        dir.display()
    );
    entries
        .into_iter()
        .map(|path| {
            let raw = std::fs::read_to_string(&path)
                .unwrap_or_else(|e| panic!("read {}: {e}", path.display()));
            let case = toml::from_str(&raw)
                .unwrap_or_else(|e| panic!("parse toml {}: {e}", path.display()));
            (path, case)
        })
        .collect()
}

fn format_secret_violation(path: &Path, content: &str, hit: &UnmaskedHit) -> String {
    let prefix = &content[..hit.offset.min(content.len())];
    let line = prefix.bytes().filter(|&b| b == b'\n').count() + 1;
    let col = prefix.rsplit('\n').next().map(|s| s.len()).unwrap_or(0) + 1;
    format!(
        "  {}:{}:{col} - pattern={} matched={:?}",
        path.display(),
        line,
        hit.pattern,
        hit.matched
    )
}

fn validate_source_reference(root: &Path, source: &str) -> Result<(), String> {
    if source.starts_with("proptest-regression:") {
        return Ok(());
    }
    let (file, line) = source
        .rsplit_once(':')
        .ok_or("expected source in file:line form")?;
    let line: usize = line
        .parse()
        .map_err(|_| format!("source line is not numeric: {line:?}"))?;
    if line == 0 {
        return Err("source line must be 1-based".into());
    }
    let path = root.join(file);
    let count = std::fs::read_to_string(&path)
        .map_err(|e| format!("cannot read {}: {e}", path.display()))?
        .lines()
        .count();
    if line > count {
        return Err(format!(
            "source line {line} is past end of {} ({count} lines)",
            path.display()
        ));
    }
    Ok(())
}

fn parse_error_kind_name(kind: &ParseErrorKind) -> &'static str {
    match kind {
        ParseErrorKind::Syntax => "Syntax",
        ParseErrorKind::DepthLimit { .. } => "DepthLimit",
        ParseErrorKind::InputTooLarge { .. } => "InputTooLarge",
        ParseErrorKind::IdentifierTooLong { .. } => "IdentifierTooLong",
        ParseErrorKind::TokenLimit { .. } => "TokenLimit",
        ParseErrorKind::ValueOutOfRange { .. } => "ValueOutOfRange",
        ParseErrorKind::UnsupportedToken { .. } => "UnsupportedToken",
    }
}

#[test]
fn conformance_corpus() {
    let mut failures = Vec::new();
    for (path, case) in conformance_cases() {
        let name = path.file_name().unwrap().to_string_lossy();
        let input = case.expanded_input();
        match case.kind.as_str() {
            "positive" => match case.parse(&input) {
                Ok(qwc) => {
                    let got = variant_name(&qwc.query);
                    let expected = case.expected_kind.as_deref().unwrap_or("<missing>");
                    if got != expected {
                        failures.push(format!(
                            "[{name}] ({}) input={input} expected={expected} got={got}",
                            case.source
                        ));
                    }
                }
                Err(e) => failures.push(format!(
                    "[{name}] ({}) input={input} parse error: {e}",
                    case.source
                )),
            },
            "negative" => match case.parse(&input) {
                Ok(_) => failures.push(format!(
                    "[{name}] ({}) input={input} expected parse failure",
                    case.source
                )),
                Err(e) => {
                    let rendered = e.to_string();
                    match case.expected_error_substring.as_deref() {
                        None => failures.push(format!("[{name}] missing expected_error_substring")),
                        Some(sub) if !rendered.contains(sub) => {
                            failures.push(format!(
                                "[{name}] ({}) expected substring {sub:?} got {rendered}",
                                case.source
                            ));
                        }
                        _ => {
                            if let Some(ek) = case.expected_error_kind.as_deref() {
                                let got = parse_error_kind_name(&e.kind);
                                if got != ek {
                                    failures.push(format!(
                                        "[{name}] ({}) expected kind {ek} got {got} ({:?})",
                                        case.source, e.kind
                                    ));
                                }
                            }
                        }
                    }
                }
            },
            other => failures.push(format!("[{name}] unknown kind {other:?}")),
        }
    }
    assert!(
        failures.is_empty(),
        "conformance failures:\n\n{}",
        failures.join("\n\n")
    );
}

#[test]
fn conformance_sources_exist() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(|p| p.parent())
        .expect("crate lives under <repo>/crates/reddb-server")
        .to_path_buf();
    let failures: Vec<_> = conformance_cases()
        .into_iter()
        .filter_map(|(path, case)| {
            validate_source_reference(&root, &case.source)
                .err()
                .map(|e| {
                    format!(
                        "[{}] source {:?}: {e}",
                        path.file_name().unwrap().to_string_lossy(),
                        case.source
                    )
                })
        })
        .collect();
    assert!(
        failures.is_empty(),
        "conformance source reference failures:\n\n{}",
        failures.join("\n\n")
    );
}

#[test]
fn positive_conformance_corpus_covers_documented_parser_surface() {
    let positives: Vec<String> = conformance_cases()
        .into_iter()
        .filter(|(_, c)| c.kind == "positive")
        .map(|(_, c)| c.expanded_input().to_ascii_uppercase())
        .collect();
    assert!(
        positives.len() >= 40,
        "expected >= 40 positive cases, found {}",
        positives.len()
    );
    let required: &[(&str, fn(&str) -> bool)] = &[
        ("SELECT", |u| u.starts_with("SELECT ")),
        ("INSERT", |u| u.starts_with("INSERT ")),
        ("CREATE TABLE", |u| u.starts_with("CREATE TABLE ")),
        ("CREATE INDEX", |u| u.starts_with("CREATE INDEX ")),
        ("CREATE QUEUE", |u| u.starts_with("CREATE QUEUE ")),
        ("CREATE TIMESERIES", |u| u.starts_with("CREATE TIMESERIES ")),
        ("CREATE VIEW", |u| u.starts_with("CREATE VIEW ")),
        ("UPDATE", |u| u.starts_with("UPDATE ")),
        ("DELETE", |u| u.starts_with("DELETE ")),
        ("QUEUE command", |u| u.starts_with("QUEUE ")),
        ("GRAPH", |u| {
            u.starts_with("MATCH ") || u.starts_with("PATH ")
        }),
        ("VECTOR SEARCH", |u| {
            u.contains("VECTOR SEARCH") || u.starts_with("SEARCH SIMILAR ")
        }),
        ("HYBRID", |u| u.contains("HYBRID")),
        ("FROM ANY", |u| u.starts_with("FROM ANY ")),
    ];
    let missing: Vec<_> = required
        .iter()
        .filter_map(|(label, pred)| (!positives.iter().any(|u| pred(u))).then_some(*label))
        .collect();
    assert!(
        missing.is_empty(),
        "missing required parser surfaces: {}",
        missing.join(", ")
    );
}

#[test]
fn conformance_corpus_contains_no_unmasked_secret_shapes() {
    let mut violations = Vec::new();
    for (path, case) in conformance_cases() {
        let raw = std::fs::read_to_string(&path).unwrap();
        for hit in find_unmasked_secrets(&raw) {
            violations.push(format_secret_violation(&path, &raw, &hit));
        }
        let input = case.expanded_input();
        for hit in find_unmasked_secrets(&input) {
            violations.push(format_secret_violation(&path, &input, &hit));
        }
    }
    assert!(
        violations.is_empty(),
        "unmasked secret-shaped substrings:\n{}",
        violations.join("\n")
    );
}
