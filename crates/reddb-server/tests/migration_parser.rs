//! Parser hardening test suite for the migration DSL (issue #88).

mod support {
    pub mod parser_hardening;
}

use proptest::prelude::*;
use reddb_rql::ast::{ApplyMigrationTarget, QueryExpr};
use reddb_rql::parser;
use support::parser_hardening::{
    self as harness, assert_corpus_no_panic, assert_oversized_err, assert_rql_roundtrips,
    corpus::migration_adversarial_inputs, migration_grammar, one_of_static, parse_query, RqlParser,
};

#[test]
fn migration_parser_does_not_panic_on_adversarial_corpus() {
    assert_corpus_no_panic::<RqlParser>("migration", migration_adversarial_inputs());
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 128, max_shrink_iters: 64, ..ProptestConfig::default() })]

    #[test]
    fn proptest_create_migration_roundtrips(s in migration_grammar::create_migration_stmt()) {
        assert_rql_roundtrips(&s, "create migration")?;
    }

    #[test]
    fn proptest_apply_migration_roundtrips(s in migration_grammar::apply_migration_stmt()) {
        assert_rql_roundtrips(&s, "apply migration")?;
    }

    #[test]
    fn proptest_rollback_migration_roundtrips(s in migration_grammar::rollback_migration_stmt()) {
        assert_rql_roundtrips(&s, "rollback migration")?;
    }

    #[test]
    fn proptest_explain_migration_roundtrips(s in migration_grammar::explain_migration_stmt()) {
        assert_rql_roundtrips(&s, "explain migration")?;
    }

    #[test]
    fn proptest_migration_arbitrary_suffix_no_panic(
        prefix in one_of_static(&[
            "CREATE MIGRATION ",
            "APPLY MIGRATION ",
            "ROLLBACK MIGRATION ",
            "EXPLAIN MIGRATION ",
        ]),
        suffix in ".{0,512}",
    ) {
        harness::roundtrip_property::<RqlParser>(&format!("{prefix}{suffix}"));
    }

    #[test]
    fn proptest_migration_input_size_limit_enforced(len in 200usize..2000) {
        assert_oversized_err(&format!("CREATE MIGRATION m1 AS {}", "x".repeat(len)), "oversized migration body")?;
    }
}

#[test]
fn create_migration_with_single_dependency_parses() {
    match parse_query("CREATE MIGRATION m1 DEPENDS ON m0 AS CREATE TABLE t (id INTEGER)") {
        QueryExpr::CreateMigration(cm) => {
            assert_eq!(cm.name, "m1");
            assert_eq!(cm.depends_on, vec!["m0".to_string()]);
        }
        other => panic!("expected CreateMigration, got {other:?}"),
    }
}

#[test]
fn create_migration_with_multiple_dependencies_parses() {
    match parse_query("CREATE MIGRATION m1 DEPENDS ON m0, m_alpha AS CREATE TABLE t (id INTEGER)") {
        QueryExpr::CreateMigration(cm) => {
            assert_eq!(cm.name, "m1");
            assert_eq!(cm.depends_on, vec!["m0".to_string(), "m_alpha".to_string()]);
        }
        other => panic!("expected CreateMigration, got {other:?}"),
    }
}

#[test]
fn apply_migration_for_tenant_parses_with_tenant_scope() {
    match parse_query("APPLY MIGRATION m1 FOR TENANT 't1'") {
        QueryExpr::ApplyMigration(am) => {
            assert!(matches!(am.target, ApplyMigrationTarget::Named(ref n) if n == "m1"));
            assert_eq!(am.for_tenant.as_deref(), Some("t1"));
        }
        other => panic!("expected ApplyMigration, got {other:?}"),
    }
}

#[test]
fn apply_without_migration_keyword_returns_parse_error() {
    let err = parser::parse("APPLY m1").expect_err("APPLY <name> without MIGRATION must error");
    assert!(
        matches!(err.kind, parser::ParseErrorKind::Syntax),
        "expected Syntax error, got {:?}",
        err.kind
    );
    assert!(
        err.to_string().contains("MIGRATION"),
        "error should mention MIGRATION, got: {err}"
    );
}
