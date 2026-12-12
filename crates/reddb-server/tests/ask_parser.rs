//! Parser hardening test suite for the ASK / AI-extension surface (issue #101).

mod support {
    pub mod parser_hardening;
}

use proptest::prelude::*;
use reddb_rql::ast::{QueryExpr, SearchCommand};
use reddb_rql::parser;
use support::parser_hardening::{
    self as harness, ask_grammar, assert_corpus_no_panic, assert_oversized_err,
    assert_rql_roundtrips, corpus::ask_adversarial_inputs, one_of_static, parse_query,
    HardenedParser, RqlParser,
};

#[test]
fn ask_parser_does_not_panic_on_adversarial_corpus() {
    assert_corpus_no_panic::<RqlParser>("ask", ask_adversarial_inputs());
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 256, max_shrink_iters: 64, ..ProptestConfig::default() })]

    #[test]
    fn proptest_ask_full_shape_roundtrips(s in ask_grammar::ask_stmt()) {
        assert_rql_roundtrips(&s, "ask full shape")?;
    }

    #[test]
    fn proptest_ask_using_provider_roundtrips(s in ask_grammar::ask_using_provider_stmt()) {
        assert_rql_roundtrips(&s, "ask USING <provider>")?;
    }

    #[test]
    fn proptest_ask_model_ident_roundtrips(s in ask_grammar::ask_model_ident_stmt()) {
        assert_rql_roundtrips(&s, "ask MODEL '<name>'")?;
    }

    #[test]
    fn proptest_search_context_roundtrips(s in ask_grammar::search_context_stmt()) {
        assert_rql_roundtrips(&s, "search context")?;
    }

    #[test]
    fn proptest_ask_depth_scope_roundtrips(s in ask_grammar::ask_depth_scope_stmt()) {
        assert_rql_roundtrips(&s, "ask DEPTH/LIMIT")?;
    }

    #[test]
    fn proptest_ask_removed_clauses_reject(s in ask_grammar::ask_removed_clause_stmt()) {
        harness::roundtrip_property::<RqlParser>(&s);
        prop_assert!(RqlParser::parse(&s).is_err(), "removed AS RQL / EXECUTE clause must not parse: {s}");
    }

    #[test]
    fn proptest_ask_arbitrary_suffix_no_panic(
        prefix in one_of_static(&["ASK ", "ASK 'q' ", "SEARCH CONTEXT ", "SEARCH CONTEXT 'q' "]),
        suffix in ".{0,512}",
    ) {
        harness::roundtrip_property::<RqlParser>(&format!("{prefix}{suffix}"));
    }

    #[test]
    fn proptest_ask_input_size_limit_enforced(len in 200usize..2000) {
        assert_oversized_err(&format!("ASK '{}'", "x".repeat(len)), "oversized ASK question")?;
    }
}

fn parse_ask(input: &str) -> reddb_rql::ast::AskQuery {
    match parse_query(input) {
        QueryExpr::Ask(ask) => ask,
        other => panic!("expected Ask, got {other:?}"),
    }
}

#[test]
fn ask_minimal_question_parses() {
    let ask = parse_ask("ASK 'why is the sky blue?'");
    assert_eq!(ask.question, "why is the sky blue?");
    assert_eq!(
        (
            ask.provider,
            ask.model,
            ask.depth,
            ask.limit,
            ask.collection
        ),
        (None, None, None, None, None)
    );
}

#[test]
fn ask_with_model_only_parses() {
    let ask = parse_ask("ASK 'q' MODEL 'gpt-4o-mini'");
    assert_eq!(ask.question, "q");
    assert_eq!(ask.model.as_deref(), Some("gpt-4o-mini"));
    assert_eq!(ask.provider, None);
}

#[test]
fn ask_with_depth_limit_collection_parses() {
    let ask = parse_ask("ASK 'q' DEPTH 3 LIMIT 25 MIN_SCORE 0.7 COLLECTION docs");
    assert_eq!(
        (
            ask.depth,
            ask.limit,
            ask.min_score,
            ask.collection.as_deref(),
            ask.provider
        ),
        (Some(3), Some(25), Some(0.7), Some("docs"), None)
    );
}

#[test]
fn ask_full_chain_without_using_parses() {
    let ask = parse_ask(
        "ASK 'what happened?' MODEL 'claude-3-5-sonnet' DEPTH 2 LIMIT 50 MIN_SCORE 0.7 COLLECTION events",
    );
    assert_eq!(ask.question, "what happened?");
    assert_eq!(ask.model.as_deref(), Some("claude-3-5-sonnet"));
    assert_eq!(
        (
            ask.depth,
            ask.limit,
            ask.min_score,
            ask.collection.as_deref(),
            ask.provider
        ),
        (Some(2), Some(50), Some(0.7), Some("events"), None)
    );
}

#[test]
fn ask_using_provider_parses() {
    let ask = parse_ask("ASK 'who?' USING openai");
    assert_eq!(ask.question, "who?");
    assert_eq!(ask.provider.as_deref(), Some("openai"));
}

#[test]
fn search_context_minimal_parses_with_defaults() {
    match parse_query("SEARCH CONTEXT 'find this'") {
        QueryExpr::SearchCommand(SearchCommand::Context {
            query,
            field,
            collection,
            limit,
            depth,
            ..
        }) => {
            assert_eq!(
                (query.as_str(), field, collection, limit, depth),
                ("find this", None, None, 25, 1)
            );
        }
        other => panic!("expected SearchCommand::Context, got {other:?}"),
    }
}

#[test]
fn search_context_full_clause_chain_parses() {
    match parse_query(
        "SEARCH CONTEXT '000.000.000-00' FIELD cpf COLLECTION customers LIMIT 50 DEPTH 2",
    ) {
        QueryExpr::SearchCommand(SearchCommand::Context {
            query,
            field,
            collection,
            limit,
            depth,
            ..
        }) => {
            assert_eq!(
                (
                    query.as_str(),
                    field.as_deref(),
                    collection.as_deref(),
                    limit,
                    depth
                ),
                ("000.000.000-00", Some("cpf"), Some("customers"), 50, 2)
            );
        }
        other => panic!("expected SearchCommand::Context, got {other:?}"),
    }
}

#[test]
fn ask_plan_clause_sets_plan_only() {
    let ask = parse_ask("ASK 'who owns passport FDD-12313?' PLAN");
    assert!(ask.plan_only, "PLAN should set plan_only");
    assert!(!ask.explain);
}

#[test]
fn ask_plan_specified_twice_errors() {
    let err = parser::parse("ASK 'q' PLAN PLAN").expect_err("double PLAN must error");
    assert!(
        err.to_string().contains("PLAN specified more than once"),
        "got: {err}"
    );
}

#[test]
fn ask_as_rql_clause_is_removed_with_didactic_error() {
    let err =
        parser::parse("ASK 'who owns passport FDD-12313?' AS RQL").expect_err("AS RQL was removed");
    assert!(
        err.to_string().contains("AS RQL was removed") && err.to_string().contains("PLAN"),
        "got: {err}"
    );
}

#[test]
fn ask_execute_clause_is_removed_with_didactic_error() {
    let err = parser::parse("ASK 'list travelers' EXECUTE").expect_err("EXECUTE was removed");
    assert!(
        err.to_string().contains("EXECUTE was removed") && err.to_string().contains("PLAN"),
        "got: {err}"
    );
}

mod candidate_validation {
    use reddb_server::runtime::ai::ask_rql_planner::{validate_candidate, CandidateDisposition};

    #[test]
    fn invalid_candidate_is_rejected_by_parser() {
        let err = validate_candidate("not valid rql at all").unwrap_err();
        assert!(err.to_string().contains("invalid RQL candidate"), "{err}");
    }

    #[test]
    fn read_only_select_is_classified_read_only() {
        let out =
            validate_candidate("SELECT * FROM travelers WHERE passport = 'FDD-12313'").unwrap();
        assert_eq!(out.disposition, CandidateDisposition::ReadOnly);
        assert!(out.is_read_only());
    }

    #[test]
    fn mutating_delete_is_classified_mutating() {
        let out = validate_candidate("DELETE FROM travelers WHERE passport = 'FDD-12313'").unwrap();
        assert_eq!(out.disposition, CandidateDisposition::Mutating);
        assert_eq!(out.statement_type, "delete");
    }
}

#[test]
fn ask_lowercase_keyword_parses() {
    let ask = parse_ask("ask 'q' depth 3");
    assert_eq!(ask.question, "q");
    assert_eq!(ask.depth, Some(3));
}
