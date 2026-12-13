//! Parser hardening test suite for probabilistic data structures (issue #105).

mod support {
    pub mod parser_hardening;
}

use proptest::prelude::*;
use reddb_rql::ast::{ProbabilisticCommand, QueryExpr};
use reddb_rql::parser;
use support::parser_hardening::{
    self as harness, assert_corpus_no_panic, assert_oversized_err, assert_rql_roundtrips,
    corpus::probabilistic_adversarial_inputs, one_of_static, parse_query, probabilistic_grammar,
    RqlParser,
};

#[test]
fn probabilistic_parser_does_not_panic_on_adversarial_corpus() {
    assert_corpus_no_panic::<RqlParser>("probabilistic", probabilistic_adversarial_inputs());
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 256, max_shrink_iters: 64, ..ProptestConfig::default() })]

    #[test]
    fn proptest_create_drop_roundtrips(s in probabilistic_grammar::create_drop_stmt()) {
        assert_rql_roundtrips(&s, "create/drop")?;
    }

    #[test]
    fn proptest_hll_op_roundtrips(s in probabilistic_grammar::hll_op_stmt()) {
        assert_rql_roundtrips(&s, "hll op")?;
    }

    #[test]
    fn proptest_sketch_op_roundtrips(s in probabilistic_grammar::sketch_op_stmt()) {
        assert_rql_roundtrips(&s, "sketch op")?;
    }

    #[test]
    fn proptest_filter_op_roundtrips(s in probabilistic_grammar::filter_op_stmt()) {
        assert_rql_roundtrips(&s, "filter op")?;
    }

    #[test]
    fn proptest_modifier_roundtrips(s in probabilistic_grammar::modifier_stmt()) {
        assert_rql_roundtrips(&s, "modifier")?;
    }

    #[test]
    fn proptest_probabilistic_arbitrary_suffix_no_panic(
        prefix in one_of_static(&[
            "CREATE HLL ", "CREATE SKETCH ", "CREATE FILTER ", "HLL ADD ", "HLL COUNT ",
            "SKETCH ADD ", "FILTER ADD ", "FILTER CHECK ", "FILTER DELETE ", "DROP FILTER ",
        ]),
        suffix in ".{0,512}",
    ) {
        harness::roundtrip_property::<RqlParser>(&format!("{prefix}{suffix}"));
    }

    #[test]
    fn proptest_probabilistic_input_size_limit_enforced(len in 200usize..2000) {
        assert_oversized_err(
            &format!("CREATE FILTER {} CAPACITY 100", "x".repeat(len)),
            "oversized probabilistic input",
        )?;
    }
}

fn parse_prob(input: &str) -> ProbabilisticCommand {
    match parse_query(input) {
        QueryExpr::ProbabilisticCommand(cmd) => cmd,
        other => panic!("expected ProbabilisticCommand, got {other:?}"),
    }
}

#[test]
fn happy_create_hll_bare_parses() {
    match parse_prob("CREATE HLL visitors") {
        ProbabilisticCommand::CreateHll {
            name,
            precision,
            if_not_exists,
        } => {
            assert_eq!(
                (name.as_str(), precision, if_not_exists),
                ("visitors", 14, false)
            );
        }
        other => panic!("expected CreateHll, got {other:?}"),
    }
}

#[test]
fn happy_create_hll_if_not_exists_parses() {
    match parse_prob("CREATE HLL IF NOT EXISTS visitors") {
        ProbabilisticCommand::CreateHll { if_not_exists, .. } => assert!(if_not_exists),
        other => panic!("expected CreateHll, got {other:?}"),
    }
}

#[test]
fn happy_create_hll_precision_parses() {
    match parse_prob("CREATE HLL visitors PRECISION 14") {
        ProbabilisticCommand::CreateHll {
            name,
            precision,
            if_not_exists,
        } => {
            assert_eq!(
                (name.as_str(), precision, if_not_exists),
                ("visitors", 14, false)
            );
        }
        other => panic!("expected CreateHll, got {other:?}"),
    }
}

#[test]
fn happy_hll_add_collects_string_elements() {
    match parse_prob("HLL ADD visitors 'alice' 'bob' 'carol'") {
        ProbabilisticCommand::HllAdd { name, elements } => {
            assert_eq!(name, "visitors");
            assert_eq!(elements, vec!["alice", "bob", "carol"]);
        }
        other => panic!("expected HllAdd, got {other:?}"),
    }
}

#[test]
fn happy_hll_count_multi_name_parses() {
    match parse_prob("HLL COUNT visitors_a visitors_b visitors_c") {
        ProbabilisticCommand::HllCount { names } => {
            assert_eq!(names, vec!["visitors_a", "visitors_b", "visitors_c"]);
        }
        other => panic!("expected HllCount, got {other:?}"),
    }
}

#[test]
fn happy_create_sketch_with_width_parses() {
    match parse_prob("CREATE SKETCH events WIDTH 5000") {
        ProbabilisticCommand::CreateSketch {
            name,
            width,
            depth,
            if_not_exists,
        } => {
            assert_eq!(
                (name.as_str(), width, depth, if_not_exists),
                ("events", 5000, 5, false)
            );
        }
        other => panic!("expected CreateSketch, got {other:?}"),
    }
}

#[test]
fn happy_sketch_add_with_count_parses() {
    match parse_prob("SKETCH ADD events 'click' 7") {
        ProbabilisticCommand::SketchAdd {
            name,
            element,
            count,
        } => {
            assert_eq!(
                (name.as_str(), element.as_str(), count),
                ("events", "click", 7)
            );
        }
        other => panic!("expected SketchAdd, got {other:?}"),
    }
}

#[test]
fn happy_sketch_add_default_count_is_one() {
    match parse_prob("SKETCH ADD events 'click'") {
        ProbabilisticCommand::SketchAdd { count, .. } => {
            assert_eq!(count, 1, "default count pinned at 1")
        }
        other => panic!("expected SketchAdd, got {other:?}"),
    }
}

#[test]
fn happy_create_filter_with_capacity_parses() {
    match parse_prob("CREATE FILTER seen CAPACITY 200000") {
        ProbabilisticCommand::CreateFilter {
            name,
            capacity,
            if_not_exists,
        } => {
            assert_eq!(
                (name.as_str(), capacity, if_not_exists),
                ("seen", 200_000, false)
            );
        }
        other => panic!("expected CreateFilter, got {other:?}"),
    }
}

#[test]
fn happy_create_filter_default_capacity_is_100k() {
    match parse_prob("CREATE FILTER seen") {
        ProbabilisticCommand::CreateFilter { capacity, .. } => {
            assert_eq!(capacity, 100_000, "default capacity pinned at 100k");
        }
        other => panic!("expected CreateFilter, got {other:?}"),
    }
}

#[test]
fn happy_filter_add_check_delete_roundtrip() {
    match parse_prob("FILTER ADD seen 'user-42'") {
        ProbabilisticCommand::FilterAdd { name, element } => {
            assert_eq!((name, element), ("seen".into(), "user-42".into()))
        }
        other => panic!("expected FilterAdd, got {other:?}"),
    }
    match parse_prob("FILTER CHECK seen 'user-42'") {
        ProbabilisticCommand::FilterCheck { name, element } => {
            assert_eq!((name, element), ("seen".into(), "user-42".into()))
        }
        other => panic!("expected FilterCheck, got {other:?}"),
    }
    match parse_prob("FILTER DELETE seen 'user-42'") {
        ProbabilisticCommand::FilterDelete { name, element } => {
            assert_eq!((name, element), ("seen".into(), "user-42".into()))
        }
        other => panic!("expected FilterDelete, got {other:?}"),
    }
}

#[test]
fn happy_filter_count_and_drop_filter_if_exists() {
    match parse_prob("FILTER COUNT seen") {
        ProbabilisticCommand::FilterCount { name } => assert_eq!(name, "seen"),
        other => panic!("expected FilterCount, got {other:?}"),
    }
    match parse_prob("DROP FILTER IF EXISTS seen") {
        ProbabilisticCommand::DropFilter { name, if_exists } => {
            assert_eq!((name.as_str(), if_exists), ("seen", true));
        }
        other => panic!("expected DropFilter, got {other:?}"),
    }
}

#[test]
fn sketch_depth_clause_parses() {
    match parse_prob("CREATE SKETCH events DEPTH 5") {
        ProbabilisticCommand::CreateSketch { width, depth, .. } => {
            assert_eq!((width, depth), (1000, 5));
        }
        other => panic!("expected CreateSketch, got {other:?}"),
    }
}

#[test]
fn filter_capacity_zero_rejected() {
    assert!(
        parser::parse("CREATE FILTER seen CAPACITY 0").is_err(),
        "CAPACITY=0 should be rejected"
    );
}

#[test]
fn sketch_width_zero_rejected() {
    assert!(
        parser::parse("CREATE SKETCH events WIDTH 0").is_err(),
        "WIDTH=0 should be rejected"
    );
}

#[test]
fn filter_capacity_negative_surfaces_positive_integer_error() {
    let e =
        parser::parse("CREATE FILTER seen CAPACITY -1").expect_err("CAPACITY -1 should not parse");
    assert!(
        format!("{e}")
            .to_lowercase()
            .contains("must be a positive integer"),
        "expected 'must be a positive integer' message, got: {e}"
    );
}
