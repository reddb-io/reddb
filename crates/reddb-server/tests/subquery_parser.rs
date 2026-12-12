//! Parser hardening property suite for subqueries (issue #106).

mod support {
    pub mod parser_hardening;
}

use proptest::prelude::*;
use reddb_rql::parser::{self, ParseErrorKind, ParserLimits};
use support::parser_hardening::{
    self as harness, assert_corpus_no_panic, assert_rql_roundtrips,
    corpus::subquery_adversarial_inputs, one_of_static, subquery_grammar, HardenedParser,
    RqlParser,
};

#[test]
fn subquery_parser_does_not_panic_on_adversarial_corpus() {
    assert_corpus_no_panic::<RqlParser>("subquery", subquery_adversarial_inputs());
}

fn assert_deep_subquery_rejects(input: String) {
    let handle = std::thread::Builder::new()
        .stack_size(8 * 1024 * 1024)
        .spawn(move || {
            let err = parser::parse(&input).expect_err("must error, not panic");
            assert!(
                matches!(
                    err.kind,
                    ParseErrorKind::DepthLimit {
                        limit_name: "max_depth",
                        ..
                    } | ParseErrorKind::Syntax
                ),
                "expected DepthLimit or Syntax (Phase A), got: {:?}",
                err.kind
            );
        })
        .expect("spawn deep-subquery thread");
    handle.join().expect("deep-subquery thread must not panic");
}

#[test]
fn dos_limit_deeply_nested_select_subquery_does_not_overflow_stack() {
    assert_deep_subquery_rejects(subquery_grammar::nested_scalar_subquery(200));
}

#[test]
fn dos_limit_deeply_nested_from_subquery_returns_depth_limit() {
    let depth = 200usize;
    let mut s = "FROM (SELECT * ".repeat(depth);
    s.push_str("FROM t");
    for i in 0..depth {
        s.push_str(&format!(") AS a{i}"));
    }
    assert_deep_subquery_rejects(s);
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 256, max_shrink_iters: 64, ..ProptestConfig::default() })]

    #[test]
    fn proptest_where_in_subquery_no_panic(s in subquery_grammar::where_in_subquery_stmt()) {
        harness::roundtrip_property::<RqlParser>(&s);
    }

    #[test]
    fn proptest_where_exists_subquery_no_panic(s in subquery_grammar::where_exists_subquery_stmt()) {
        harness::roundtrip_property::<RqlParser>(&s);
    }

    #[test]
    fn proptest_scalar_subquery_no_panic(s in subquery_grammar::scalar_subquery_stmt()) {
        harness::roundtrip_property::<RqlParser>(&s);
    }

    #[test]
    fn proptest_from_aliased_subquery_roundtrips(s in subquery_grammar::from_aliased_subquery_stmt()) {
        assert_rql_roundtrips(&s, "FROM (SELECT …) AS sub")?;
    }

    #[test]
    fn proptest_correlated_subquery_no_panic(s in subquery_grammar::correlated_subquery_stmt()) {
        harness::roundtrip_property::<RqlParser>(&s);
    }

    #[test]
    fn proptest_subquery_arbitrary_suffix_no_panic(
        prefix in one_of_static(&[
            "SELECT * FROM t WHERE x IN (",
            "SELECT * FROM t WHERE EXISTS (",
            "SELECT * FROM t WHERE x = (SELECT ",
            "FROM (SELECT ",
            "FROM (SELECT id FROM t) AS ",
        ]),
        suffix in ".{0,256}",
    ) {
        harness::roundtrip_property::<RqlParser>(&format!("{prefix}{suffix}"));
    }

    #[test]
    fn proptest_subquery_depth_limit_enforced(depth in 40usize..120) {
        let limits = ParserLimits { max_depth: 16, ..ParserLimits::default() };
        let input = subquery_grammar::nested_in_subquery(depth);
        prop_assert!(
            RqlParser::parse_with_limits(&input, limits).is_err(),
            "deeply nested subquery must error under tight depth"
        );
    }
}
