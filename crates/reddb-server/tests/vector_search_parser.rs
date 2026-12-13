//! Parser hardening test suite for the vector-search surface (issue #100).

mod support {
    pub mod parser_hardening;
}

use proptest::prelude::*;
use support::parser_hardening::{
    self as harness, assert_corpus_no_panic, assert_oversized_err, assert_rql_roundtrips,
    corpus::vector_search_adversarial_inputs, one_of_static, vector_search_grammar, RqlParser,
};

#[test]
fn vector_parser_does_not_panic_on_adversarial_corpus() {
    assert_corpus_no_panic::<RqlParser>("vector-search", vector_search_adversarial_inputs());
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 256, max_shrink_iters: 64, ..ProptestConfig::default() })]

    #[test]
    fn proptest_search_similar_vector_roundtrips(s in vector_search_grammar::search_similar_vector_stmt()) {
        assert_rql_roundtrips(&s, "SEARCH SIMILAR vector")?;
    }

    #[test]
    fn proptest_search_similar_text_roundtrips(s in vector_search_grammar::search_similar_text_stmt()) {
        assert_rql_roundtrips(&s, "SEARCH SIMILAR TEXT")?;
    }

    #[test]
    fn proptest_insert_auto_embed_roundtrips(s in vector_search_grammar::insert_auto_embed_stmt()) {
        assert_rql_roundtrips(&s, "INSERT WITH AUTO EMBED")?;
    }

    #[test]
    fn proptest_vector_search_roundtrips(s in vector_search_grammar::vector_search_stmt()) {
        assert_rql_roundtrips(&s, "VECTOR SEARCH")?;
    }

    #[test]
    fn proptest_search_hybrid_roundtrips(s in vector_search_grammar::search_hybrid_stmt()) {
        assert_rql_roundtrips(&s, "SEARCH HYBRID")?;
    }

    #[test]
    fn proptest_hybrid_from_roundtrips(s in vector_search_grammar::hybrid_from_stmt()) {
        assert_rql_roundtrips(&s, "HYBRID FROM")?;
    }

    #[test]
    fn proptest_vector_arbitrary_suffix_no_panic(
        prefix in one_of_static(&[
            "SEARCH SIMILAR ",
            "SEARCH SIMILAR TEXT ",
            "SEARCH HYBRID ",
            "VECTOR SEARCH ",
            "HYBRID FROM ",
            "INSERT INTO t (a) VALUES ('x') WITH AUTO EMBED ",
        ]),
        suffix in ".{0,512}",
    ) {
        harness::roundtrip_property::<RqlParser>(&format!("{prefix}{suffix}"));
    }

    #[test]
    fn proptest_vector_input_size_limit_enforced(dim in 200usize..2000) {
        let input = format!("SEARCH SIMILAR [{}] COLLECTION c", vec!["0.1"; dim].join(","));
        assert_oversized_err(&input, "oversized vector input")?;
    }
}
