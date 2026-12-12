//! Pinned vector-search parse-error snapshots and happy-path regressions (issue #100).

mod support {
    pub mod parser_hardening;
}

use reddb_rql::ast::{FusionStrategy, QueryExpr, SearchCommand, VectorSource};
use support::parser_hardening::parse_query;

parse_error_snaps! {
    redacted;
    search_similar_eof_after_keyword => "SEARCH SIMILAR",
    search_similar_unterminated_literal => "SEARCH SIMILAR [0.1, 0.2 COLLECTION c",
    search_similar_dangling_comma_in_literal => "SEARCH SIMILAR [0.1, 0.2,] COLLECTION c",
    search_similar_no_collection_keyword => "SEARCH SIMILAR [0.1, 0.2]",
    search_similar_eof_after_collection => "SEARCH SIMILAR [0.1, 0.2] COLLECTION",
    search_similar_garbage_in_literal => "SEARCH SIMILAR [0.1, @#$, 0.3] COLLECTION c",
    search_similar_nan_in_literal => "SEARCH SIMILAR [0.1, NaN, 0.3] COLLECTION c",
    search_similar_inf_in_literal => "SEARCH SIMILAR [0.1, Infinity, 0.3] COLLECTION c",
    search_similar_min_score_no_value => "SEARCH SIMILAR [0.1, 0.2] COLLECTION c MIN_SCORE",
    search_similar_using_no_provider => "SEARCH SIMILAR [0.1, 0.2] COLLECTION c USING",
    search_similar_text_no_string => "SEARCH SIMILAR TEXT COLLECTION c",
    search_similar_text_unterminated => "SEARCH SIMILAR TEXT 'unterminated COLLECTION c",
    search_hybrid_neither_set => "SEARCH HYBRID COLLECTION c LIMIT 10",
    search_hybrid_eof => "SEARCH HYBRID",
    vector_search_eof_after_keyword => "VECTOR SEARCH",
    vector_search_no_similar_to => "VECTOR SEARCH e [0.1, 0.2]",
    vector_search_bad_metric => "VECTOR SEARCH e SIMILAR TO [0.1] METRIC GLORP LIMIT 5",
    vector_search_include_garbage => "VECTOR SEARCH e SIMILAR TO [0.1] INCLUDE GLORP",
    hybrid_from_no_fusion => "HYBRID FROM hosts VECTOR SEARCH e SIMILAR TO [0.1] LIMIT 10",
    hybrid_from_unknown_fusion => "HYBRID FROM hosts VECTOR SEARCH e SIMILAR TO [0.1] FUSION GLORP LIMIT 10",
    auto_embed_using_no_provider => "INSERT INTO t (a) VALUES ('x') WITH AUTO EMBED (a) USING",
    auto_embed_model_no_string => "INSERT INTO t (a) VALUES ('x') WITH AUTO EMBED (a) USING openai MODEL",
    auto_embed_dangling_field_comma => "INSERT INTO t (a, b) VALUES ('x', 'y') WITH AUTO EMBED (a, b,)",
}

#[test]
fn happy_search_similar_vector_minimal() {
    match parse_query("SEARCH SIMILAR [0.1, 0.2, 0.3] COLLECTION embeddings") {
        QueryExpr::SearchCommand(SearchCommand::Similar {
            vector,
            text,
            collection,
            limit,
            min_score,
            provider,
            ..
        }) => {
            assert_eq!(
                (
                    vector.len(),
                    text,
                    collection.as_str(),
                    limit,
                    min_score,
                    provider
                ),
                (3, None, "embeddings", 10, 0.0, None)
            );
        }
        other => panic!("expected SearchCommand::Similar, got {other:?}"),
    }
}

#[test]
fn happy_search_similar_vector_full_clauses() {
    match parse_query(
        "SEARCH SIMILAR [0.1, 0.2] COLLECTION embeddings LIMIT 25 MIN_SCORE 0.75 USING openai",
    ) {
        QueryExpr::SearchCommand(SearchCommand::Similar {
            collection,
            limit,
            min_score,
            provider,
            ..
        }) => {
            assert_eq!(
                (collection.as_str(), limit, provider.as_deref()),
                ("embeddings", 25, Some("openai"))
            );
            assert!((min_score - 0.75).abs() < 1e-4);
        }
        other => panic!("expected SearchCommand::Similar, got {other:?}"),
    }
}

#[test]
fn happy_search_similar_text_semantic() {
    match parse_query("SEARCH SIMILAR TEXT 'find vulnerabilities' COLLECTION cves LIMIT 5") {
        QueryExpr::SearchCommand(SearchCommand::Similar {
            vector,
            text,
            collection,
            limit,
            ..
        }) => {
            assert!(vector.is_empty());
            assert_eq!(
                (text.as_deref(), collection.as_str(), limit),
                (Some("find vulnerabilities"), "cves", 5)
            );
        }
        other => panic!("expected SearchCommand::Similar, got {other:?}"),
    }
}

#[test]
fn happy_search_hybrid_vector_and_text() {
    match parse_query("SEARCH HYBRID SIMILAR [0.1, 0.2] TEXT 'ssh exploit' COLLECTION svc LIMIT 30")
    {
        QueryExpr::SearchCommand(SearchCommand::Hybrid {
            vector,
            query,
            collection,
            limit,
            ..
        }) => {
            assert_eq!(vector.as_ref().expect("vector").len(), 2);
            assert_eq!(
                (query.as_deref(), collection.as_str(), limit),
                (Some("ssh exploit"), "svc", 30)
            );
        }
        other => panic!("expected SearchCommand::Hybrid, got {other:?}"),
    }
}

#[test]
fn happy_vector_search_full_clauses() {
    match parse_query(
        "VECTOR SEARCH e SIMILAR TO [0.1, 0.2, 0.3] METRIC COSINE THRESHOLD 0.5 INCLUDE VECTORS INCLUDE METADATA LIMIT 100",
    ) {
        QueryExpr::Vector(v) => {
            assert_eq!((v.collection.as_str(), v.k, v.threshold.is_some(), v.metric.is_some(), v.include_vectors, v.include_metadata), ("e", 100, true, true, true, true));
            assert!(matches!(v.query_vector, VectorSource::Literal(ref vals) if vals.len() == 3));
        }
        other => panic!("expected QueryExpr::Vector, got {other:?}"),
    }
}

#[test]
fn happy_vector_search_text_source() {
    match parse_query("VECTOR SEARCH cves SIMILAR TO 'remote code execution' LIMIT 5") {
        QueryExpr::Vector(v) => {
            assert_eq!((v.collection.as_str(), v.k), ("cves", 5));
            assert!(
                matches!(v.query_vector, VectorSource::Text(ref t) if t == "remote code execution")
            );
        }
        other => panic!("expected QueryExpr::Vector, got {other:?}"),
    }
}

#[test]
fn happy_hybrid_from_fusion_rerank() {
    match parse_query(
        "HYBRID FROM hosts VECTOR SEARCH e SIMILAR TO [0.1, 0.2] FUSION RERANK LIMIT 10",
    ) {
        QueryExpr::Hybrid(h) => {
            assert_eq!(h.limit, Some(10));
            assert!(matches!(h.fusion, FusionStrategy::Rerank { .. }));
        }
        other => panic!("expected QueryExpr::Hybrid, got {other:?}"),
    }
}

#[test]
fn happy_hybrid_from_fusion_rrf_with_k() {
    match parse_query("HYBRID FROM hosts VECTOR SEARCH e SIMILAR TO [0.1] FUSION RRF(30) LIMIT 10")
    {
        QueryExpr::Hybrid(h) => assert!(matches!(h.fusion, FusionStrategy::RRF { k: 30 })),
        other => panic!("expected QueryExpr::Hybrid, got {other:?}"),
    }
}

#[test]
fn happy_insert_auto_embed_default_provider() {
    match parse_query("INSERT INTO docs (id, body) VALUES (1, 'hello') WITH AUTO EMBED (body)") {
        QueryExpr::Insert(i) => {
            let cfg = i.auto_embed.as_ref().expect("auto_embed must be set");
            assert_eq!(
                (cfg.fields.as_slice(), cfg.provider.as_str(), &cfg.model),
                (&["body".to_string()][..], "", &None)
            );
        }
        other => panic!("expected QueryExpr::Insert, got {other:?}"),
    }
}

#[test]
fn happy_insert_auto_embed_with_provider_and_model() {
    match parse_query(
        "INSERT INTO docs (id, body) VALUES (1, 'hello') WITH AUTO EMBED (body) USING ollama MODEL 'nomic-embed-text'",
    ) {
        QueryExpr::Insert(i) => {
            let cfg = i.auto_embed.as_ref().expect("auto_embed must be set");
            assert_eq!(cfg.fields, vec!["body".to_string()]);
            assert_eq!((cfg.provider.as_str(), cfg.model.as_deref()), ("ollama", Some("nomic-embed-text")));
        }
        other => panic!("expected QueryExpr::Insert, got {other:?}"),
    }
}
