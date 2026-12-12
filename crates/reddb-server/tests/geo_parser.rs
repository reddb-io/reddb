//! Parser hardening test suite for the geo / spatial surface (issue #104).

mod support {
    pub mod parser_hardening;
}

use proptest::prelude::*;
use reddb_rql::ast::{QueryExpr, SearchCommand};
use reddb_rql::parser;
use support::parser_hardening::{
    self as harness, assert_corpus_no_panic, assert_oversized_err, assert_rql_roundtrips,
    corpus::geo_adversarial_inputs, geo_grammar, one_of_static, parse_query, RqlParser,
};

#[test]
fn geo_parser_does_not_panic_on_adversarial_corpus() {
    assert_corpus_no_panic::<RqlParser>("geo", geo_adversarial_inputs());
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 256, max_shrink_iters: 64, ..ProptestConfig::default() })]

    #[test]
    fn proptest_radius_roundtrips(s in geo_grammar::radius_stmt()) {
        assert_rql_roundtrips(&s, "spatial radius")?;
    }

    #[test]
    fn proptest_bbox_roundtrips(s in geo_grammar::bbox_stmt()) {
        assert_rql_roundtrips(&s, "spatial bbox")?;
    }

    #[test]
    fn proptest_nearest_roundtrips(s in geo_grammar::nearest_stmt()) {
        assert_rql_roundtrips(&s, "spatial nearest")?;
    }

    #[test]
    fn proptest_rtree_index_reports_removal(s in geo_grammar::rtree_index_stmt()) {
        let msg = parser::parse(&s).expect_err("rtree index must be rejected").to_string();
        prop_assert!(
            msg.contains("USING RTREE was removed") && msg.contains("Use USING H3"),
            "unexpected rtree removal message for {s}: {msg}"
        );
    }

    #[test]
    fn proptest_distance_fn_roundtrips(s in geo_grammar::distance_fn_stmt()) {
        assert_rql_roundtrips(&s, "distance fn")?;
    }

    #[test]
    fn proptest_geo_arbitrary_suffix_no_panic(
        prefix in one_of_static(&[
            "SEARCH SPATIAL RADIUS ",
            "SEARCH SPATIAL BBOX ",
            "SEARCH SPATIAL NEAREST ",
        ]),
        suffix in ".{0,512}",
    ) {
        harness::roundtrip_property::<RqlParser>(&format!("{prefix}{suffix}"));
    }

    #[test]
    fn proptest_geo_input_size_limit_enforced(len in 200usize..2000) {
        let input = format!("SEARCH SPATIAL RADIUS 0.0 0.0 10.0 COLLECTION {} COLUMN col", "x".repeat(len));
        assert_oversized_err(&input, "oversized geo input")?;
    }
}

#[test]
fn happy_radius_paris_10km_parses() {
    match parse_query(
        "SEARCH SPATIAL RADIUS 48.8566 2.3522 10.0 COLLECTION sites COLUMN location LIMIT 50",
    ) {
        QueryExpr::SearchCommand(SearchCommand::SpatialRadius {
            center_lat,
            center_lon,
            radius_km,
            collection,
            column,
            limit,
            ..
        }) => {
            assert!((center_lat - 48.8566).abs() < 1e-9);
            assert!((center_lon - 2.3522).abs() < 1e-9);
            assert!((radius_km - 10.0).abs() < 1e-9);
            assert_eq!(
                (collection.as_str(), column.as_str(), limit),
                ("sites", "location", 50)
            );
        }
        other => panic!("expected SpatialRadius, got {other:?}"),
    }
}

#[test]
fn happy_radius_default_limit_is_one_hundred() {
    match parse_query("SEARCH SPATIAL RADIUS 0.0 0.0 1.5 COLLECTION sites COLUMN location") {
        QueryExpr::SearchCommand(SearchCommand::SpatialRadius { limit, .. }) => {
            assert_eq!(limit, 100, "default limit pinned at 100");
        }
        other => panic!("expected SpatialRadius, got {other:?}"),
    }
}

#[test]
fn happy_bbox_unit_square_parses() {
    match parse_query(
        "SEARCH SPATIAL BBOX 0.0 0.0 1.0 1.0 COLLECTION sites COLUMN location LIMIT 25",
    ) {
        QueryExpr::SearchCommand(SearchCommand::SpatialBbox {
            min_lat,
            min_lon,
            max_lat,
            max_lon,
            collection,
            column,
            limit,
            ..
        }) => {
            assert_eq!((min_lat, min_lon, max_lat, max_lon), (0.0, 0.0, 1.0, 1.0));
            assert_eq!(
                (collection.as_str(), column.as_str(), limit),
                ("sites", "location", 25)
            );
        }
        other => panic!("expected SpatialBbox, got {other:?}"),
    }
}

#[test]
fn happy_nearest_k_5_parses() {
    match parse_query("SEARCH SPATIAL NEAREST 40.7128 74.0060 K 5 COLLECTION sites COLUMN location")
    {
        QueryExpr::SearchCommand(SearchCommand::SpatialNearest {
            lat,
            lon,
            k,
            collection,
            column,
            ..
        }) => {
            assert!((lat - 40.7128).abs() < 1e-9);
            assert!((lon - 74.0060).abs() < 1e-9);
            assert_eq!(
                (k, collection.as_str(), column.as_str()),
                (5, "sites", "location")
            );
        }
        other => panic!("expected SpatialNearest, got {other:?}"),
    }
}

#[test]
fn rtree_index_reports_didactic_removal() {
    let msg = parser::parse("CREATE INDEX gix_loc ON sites (location) USING RTREE")
        .expect_err("RTREE index DDL must be rejected")
        .to_string();
    assert!(msg.contains("USING RTREE was removed"), "{msg}");
    assert!(msg.contains("Use USING H3"), "{msg}");
    assert!(
        msg.contains("CREATE INDEX idx_loc ON events (gpsLocation) USING H3"),
        "{msg}"
    );
}

#[test]
fn happy_geo_distance_in_projection_parses() {
    parse_query("SELECT GEO_DISTANCE(0.0, 0.0, 1.0, 1.0) FROM t");
}

#[test]
fn happy_haversine_in_projection_parses() {
    parse_query("SELECT HAVERSINE(48.8566, 2.3522, 51.5074, 0.1278) FROM t");
}

#[test]
fn happy_vincenty_in_projection_parses() {
    parse_query("SELECT VINCENTY(48.8566, 2.3522, 51.5074, 0.1278) FROM t");
}

#[test]
fn happy_radius_at_equator_parses() {
    parse_query("SEARCH SPATIAL RADIUS 0.0 0.0 6371.0 COLLECTION sites COLUMN location");
}

#[test]
fn happy_nearest_at_origin_parses() {
    parse_query("SEARCH SPATIAL NEAREST 0.0 0.0 K 1 COLLECTION sites COLUMN location");
}

#[test]
fn negative_latitude_parses() {
    assert!(
        parser::parse(
            "SEARCH SPATIAL NEAREST -33.8688 151.2093 K 5 COLLECTION sites COLUMN location"
        )
        .is_ok(),
        "negative lat should parse with unary-minus wired into the SPATIAL float position"
    );
}

#[test]
fn lat_out_of_range_rejected() {
    assert!(
        parser::parse("SEARCH SPATIAL RADIUS 91.0 0.0 10.0 COLLECTION sites COLUMN location")
            .is_err(),
        "lat=91 should be rejected as out-of-range"
    );
}

#[test]
fn nearest_k_zero_rejected() {
    assert!(
        parser::parse("SEARCH SPATIAL NEAREST 0.0 0.0 K 0 COLLECTION sites COLUMN location")
            .is_err(),
        "K=0 should be rejected as degenerate"
    );
}

#[test]
fn radius_zero_rejected() {
    assert!(
        parser::parse("SEARCH SPATIAL RADIUS 0.0 0.0 0.0 COLLECTION sites COLUMN location")
            .is_err(),
        "radius=0 should be rejected as degenerate"
    );
}
