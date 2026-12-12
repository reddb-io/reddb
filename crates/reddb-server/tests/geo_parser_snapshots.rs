//! Pinned geo / spatial parse-error snapshots (issue #104).

mod support {
    pub mod parser_hardening;
}

parse_error_snaps! {
    redacted;
    geo_radius_eof_after_keyword => "SEARCH SPATIAL RADIUS",
    geo_radius_eof_after_lat_lon => "SEARCH SPATIAL RADIUS 48.8566 2.3522",
    geo_radius_missing_collection => "SEARCH SPATIAL RADIUS 0.0 0.0 10.0 sites COLUMN location",
    geo_radius_missing_column_kw => "SEARCH SPATIAL RADIUS 0.0 0.0 10.0 COLLECTION sites location",
    geo_radius_garbage_after_radius_kw => "SEARCH SPATIAL RADIUS @#$% COLLECTION c COLUMN col",
    geo_radius_negative_radius_no_unary_minus => "SEARCH SPATIAL RADIUS 0.0 0.0 -10.0 COLLECTION c COLUMN col",
    geo_radius_nan_literal_at_lat => "SEARCH SPATIAL RADIUS NaN 0.0 10.0 COLLECTION c COLUMN col",
    geo_nearest_eof_after_keyword => "SEARCH SPATIAL NEAREST",
    geo_nearest_missing_k_keyword => "SEARCH SPATIAL NEAREST 0.0 0.0 5 COLLECTION sites COLUMN location",
    geo_nearest_eof_after_k => "SEARCH SPATIAL NEAREST 0.0 0.0 K",
    geo_nearest_negative_k_no_unary_minus => "SEARCH SPATIAL NEAREST 0.0 0.0 K -1 COLLECTION sites COLUMN location",
    geo_bbox_eof_after_keyword => "SEARCH SPATIAL BBOX",
    geo_bbox_eof_mid_corners => "SEARCH SPATIAL BBOX 0.0 0.0",
    geo_unknown_subcommand => "SEARCH SPATIAL POLYGON 0.0 0.0 COLLECTION c COLUMN col",
    geo_eof_after_search_spatial => "SEARCH SPATIAL",
    geo_rtree_unknown_method => "CREATE INDEX gix ON sites (location) USING WRONGTREE",
    geo_rtree_no_columns => "CREATE INDEX gix ON sites () USING RTREE",
    geo_distance_no_args => "SELECT GEO_DISTANCE() FROM t",
    geo_haversine_dangling_comma => "SELECT HAVERSINE(0.0, 0.0, 1.0,) FROM t",
}
