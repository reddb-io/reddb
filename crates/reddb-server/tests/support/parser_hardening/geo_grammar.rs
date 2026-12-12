//! Proptest strategies for valid geo / spatial statements (issue #104).

use proptest::prelude::*;

pub use super::ident;
use super::one_of_static;

fn coord_lit(max_deg: u32) -> impl Strategy<Value = String> {
    (any::<bool>(), 0u32..=max_deg, 0u32..1_000_000u32).prop_map(|(neg, deg, frac)| {
        let sign = if neg { "-" } else { "" };
        format!("{sign}{deg}.{frac:06}")
    })
}

pub fn lat_lit() -> impl Strategy<Value = String> {
    coord_lit(89)
}

pub fn lon_lit() -> impl Strategy<Value = String> {
    coord_lit(179)
}

pub fn radius_km_lit() -> impl Strategy<Value = String> {
    (1u32..=20_000u32, 0u32..1_000u32).prop_map(|(km, frac)| format!("{km}.{frac:03}"))
}

pub fn k_lit() -> impl Strategy<Value = u32> {
    1u32..=1024u32
}

pub fn opt_limit_suffix() -> impl Strategy<Value = String> {
    proptest::option::of(1u32..=10_000u32)
        .prop_map(|opt| opt.map_or_else(String::new, |n| format!(" LIMIT {n}")))
}

pub fn radius_stmt() -> impl Strategy<Value = String> {
    (
        lat_lit(),
        lon_lit(),
        radius_km_lit(),
        ident(),
        ident(),
        opt_limit_suffix(),
    )
        .prop_map(|(lat, lon, r, coll, col, limit)| {
            format!("SEARCH SPATIAL RADIUS {lat} {lon} {r} COLLECTION {coll} COLUMN {col}{limit}")
        })
}

pub fn bbox_stmt() -> impl Strategy<Value = String> {
    (
        lat_lit(),
        lat_lit(),
        lon_lit(),
        lon_lit(),
        ident(),
        ident(),
        opt_limit_suffix(),
    )
        .prop_map(|(la, lb, loa, lob, coll, col, limit)| {
            let (min_lat, max_lat) = if la <= lb { (la, lb) } else { (lb, la) };
            let (min_lon, max_lon) = if loa <= lob { (loa, lob) } else { (lob, loa) };
            format!(
                "SEARCH SPATIAL BBOX {min_lat} {min_lon} {max_lat} {max_lon} COLLECTION {coll} COLUMN {col}{limit}"
            )
        })
}

pub fn nearest_stmt() -> impl Strategy<Value = String> {
    (lat_lit(), lon_lit(), k_lit(), ident(), ident()).prop_map(|(lat, lon, k, coll, col)| {
        format!("SEARCH SPATIAL NEAREST {lat} {lon} K {k} COLLECTION {coll} COLUMN {col}")
    })
}

pub fn rtree_index_stmt() -> impl Strategy<Value = String> {
    (any::<bool>(), ident(), ident(), ident()).prop_map(|(unique, idx, table, col)| {
        let kw = if unique {
            "CREATE UNIQUE INDEX"
        } else {
            "CREATE INDEX"
        };
        format!("{kw} {idx} ON {table} ({col}) USING RTREE")
    })
}

pub fn distance_fn_stmt() -> impl Strategy<Value = String> {
    let fn_name = one_of_static(&[
        "GEO_DISTANCE",
        "GEO_DISTANCE_VINCENTY",
        "GEO_BEARING",
        "GEO_MIDPOINT",
        "HAVERSINE",
        "VINCENTY",
    ]);
    (fn_name, lat_lit(), lon_lit(), lat_lit(), lon_lit(), ident()).prop_map(
        |(f, lat1, lon1, lat2, lon2, table)| {
            format!("SELECT {f}({lat1}, {lon1}, {lat2}, {lon2}) FROM {table}")
        },
    )
}

pub fn any_geo_stmt() -> impl Strategy<Value = String> {
    prop_oneof![
        radius_stmt(),
        bbox_stmt(),
        nearest_stmt(),
        rtree_index_stmt(),
        distance_fn_stmt(),
    ]
}
