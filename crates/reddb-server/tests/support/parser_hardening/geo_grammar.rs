use proptest::prelude::*;

pub fn ident() -> impl Strategy<Value = String> {
    "id_[a-z0-9_]{0,12}".prop_map(|s| s)
}

pub fn lat_lit() -> impl Strategy<Value = String> {
    (any::<bool>(), 0u32..=89, 0u32..1_000_000u32).prop_map(|(neg, deg, frac)| {
        let sign = if neg { "-" } else { "" };
        format!("{}{}.{:06}", sign, deg, frac)
    })
}

pub fn lon_lit() -> impl Strategy<Value = String> {
    (any::<bool>(), 0u32..=179, 0u32..1_000_000u32).prop_map(|(neg, deg, frac)| {
        let sign = if neg { "-" } else { "" };
        format!("{}{}.{:06}", sign, deg, frac)
    })
}

pub fn radius_km_lit() -> impl Strategy<Value = String> {
    (1u32..=20_000u32, 0u32..1_000u32).prop_map(|(km, frac)| format!("{}.{:03}", km, frac))
}

pub fn k_lit() -> impl Strategy<Value = u32> {
    1u32..=1024u32
}

pub fn opt_limit_suffix() -> impl Strategy<Value = String> {
    proptest::option::of(1u32..=10_000u32).prop_map(|opt| match opt {
        Some(n) => format!(" LIMIT {}", n),
        None => String::new(),
    })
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
            format!(
                "SEARCH SPATIAL RADIUS {} {} {} COLLECTION {} COLUMN {}{}",
                lat, lon, r, coll, col, limit,
            )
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
        .prop_map(|(lat_a, lat_b, lon_a, lon_b, coll, col, limit)| {
            let (min_lat, max_lat) = if lat_a <= lat_b {
                (lat_a, lat_b)
            } else {
                (lat_b, lat_a)
            };
            let (min_lon, max_lon) = if lon_a <= lon_b {
                (lon_a, lon_b)
            } else {
                (lon_b, lon_a)
            };
            format!(
                "SEARCH SPATIAL BBOX {} {} {} {} COLLECTION {} COLUMN {}{}",
                min_lat, min_lon, max_lat, max_lon, coll, col, limit,
            )
        })
}

pub fn nearest_stmt() -> impl Strategy<Value = String> {
    (lat_lit(), lon_lit(), k_lit(), ident(), ident()).prop_map(|(lat, lon, k, coll, col)| {
        format!(
            "SEARCH SPATIAL NEAREST {} {} K {} COLLECTION {} COLUMN {}",
            lat, lon, k, coll, col,
        )
    })
}

pub fn rtree_index_stmt() -> impl Strategy<Value = String> {
    (any::<bool>(), ident(), ident(), ident()).prop_map(|(unique, idx, table, col)| {
        let kw = if unique {
            "CREATE UNIQUE INDEX"
        } else {
            "CREATE INDEX"
        };
        format!("{} {} ON {} ({}) USING RTREE", kw, idx, table, col)
    })
}

pub fn distance_fn_stmt() -> impl Strategy<Value = String> {
    let fn_name = prop_oneof![
        Just("GEO_DISTANCE"),
        Just("GEO_DISTANCE_VINCENTY"),
        Just("GEO_BEARING"),
        Just("GEO_MIDPOINT"),
        Just("HAVERSINE"),
        Just("VINCENTY"),
    ];
    (fn_name, lat_lit(), lon_lit(), lat_lit(), lon_lit(), ident()).prop_map(
        |(f, lat1, lon1, lat2, lon2, table)| {
            format!(
                "SELECT {}({}, {}, {}, {}) FROM {}",
                f, lat1, lon1, lat2, lon2, table,
            )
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
