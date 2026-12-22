//! H3 spatial index (PRD #1574 slice 2, #1576).
//!
//! `CREATE INDEX … USING H3 (col [, resolution])` encodes a GeoPoint
//! column to its H3 cell-id `u64` and stores it in the existing
//! disk-paged sorted (B-tree) index — NOT the retired in-RAM R-tree.
//! These tests assert:
//!   1. the index builds from existing rows and surfaces through normal
//!      index introspection (`red.show_indexes`),
//!   2. it survives a restart, rebuilt from the catalog like any other
//!      B-tree index,
//!   3. the write path (insert / update) maintains the sorted index
//!      with no per-point resident structure, and a point move is a
//!      single B-tree key update.

#[allow(dead_code)]
#[path = "../../support/mod.rs"]
mod support;

use reddb::storage::{EntityData, EntityId, EntityKind, RowData, UnifiedEntity};
use reddb::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;
use std::collections::HashSet;
use std::sync::Arc;

/// Pull a single index row from `red.show_indexes` for `table` + `name`.
/// Returns `(kind, entries_indexed)`.
fn show_index(rt: &RedDBRuntime, table: &str, name: &str) -> Option<(String, u64)> {
    let res = rt
        .execute_query("SELECT name, table, kind, entries_indexed FROM red.show_indexes")
        .expect("red.show_indexes must be queryable");
    res.result.records.iter().find_map(|r| {
        let r_name = match r.get("name") {
            Some(Value::Text(t)) => t.to_string(),
            _ => return None,
        };
        let r_table = match r.get("table") {
            Some(Value::Text(t)) => t.to_string(),
            _ => return None,
        };
        if r_name != name || r_table != table {
            return None;
        }
        let kind = match r.get("kind") {
            Some(Value::Text(t)) => t.to_string(),
            _ => return None,
        };
        let entries = match r.get("entries_indexed") {
            Some(Value::UnsignedInteger(n)) => *n,
            Some(Value::Integer(n)) => *n as u64,
            _ => return None,
        };
        Some((kind, entries))
    })
}

fn show_index_kinds(rt: &RedDBRuntime) -> Vec<String> {
    let res = rt
        .execute_query("SELECT kind FROM red.show_indexes")
        .expect("red.show_indexes must be queryable");
    res.result
        .records
        .iter()
        .filter_map(|r| match r.get("kind") {
            Some(Value::Text(t)) => Some(t.to_string()),
            _ => None,
        })
        .collect()
}

fn seed_places(rt: &RedDBRuntime) {
    rt.execute_query("CREATE TABLE places (id INT, loc GEOPOINT)")
        .unwrap();
    // Paris, São Paulo, London.
    for (id, loc) in [
        (1, "48.8566,2.3522"),
        (2, "-23.550520,-46.633308"),
        (3, "51.5074,-0.1278"),
    ] {
        rt.execute_query(&format!(
            "INSERT INTO places (id, loc) VALUES ({id}, '{loc}')"
        ))
        .unwrap();
    }
}

fn insert_legacy_index_descriptor(rt: &RedDBRuntime, name: &str, method: &str) {
    let store = rt.db().store();
    let _ = store.get_or_create_collection("red_index_registry");
    let entity = UnifiedEntity::new(
        EntityId::new(0),
        EntityKind::TableRow {
            table: Arc::from("red_index_registry"),
            row_id: 0,
        },
        EntityData::Row(RowData {
            columns: Vec::new(),
            named: Some(Box::new(
                [
                    ("collection".to_string(), Value::text("places")),
                    ("name".to_string(), Value::text(name)),
                    ("columns".to_string(), Value::text("loc")),
                    ("method".to_string(), Value::text(method)),
                    ("resolution".to_string(), Value::Integer(0)),
                    ("unique".to_string(), Value::Boolean(false)),
                    ("dropped".to_string(), Value::Boolean(false)),
                ]
                .into_iter()
                .collect(),
            )),
            schema: None,
        }),
    );
    store
        .insert_auto("red_index_registry", entity)
        .expect("legacy descriptor fixture insert must succeed");
}

#[test]
fn h3_index_builds_and_surfaces_in_introspection() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
    seed_places(&rt);

    rt.execute_query("CREATE INDEX idx_loc ON places (loc) USING H3")
        .unwrap();

    // Introspection: the index shows up as an H3 kind over all 3 rows.
    let (kind, entries) =
        show_index(&rt, "places", "idx_loc").expect("idx_loc must appear in red.show_indexes");
    assert_eq!(kind, "H3", "index kind must render as H3");
    assert_eq!(entries, 3, "H3 index must cover all 3 existing geo rows");

    assert!(
        !show_index_kinds(&rt).iter().any(|kind| kind == "RTREE"),
        "catalog views must not advertise the retired RTREE method"
    );
}

#[test]
fn h3_index_accepts_explicit_resolution() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
    seed_places(&rt);

    rt.execute_query("CREATE INDEX idx_loc12 ON places (loc) USING H3 (12)")
        .unwrap();

    let (kind, entries) =
        show_index(&rt, "places", "idx_loc12").expect("idx_loc12 must appear in introspection");
    assert_eq!(kind, "H3");
    assert_eq!(entries, 3);
}

#[test]
fn h3_index_write_path_is_single_btree_key_update() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
    seed_places(&rt);
    rt.execute_query("CREATE INDEX idx_loc ON places (loc) USING H3")
        .unwrap();

    // Insert a new point — index grows by exactly one key.
    rt.execute_query("INSERT INTO places (id, loc) VALUES (4, '40.7128,-74.0060')")
        .unwrap();
    let (_, after_insert) = show_index(&rt, "places", "idx_loc").unwrap();
    assert_eq!(after_insert, 4, "insert must add exactly one B-tree key");

    // Move an existing point — a single key re-key (delete old cell +
    // insert new cell), NOT growth. The entry count is unchanged, which
    // is the "writes are single-integer B-tree updates, no per-point RAM
    // growth" acceptance. (DELETE-driven index cleanup is deferred to
    // MVCC vacuum engine-wide, so we assert the move, not a raw delete.)
    rt.execute_query("UPDATE places SET loc = '35.6895,139.6917' WHERE id = 1")
        .unwrap();
    let (_, after_update) = show_index(&rt, "places", "idx_loc").unwrap();
    assert_eq!(
        after_update, 4,
        "a point move is a single B-tree key update — no per-point growth"
    );

    assert!(
        !show_index_kinds(&rt).iter().any(|kind| kind == "RTREE"),
        "H3 write-path maintenance must not surface a retired RTREE index"
    );
}

#[test]
fn h3_index_survives_restart_rebuilt_from_catalog() {
    let dir = support::temp_data_dir("e2e-h3-index-replay");
    let path = dir.join("data.rdb");
    {
        let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).unwrap();
        seed_places(&rt);
        rt.execute_query("CREATE INDEX idx_loc ON places (loc) USING H3 (10)")
            .unwrap();
        let (kind, entries) = show_index(&rt, "places", "idx_loc").unwrap();
        assert_eq!(kind, "H3");
        assert_eq!(entries, 3, "pre-restart sanity");
    }

    // Reopen the same path: the H3 index must be rebuilt from the
    // persisted catalog descriptor (including its resolution), exactly
    // like any other B-tree index — not lost, not a separate map.
    let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).unwrap();

    let total = rt.execute_query("SELECT * FROM places").unwrap();
    assert_eq!(
        total.result.records.len(),
        3,
        "table data must survive restart"
    );

    let (kind, entries) = show_index(&rt, "places", "idx_loc")
        .expect("H3 index must be rehydrated into introspection after restart");
    assert_eq!(kind, "H3", "rehydrated index must still be H3 kind");
    assert_eq!(
        entries, 3,
        "rehydrated H3 index must be rebuilt over all 3 rows from the catalog"
    );

    assert!(
        !show_index_kinds(&rt).iter().any(|kind| kind == "RTREE"),
        "rehydrated catalog must not advertise RTREE"
    );
}

// ── SEARCH SPATIAL parity: H3 ring scan vs full scan (PRD #1574 slice 3) ─────
//
// `SEARCH SPATIAL RADIUS/BBOX/NEAREST` must return byte-identical results
// whether the geo column carries an H3 index (covering-ring scan over the
// disk B-tree) or no index at all (full collection scan + haversine). The
// parity is asserted on the SAME table and the SAME runtime: the queries run
// once with no index (full scan), then again after `CREATE INDEX … USING H3`
// (the ring scan), so the underlying entity store is identical between the
// two runs. Only the index mechanism changes. Equidistant ties order by
// `entity_id`, not by the order in which either path reads the rows.

/// A geo corpus chosen to exercise cell boundaries: points cluster around
/// central Paris in *different* res-9 cells, plus an exact duplicate of the
/// centre (a 0-km tie that must order by `entity_id` on both paths) and
/// far-away outliers in other regions.
const GEO_CORPUS: &[(i64, &str)] = &[
    (1, "48.8566,2.3522"),     // Notre-Dame (centre)
    (2, "48.8606,2.3376"),     // Louvre, ~1.2 km
    (3, "48.8530,2.3499"),     // ~0.4 km
    (4, "48.8738,2.2950"),     // Arc de Triomphe, ~4.5 km
    (5, "48.8584,2.2945"),     // Eiffel Tower, ~4.2 km
    (6, "48.8000,2.3000"),     // ~6.7 km
    (7, "49.0000,2.5000"),     // ~20 km
    (8, "48.8566,2.3522"),     // exact duplicate of the centre (0-km tie)
    (9, "51.5074,-0.1278"),    // London, ~344 km
    (10, "-23.5505,-46.6333"), // São Paulo, far hemisphere
];

fn seed_geo_corpus(table: &str) -> RedDBRuntime {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
    rt.execute_query(&format!("CREATE TABLE {table} (id INT, loc GEOPOINT)"))
        .unwrap();
    for (id, loc) in GEO_CORPUS {
        rt.execute_query(&format!(
            "INSERT INTO {table} (id, loc) VALUES ({id}, '{loc}')"
        ))
        .unwrap();
    }
    rt
}

/// Ordered `(entity_id, distance_km_bits)` rows for exact comparison. The
/// distance is compared by raw bits so two haversine computations are held
/// to byte-for-byte equality; rows without a `distance_km` column (BBOX)
/// contribute a `0` placeholder, which is identical on both paths.
fn spatial_rows(rt: &RedDBRuntime, query: &str) -> Vec<(u64, u64)> {
    let res = rt.execute_query(query).expect("spatial query must execute");
    res.result
        .records
        .iter()
        .map(|r| {
            let id = match r.get("entity_id") {
                Some(Value::UnsignedInteger(n)) => *n,
                other => panic!("missing entity_id: {other:?}"),
            };
            let dist = match r.get("distance_km") {
                Some(Value::Float(f)) => f.to_bits(),
                _ => 0,
            };
            (id, dist)
        })
        .collect()
}

fn text_field<'a>(record: &'a reddb::storage::query::UnifiedRecord, field: &str) -> &'a str {
    match record.get(field) {
        Some(Value::Text(value)) => value.as_ref(),
        other => panic!("expected {field} text field, got {other:?} in {record:?}"),
    }
}

fn float_field(record: &reddb::storage::query::UnifiedRecord, field: &str) -> f64 {
    match record.get(field) {
        Some(Value::Float(value)) => *value,
        other => panic!("expected {field} float field, got {other:?} in {record:?}"),
    }
}

fn geo_distance_select_signature(rt: &RedDBRuntime, query: &str) -> Vec<(i64, u64)> {
    let res = rt
        .execute_query(query)
        .expect("geo distance SELECT executes");
    res.result
        .records
        .iter()
        .map(|record| {
            let id = match record.get("id") {
                Some(Value::Integer(value)) => *value,
                other => panic!("expected id integer field, got {other:?} in {record:?}"),
            };
            let dist = float_field(record, "dist").to_bits();
            (id, dist)
        })
        .collect()
}

fn explain_ops(rt: &RedDBRuntime, query: &str) -> Vec<String> {
    rt.execute_query(query)
        .expect("EXPLAIN executes")
        .result
        .records
        .iter()
        .filter_map(|record| match record.get("op") {
            Some(Value::Text(op)) => Some(op.to_string()),
            _ => None,
        })
        .collect()
}

fn uint_field(record: &reddb::storage::query::UnifiedRecord, field: &str) -> u64 {
    match record.get(field) {
        Some(Value::UnsignedInteger(value)) => *value,
        Some(Value::Integer(value)) => {
            u64::try_from(*value).unwrap_or_else(|_| panic!("{field} must be non-negative"))
        }
        other => panic!("expected {field} uint field, got {other:?} in {record:?}"),
    }
}

fn result_message(res: &reddb::runtime::RuntimeQueryResult) -> String {
    match res
        .result
        .records
        .first()
        .and_then(|record| record.get("message"))
    {
        Some(Value::Text(message)) => message.to_string(),
        other => panic!("missing message row: {other:?}"),
    }
}

fn spatial_entity_ids(rt: &RedDBRuntime, query: &str) -> Vec<u64> {
    spatial_rows(rt, query)
        .into_iter()
        .map(|(id, _)| id)
        .collect()
}

/// For each query: run the full scan (no index), create the H3 index, run
/// the ring scan, and assert the two are byte-identical.
fn assert_h3_parity(create_index: &str, queries: &[String]) {
    let rt = seed_geo_corpus("places");
    let baseline: Vec<Vec<(u64, u64)>> = queries.iter().map(|q| spatial_rows(&rt, q)).collect();
    rt.execute_query(create_index).unwrap();
    for (q, expected) in queries.iter().zip(&baseline) {
        assert_eq!(
            &spatial_rows(&rt, q),
            expected,
            "H3 ring scan diverged from full scan for: {q}"
        );
    }
}

fn seed_document_geo_corpus(collection: &str) -> RedDBRuntime {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
    rt.execute_query(&format!("CREATE DOCUMENT {collection}"))
        .unwrap();
    for (id, loc) in GEO_CORPUS {
        let (lat, lon) = loc
            .split_once(',')
            .unwrap_or_else(|| panic!("invalid test coordinate: {loc}"));
        let gps_location = if id % 2 == 0 {
            format!(r#"{{"type":"Point","coordinates":[{lon},{lat}]}}"#)
        } else {
            format!(r#"{{"lat":{lat},"lon":{lon}}}"#)
        };
        rt.execute_query(&format!(
            r#"INSERT INTO {collection} DOCUMENT VALUES
               ({{"id":{id},"gpsLocation":{gps_location}}})"#
        ))
        .unwrap();
    }
    rt
}

fn seed_geofence_rows() -> RedDBRuntime {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
    rt.execute_query("CREATE TABLE couriers (id INT, loc GEOPOINT)")
        .unwrap();
    for (id, loc) in [
        (1, "38.75,-77.15"), // inside rectangle
        (2, "38.70,-77.20"), // vertex tie: inside
        (3, "38.80,-77.12"), // edge tie: inside
        (4, "38.74,-77.06"), // inside non-convex test
        (5, "38.79,-77.19"), // inside rectangle
        (6, "38.69,-77.15"), // outside south
        (7, "38.75,-77.04"), // outside east
        (8, "39.00,-77.15"), // outside north
    ] {
        rt.execute_query(&format!(
            "INSERT INTO couriers (id, loc) VALUES ({id}, '{loc}')"
        ))
        .unwrap();
    }
    rt
}

fn assert_h3_document_parity(create_index: &str, queries: &[String]) {
    let rt = seed_document_geo_corpus("events");
    let baseline: Vec<Vec<(u64, u64)>> = queries.iter().map(|q| spatial_rows(&rt, q)).collect();
    rt.execute_query(create_index).unwrap();
    for (q, expected) in queries.iter().zip(&baseline) {
        assert_eq!(
            &spatial_rows(&rt, q),
            expected,
            "document H3 route diverged from full scan for: {q}"
        );
    }
}

fn assert_polygon_parity(create_index: &str, queries: &[String]) {
    let rt = seed_geofence_rows();
    let baseline: Vec<Vec<u64>> = queries.iter().map(|q| spatial_entity_ids(&rt, q)).collect();
    rt.execute_query(create_index).unwrap();
    for (q, expected) in queries.iter().zip(&baseline) {
        assert_eq!(
            &spatial_entity_ids(&rt, q),
            expected,
            "H3 polygon cover diverged from full scan for: {q}"
        );
    }
}

fn assert_h3_geo_distance_select_parity(rt: &RedDBRuntime, create_index: &str, queries: &[&str]) {
    let baseline: Vec<Vec<(i64, u64)>> = queries
        .iter()
        .map(|q| geo_distance_select_signature(rt, q))
        .collect();
    rt.execute_query(create_index).unwrap();
    for (q, expected) in queries.iter().zip(&baseline) {
        assert_eq!(
            &geo_distance_select_signature(rt, q),
            expected,
            "indexed GEO_DISTANCE predicate diverged from scan for: {q}"
        );
    }
}

#[test]
fn spatial_full_scan_reads_document_body_column() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
    rt.execute_query("CREATE DOCUMENT events").unwrap();
    rt.execute_query(
        r#"INSERT INTO events DOCUMENT VALUES ({"gpsLocation":{"lat":38.76,"lon":-77.15}})"#,
    )
    .unwrap();

    let radius = spatial_rows(
        &rt,
        "SEARCH SPATIAL RADIUS 38.76 -77.15 10.0 COLLECTION events COLUMN gpsLocation",
    );
    assert_eq!(
        radius.len(),
        1,
        "RADIUS must read gpsLocation from the document body"
    );
    assert_eq!(
        radius[0].1,
        0.0_f64.to_bits(),
        "exact centre hit must report zero distance"
    );

    let bbox = spatial_rows(
        &rt,
        "SEARCH SPATIAL BBOX 38.75 -77.16 38.77 -77.14 COLLECTION events COLUMN gpsLocation",
    );
    assert_eq!(
        bbox.len(),
        1,
        "BBOX must read gpsLocation from the document body"
    );

    let nearest = spatial_rows(
        &rt,
        "SEARCH SPATIAL NEAREST 38.76 -77.15 K 5 COLLECTION events COLUMN gpsLocation",
    );
    assert_eq!(
        nearest.len(),
        1,
        "NEAREST must read gpsLocation from the document body"
    );
    assert_eq!(
        nearest[0].1,
        0.0_f64.to_bits(),
        "exact centre nearest hit must report zero distance"
    );
}

/// The literal session from issue #1866, byte for byte — trailing zeros and
/// all. The rest of the suite abbreviates these to `38.76`.
///
/// This is a characterization test, not a regression guard: the document body
/// parses `38.76000000` to a float, so it passes with or without the exact
/// decimal arm in `geo::numeric_value_to_f64` (which the unit tests there
/// cover). What it pins is narrower and still worth pinning — that the exact
/// bytes a real user typed keep resolving to a point, so a future change to
/// the JSON number path cannot quietly break the reported repro.
#[test]
fn spatial_reads_document_body_with_the_reported_literals() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
    rt.execute_query("CREATE DOCUMENT events").unwrap();
    rt.execute_query(
        r#"INSERT INTO events DOCUMENT VALUES ({"gpsLocation":{"lat":38.76000000,"lon":-77.15000000}})"#,
    )
    .unwrap();

    let radius = spatial_rows(
        &rt,
        "SEARCH SPATIAL RADIUS 38.76000000 -77.15000000 10.0 COLLECTION events COLUMN gpsLocation",
    );
    assert_eq!(
        radius.len(),
        1,
        "the exact literals from #1866 must resolve to a point"
    );
    assert_eq!(
        radius[0].1,
        0.0_f64.to_bits(),
        "exact centre hit must report zero distance"
    );
}

#[test]
fn h3_cell_projects_and_groups_row_geopoints() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
    rt.execute_query("CREATE TABLE events (id INT, gpsLocation GEOPOINT, event_kind TEXT)")
        .unwrap();
    rt.execute_query(
        "INSERT INTO events (id, gpsLocation, event_kind) VALUES \
         (1, '38.760000,-77.150000', 'seen'), \
         (2, '38.760100,-77.150100', 'seen'), \
         (3, '40.712800,-74.006000', 'seen'), \
         (4, NULL, 'seen')",
    )
    .unwrap();

    let expected_dc_cell = reddb::geo::h3::lat_lng_to_cell(38.76, -77.15, 7);
    let expected_ny_cell = reddb::geo::h3::lat_lng_to_cell(40.7128, -74.006, 7);

    let projected = rt
        .execute_query(
            "SELECT H3_CELL(gpsLocation, 7) AS cell \
             FROM events WHERE id = 1",
        )
        .expect("H3_CELL should project over row GEOPOINT");
    assert_eq!(projected.result.records.len(), 1);
    assert_eq!(
        uint_field(&projected.result.records[0], "cell"),
        expected_dc_cell
    );

    let heatmap = rt
        .execute_query(
            "SELECT H3_CELL(gpsLocation, 7) AS cell, COUNT(*) AS events \
             FROM events \
             GROUP BY cell \
             ORDER BY events DESC \
             LIMIT 50",
        )
        .expect("issue heatmap query should run as written over rows");
    let rows = heatmap
        .result
        .records
        .iter()
        .map(|record| (uint_field(record, "cell"), uint_field(record, "events")))
        .collect::<Vec<_>>();
    assert_eq!(
        rows,
        vec![(expected_dc_cell, 2), (expected_ny_cell, 1)],
        "NULL row cells must drop out of GROUP BY"
    );
}

#[test]
fn h3_cell_groups_document_body_and_dotted_path_values() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
    rt.execute_query("CREATE DOCUMENT events").unwrap();
    rt.execute_query(
        r#"INSERT INTO events DOCUMENT VALUES
        ({"id":1,"gpsLocation":{"lat":38.76,"lon":-77.15},"location":{"gps":{"lat":38.76,"lon":-77.15}}}),
        ({"id":2,"gpsLocation":{"lat":38.7601,"lon":-77.1501},"location":{"gps":{"lat":38.7601,"lon":-77.1501}}}),
        ({"id":3,"gpsLocation":{"lat":40.7128,"lon":-74.0060},"location":{"gps":{"lat":40.7128,"lon":-74.0060}}}),
        ({"id":4,"gpsLocation":"not-geo","location":{"gps":"not-geo"}}),
        ({"id":5})"#,
    )
    .unwrap();

    let expected_dc_cell = reddb::geo::h3::lat_lng_to_cell(38.76, -77.15, 7);
    let expected_ny_cell = reddb::geo::h3::lat_lng_to_cell(40.7128, -74.006, 7);

    let bare = rt
        .execute_query(
            "SELECT H3_CELL(gpsLocation, 7) AS cell, COUNT(*) AS events \
             FROM events \
             GROUP BY cell \
             ORDER BY events DESC \
             LIMIT 50",
        )
        .expect("issue heatmap query should run as written over documents");
    let bare_rows = bare
        .result
        .records
        .iter()
        .map(|record| (uint_field(record, "cell"), uint_field(record, "events")))
        .collect::<Vec<_>>();
    assert_eq!(
        bare_rows,
        vec![(expected_dc_cell, 2), (expected_ny_cell, 1)]
    );

    let dotted = rt
        .execute_query(
            "SELECT H3_CELL(body.location.gps, 7) AS cell, COUNT(*) AS events \
             FROM events \
             GROUP BY cell \
             ORDER BY events DESC \
             LIMIT 50",
        )
        .expect("H3_CELL should resolve dotted document body paths");
    let dotted_rows = dotted
        .result
        .records
        .iter()
        .map(|record| (uint_field(record, "cell"), uint_field(record, "events")))
        .collect::<Vec<_>>();
    assert_eq!(dotted_rows, bare_rows);
}

#[test]
fn h3_parent_rolls_child_cells_up_to_documented_parent() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
    rt.execute_query("CREATE TABLE events (id INT, gpsLocation GEOPOINT)")
        .unwrap();
    rt.execute_query(
        "INSERT INTO events (id, gpsLocation) VALUES \
         (1, '38.760000,-77.150000'), \
         (2, '38.760100,-77.150100'), \
         (3, '38.761000,-77.151000'), \
         (4, '40.712800,-74.006000')",
    )
    .unwrap();

    let expected_dc_region =
        reddb::geo::h3::cell_to_parent(reddb::geo::h3::lat_lng_to_cell(38.76, -77.15, 9), 4);
    let expected_ny_region =
        reddb::geo::h3::cell_to_parent(reddb::geo::h3::lat_lng_to_cell(40.7128, -74.006, 9), 4);

    let rollup = rt
        .execute_query(
            "SELECT H3_PARENT(H3_CELL(gpsLocation, 9), 4) AS region, COUNT(*) AS events \
             FROM events \
             GROUP BY region \
             ORDER BY events DESC",
        )
        .expect("issue rollup query should run as written");
    let rows = rollup
        .result
        .records
        .iter()
        .map(|record| (uint_field(record, "region"), uint_field(record, "events")))
        .collect::<Vec<_>>();
    assert_eq!(rows, vec![(expected_dc_region, 3), (expected_ny_region, 1)]);

    let fine = rt
        .execute_query(
            "SELECT H3_CELL(gpsLocation, 9) AS cell, COUNT(*) AS events \
             FROM events \
             GROUP BY cell \
             ORDER BY events DESC",
        )
        .expect("child-cell heatmap should execute");
    let dc_child_total = fine
        .result
        .records
        .iter()
        .map(|record| (uint_field(record, "cell"), uint_field(record, "events")))
        .filter(|(cell, _)| reddb::geo::h3::cell_to_parent(*cell, 4) == expected_dc_region)
        .map(|(_, count)| count)
        .sum::<u64>();
    assert_eq!(
        dc_child_total, 3,
        "rollup count should equal the sum of child-cell counts"
    );
}

#[test]
fn h3_cell_and_parent_reject_invalid_resolutions() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
    rt.execute_query("CREATE TABLE events (id INT, gpsLocation GEOPOINT)")
        .unwrap();
    rt.execute_query("INSERT INTO events (id, gpsLocation) VALUES (1, '38.76,-77.15')")
        .unwrap();

    for query in [
        "SELECT H3_CELL(gpsLocation, -1) AS cell, COUNT(*) AS events FROM events GROUP BY cell",
        "SELECT H3_PARENT(H3_CELL(gpsLocation, 9), 16) AS region, COUNT(*) AS events FROM events GROUP BY region",
    ] {
        let err = match rt.execute_query(query) {
            Ok(_) => panic!("invalid H3 resolution should reject: {query}"),
            Err(err) => err,
        };
        let msg = err.to_string();
        assert!(msg.contains("H3 resolution"), "{msg}");
        assert!(msg.contains("0..=15"), "{msg}");
    }
}

#[test]
fn geo_distance_predicate_projects_and_orders_row_geopoint() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
    rt.execute_query(
        "CREATE TABLE events (id INT, name TEXT, event_kind TEXT, gpsLocation GEOPOINT)",
    )
    .unwrap();
    rt.execute_query(
        "INSERT INTO events (id, name, event_kind, gpsLocation) VALUES \
         (1, 'centre', 'signup', '38.760000,-77.150000'), \
         (2, 'near', 'signup', '38.770000,-77.150000'), \
         (3, 'wrong-kind', 'purchase', '38.760000,-77.150000'), \
         (4, 'far', 'signup', '39.200000,-77.150000'), \
         (5, 'missing', 'signup', NULL)",
    )
    .unwrap();

    let res = rt
        .execute_query(
            "SELECT name, GEO_DISTANCE(gpsLocation, 38.76, -77.15) AS dist \
             FROM events \
             WHERE GEO_DISTANCE(gpsLocation, 38.76, -77.15) < 10.0 \
               AND event_kind = 'signup' \
             ORDER BY dist \
             LIMIT 2",
        )
        .expect("GEO_DISTANCE predicate query over row GEOPOINT should execute");

    assert_eq!(res.result.records.len(), 2);
    assert_eq!(text_field(&res.result.records[0], "name"), "centre");
    assert_eq!(float_field(&res.result.records[0], "dist"), 0.0);
    assert_eq!(text_field(&res.result.records[1], "name"), "near");
    assert!(
        (float_field(&res.result.records[1], "dist") - 1.111_949_266).abs() < 0.000_001,
        "near distance should be the worked haversine value"
    );
}

#[test]
fn h3_accelerates_geo_distance_row_predicate_with_parity_and_explain() {
    let queries = [
        "SELECT id, GEO_DISTANCE(loc, 48.8566, 2.3522) AS dist \
         FROM places \
         WHERE GEO_DISTANCE(loc, 48.8566, 2.3522) < 5.0 \
         ORDER BY dist \
         LIMIT 4",
        "SELECT id, GEO_DISTANCE(loc, 48.8566, 2.3522) AS dist \
         FROM places \
         WHERE GEO_DISTANCE(loc, 48.8566, 2.3522) < 20001.0 \
         ORDER BY id \
         LIMIT 10",
    ];

    let rt = seed_geo_corpus("places");
    assert_h3_geo_distance_select_parity(
        &rt,
        "CREATE INDEX idx_loc ON places (loc) USING H3",
        &queries,
    );

    let baseline = seed_geo_corpus("places");
    let scan_ops = explain_ops(
        &baseline,
        "EXPLAIN SELECT id FROM places \
         WHERE GEO_DISTANCE(loc, 48.8566, 2.3522) < 5.0",
    );
    assert!(
        scan_ops.iter().all(|op| op != "geo_h3_index_seek"),
        "unindexed plan must not advertise H3 geo acceleration: {scan_ops:?}"
    );

    let indexed = seed_geo_corpus("places");
    indexed
        .execute_query("CREATE INDEX idx_loc ON places (loc) USING H3")
        .unwrap();
    let indexed_ops = explain_ops(
        &indexed,
        "EXPLAIN SELECT id FROM places \
         WHERE GEO_DISTANCE(loc, 48.8566, 2.3522) < 5.0",
    );
    assert!(
        indexed_ops.iter().any(|op| op == "geo_h3_index_seek"),
        "indexed GEO_DISTANCE predicate should explain the H3 route: {indexed_ops:?}"
    );
}

#[test]
fn geo_distance_predicate_resolves_document_body_and_dotted_path() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
    rt.execute_query("CREATE DOCUMENT doc_events").unwrap();
    rt.execute_query(
        r#"INSERT INTO doc_events DOCUMENT VALUES
        ({"name":"centre","category":"signup","gpsLocation":{"lat":38.76,"lon":-77.15},"location":{"gps":{"lat":38.76,"lon":-77.15}}}),
        ({"name":"near","category":"signup","gpsLocation":{"lat":38.77,"lon":-77.15},"location":{"gps":{"lat":38.77,"lon":-77.15}}}),
        ({"name":"wrong-category","category":"purchase","gpsLocation":{"lat":38.76,"lon":-77.15},"location":{"gps":{"lat":38.76,"lon":-77.15}}}),
        ({"name":"far","category":"signup","gpsLocation":{"lat":39.20,"lon":-77.15},"location":{"gps":{"lat":39.20,"lon":-77.15}}}),
        ({"name":"missing","category":"signup"}),
        ({"name":"not-geo","category":"signup","gpsLocation":"not-geo","location":{"gps":"not-geo"}})"#,
    )
    .unwrap();

    let bare = rt
        .execute_query(
            "SELECT name, GEO_DISTANCE(gpsLocation, 38.76, -77.15) AS dist \
             FROM doc_events \
             WHERE GEO_DISTANCE(gpsLocation, 38.76, -77.15) < 10.0 \
               AND category = 'signup' \
             ORDER BY dist \
             LIMIT 2",
        )
        .expect("GEO_DISTANCE should resolve a bare document body field");
    assert_eq!(bare.result.records.len(), 2);
    assert_eq!(text_field(&bare.result.records[0], "name"), "centre");
    assert_eq!(text_field(&bare.result.records[1], "name"), "near");

    let dotted = rt
        .execute_query(
            "SELECT name, GEO_DISTANCE(body.location.gps, 38.76, -77.15) AS dist \
             FROM doc_events \
             WHERE (GEO_DISTANCE(body.location.gps, 38.76, -77.15) = 0.0 \
                    OR GEO_DISTANCE(body.location.gps, 38.76, -77.15) < 2.0) \
               AND category = 'signup' \
             ORDER BY dist \
             LIMIT 2",
        )
        .expect("GEO_DISTANCE should resolve a dotted document body field");
    assert_eq!(dotted.result.records.len(), 2);
    assert_eq!(text_field(&dotted.result.records[0], "name"), "centre");
    assert_eq!(float_field(&dotted.result.records[0], "dist"), 0.0);
    assert_eq!(text_field(&dotted.result.records[1], "name"), "near");
    assert!(
        (float_field(&dotted.result.records[1], "dist") - 1.111_949_266).abs() < 0.000_001,
        "near dotted-path distance should be the worked haversine value"
    );
}

#[test]
fn h3_accelerates_geo_distance_document_predicate_with_parity() {
    let query = "SELECT id, GEO_DISTANCE(gpsLocation, 48.8566, 2.3522) AS dist \
                 FROM events \
                 WHERE GEO_DISTANCE(gpsLocation, 48.8566, 2.3522) < 5.0 \
                 ORDER BY dist \
                 LIMIT 4";
    let rt = seed_document_geo_corpus("events");
    assert_h3_geo_distance_select_parity(
        &rt,
        "CREATE INDEX idx_loc ON events (gpsLocation) USING H3",
        &[query],
    );
}

#[test]
fn spatial_full_scan_document_column_discriminates_geo_fields() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
    rt.execute_query("CREATE DOCUMENT couriers").unwrap();
    rt.execute_query(
        r#"INSERT INTO couriers DOCUMENT VALUES ({"home":{"lat":38.7,"lon":-77.1},"current":{"lat":40.7,"lon":-74.0}})"#,
    )
    .unwrap();

    let current = spatial_rows(
        &rt,
        "SEARCH SPATIAL RADIUS 40.7 -74.0 1.0 COLLECTION couriers COLUMN current",
    );
    assert_eq!(current.len(), 1, "COLUMN current must hit the near field");

    let home = spatial_rows(
        &rt,
        "SEARCH SPATIAL RADIUS 40.7 -74.0 1.0 COLLECTION couriers COLUMN home",
    );
    assert!(
        home.is_empty(),
        "COLUMN home must not be overridden by the near current field"
    );
}

#[test]
fn spatial_full_scan_document_column_resolves_dotted_path() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
    rt.execute_query("CREATE DOCUMENT events").unwrap();
    rt.execute_query(
        r#"INSERT INTO events DOCUMENT VALUES ({"location":{"gps":{"lat":38.76,"lon":-77.15}}})"#,
    )
    .unwrap();

    let nearest = spatial_rows(
        &rt,
        "SEARCH SPATIAL NEAREST 38.76 -77.15 K 5 COLLECTION events COLUMN location.gps",
    );
    assert_eq!(
        nearest.len(),
        1,
        "dotted COLUMN path must resolve into the document body"
    );
    assert_eq!(
        nearest[0].1,
        0.0_f64.to_bits(),
        "exact dotted-path hit must report zero distance"
    );
}

#[test]
fn spatial_full_scan_skips_non_geo_named_document_values() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
    rt.execute_query("CREATE DOCUMENT events").unwrap();
    rt.execute_query(
        r#"INSERT INTO events DOCUMENT VALUES
        ({"gpsLocation":"not-geo","fallback":{"lat":38.76,"lon":-77.15}}),
        ({"fallback":{"lat":38.76,"lon":-77.15}}),
        ({"gpsLocation":{"type":"Polygon","coordinates":[[[-77.15,38.76]]]}}),
        ({"gpsLocation":{"type":"Point","coordinates":[-77.15]}})"#,
    )
    .unwrap();

    let hits = spatial_rows(
        &rt,
        "SEARCH SPATIAL RADIUS 38.76 -77.15 10.0 COLLECTION events COLUMN gpsLocation",
    );
    assert!(
        hits.is_empty(),
        "non-geo, missing, non-Point GeoJSON, and malformed Point values must be skipped"
    );
}

#[test]
fn spatial_full_scan_document_column_accepts_geojson_point_lon_lat_order() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
    rt.execute_query("CREATE DOCUMENT events").unwrap();
    rt.execute_query(
        r#"INSERT INTO events DOCUMENT VALUES
        ({"name":"dc","gpsLocation":{"type":"Point","coordinates":[-77.15,38.76]}}),
        ({"name":"antarctic-mirror","gpsLocation":{"type":"Point","coordinates":[38.76,-77.15]}})"#,
    )
    .unwrap();

    let dc = spatial_rows(
        &rt,
        "SEARCH SPATIAL RADIUS 38.76 -77.15 10.0 COLLECTION events COLUMN gpsLocation",
    );
    assert_eq!(dc.len(), 1, "GeoJSON Point must use [lon, lat] order");

    let swapped = spatial_rows(
        &rt,
        "SEARCH SPATIAL RADIUS -77.15 38.76 10.0 COLLECTION events COLUMN gpsLocation",
    );
    assert_eq!(
        swapped.len(),
        1,
        "the mirrored fixture proves swapped coordinates land elsewhere"
    );
    assert!(
        dc[0].0 < swapped[0].0,
        "the first inserted document is the DC point; a swapped implementation returns the mirror"
    );
}

#[test]
fn h3_create_index_reports_existing_geo_coverage() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
    rt.execute_query("CREATE DOCUMENT events").unwrap();
    rt.execute_query(
        r#"INSERT INTO events DOCUMENT VALUES ({"gpsLocation":{"lat":38.76,"lon":-77.15}})"#,
    )
    .unwrap();

    let res = rt
        .execute_query("CREATE INDEX idx_loc ON events (gpsLocation) USING H3")
        .unwrap();
    assert_eq!(
        result_message(&res),
        "index 'idx_loc' created on 'events' (gpsLocation) using H3 (1 of 1 entities indexed)"
    );
}

#[test]
fn h3_create_index_reports_zero_coverage_shape_hint_for_non_empty_collection() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
    rt.execute_query("CREATE DOCUMENT events").unwrap();
    // A GeoJSON Point would index since gh-1943; LineString stays out of
    // the recognized-point set, keeping this fixture shape-mismatched.
    rt.execute_query(
        r#"INSERT INTO events DOCUMENT VALUES
           ({"gpsLocation":"not-geo"}),
           ({"name":"missing"}),
           ({"gpsLocation":{"type":"LineString","coordinates":[[-77.15,38.76],[-77.2,38.8]]}})"#,
    )
    .unwrap();

    let res = rt
        .execute_query("CREATE INDEX idx_loc ON events (gpsLocation) USING H3")
        .unwrap();
    assert_eq!(
        result_message(&res),
        "index 'idx_loc' created on 'events' (gpsLocation) using H3 (0 of 3 entities indexed — no indexable geo value in 'gpsLocation'; expected GEO_POINT, {lat, lon} object, or GeoJSON Point)"
    );
}

#[test]
fn h3_create_index_reports_plain_zero_for_empty_collection() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
    rt.execute_query("CREATE DOCUMENT events").unwrap();

    let res = rt
        .execute_query("CREATE INDEX idx_loc ON events (gpsLocation) USING H3")
        .unwrap();
    assert_eq!(
        result_message(&res),
        "index 'idx_loc' created on 'events' (gpsLocation) using H3 (0 of 0 entities indexed)"
    );
}

#[test]
fn spatial_search_reports_zero_geo_notice_only_for_shape_mismatch() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
    rt.execute_query("CREATE DOCUMENT events").unwrap();
    // A GeoJSON Point would match since gh-1943; LineString stays out of
    // the recognized-point set, keeping this fixture shape-mismatched.
    rt.execute_query(
        r#"INSERT INTO events DOCUMENT VALUES
           ({"gpsLocation":"not-geo"}),
           ({"name":"missing"}),
           ({"gpsLocation":{"type":"LineString","coordinates":[[-77.15,38.76],[-77.2,38.8]]}})"#,
    )
    .unwrap();

    let res = rt
        .execute_query(
            "SEARCH SPATIAL RADIUS 38.76 -77.15 10.0 COLLECTION events COLUMN gpsLocation",
        )
        .unwrap();
    assert!(res.result.records.is_empty());
    assert_eq!(
        res.notice.as_deref(),
        Some(
            "no entity in 'events' has an indexable geo value in column 'gpsLocation' (expected GEO_POINT, {lat, lon} object, or GeoJSON Point)."
        )
    );
    rt.execute_query("CREATE INDEX idx_loc ON events (gpsLocation) USING H3")
        .unwrap();
    let res = rt
        .execute_query(
            "SEARCH SPATIAL RADIUS 38.76 -77.15 10.0 COLLECTION events COLUMN gpsLocation",
        )
        .unwrap();
    assert!(res.result.records.is_empty());
    assert_eq!(
        res.notice.as_deref(),
        Some(
            "no entity in 'events' has an indexable geo value in column 'gpsLocation' (expected GEO_POINT, {lat, lon} object, or GeoJSON Point)."
        )
    );

    let empty = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
    empty.execute_query("CREATE DOCUMENT events").unwrap();
    let res = empty
        .execute_query(
            "SEARCH SPATIAL RADIUS 38.76 -77.15 10.0 COLLECTION events COLUMN gpsLocation",
        )
        .unwrap();
    assert!(res.result.records.is_empty());
    assert_eq!(res.notice, None);

    let miss = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
    miss.execute_query("CREATE DOCUMENT events").unwrap();
    miss.execute_query(
        r#"INSERT INTO events DOCUMENT VALUES ({"gpsLocation":{"lat":40.7,"lon":-74.0}})"#,
    )
    .unwrap();
    let res = miss
        .execute_query(
            "SEARCH SPATIAL RADIUS 38.76 -77.15 1.0 COLLECTION events COLUMN gpsLocation",
        )
        .unwrap();
    assert!(res.result.records.is_empty());
    assert_eq!(res.notice, None);
}

#[test]
fn spatial_row_named_column_wins_and_missing_column_uses_legacy_fallback() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
    rt.execute_query("CREATE TABLE vehicles (id INT, home GEOPOINT, live_loc GEOPOINT)")
        .unwrap();
    rt.execute_query(
        "INSERT INTO vehicles (id, home, live_loc) VALUES (1, '38.76,-77.15', '40.7,-74.0')",
    )
    .unwrap();

    let home = spatial_rows(
        &rt,
        "SEARCH SPATIAL RADIUS 38.76 -77.15 1.0 COLLECTION vehicles COLUMN home",
    );
    assert_eq!(home.len(), 1, "resolvable named row column must hit");

    let current = spatial_rows(
        &rt,
        "SEARCH SPATIAL RADIUS 38.76 -77.15 1.0 COLLECTION vehicles COLUMN live_loc",
    );
    assert!(
        current.is_empty(),
        "legacy any-geo fallback must not override a resolvable row column"
    );

    rt.execute_query("CREATE TABLE fallback_places (id INT, loc GEOPOINT)")
        .unwrap();
    rt.execute_query("INSERT INTO fallback_places (id, loc) VALUES (1, '38.76,-77.15')")
        .unwrap();
    let missing = spatial_rows(
        &rt,
        "SEARCH SPATIAL RADIUS 38.76 -77.15 1.0 COLLECTION fallback_places COLUMN missing_geo",
    );
    assert_eq!(
        missing.len(),
        1,
        "legacy any-geo fallback must remain for row entities when COLUMN is absent"
    );
}

#[test]
fn h3_document_body_repro_backfills_existing_documents() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
    rt.execute_query("CREATE DOCUMENT events").unwrap();
    rt.execute_query(
        r#"INSERT INTO events DOCUMENT VALUES ({"gpsLocation":{"type":"Point","coordinates":[-77.15,38.76]}})"#,
    )
    .unwrap();

    rt.execute_query("CREATE INDEX idx_loc ON events (gpsLocation) USING H3")
        .unwrap();

    let (kind, entries) = show_index(&rt, "events", "idx_loc")
        .expect("document H3 index must appear in red.show_indexes");
    assert_eq!(kind, "H3");
    assert_eq!(
        entries, 1,
        "document H3 backfill must index the existing body field"
    );

    let hits = spatial_rows(
        &rt,
        "SEARCH SPATIAL RADIUS 38.76 -77.15 10.0 COLLECTION events COLUMN gpsLocation",
    );
    assert_eq!(hits.len(), 1, "the #1866 document repro must return a hit");
    assert_eq!(
        hits[0].1,
        0.0_f64.to_bits(),
        "exact GeoJSON Point document hit must report zero distance"
    );
}

#[test]
fn h3_document_body_indexes_live_inserts() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
    rt.execute_query("CREATE DOCUMENT events").unwrap();
    rt.execute_query("CREATE INDEX idx_loc ON events (gpsLocation) USING H3")
        .unwrap();

    rt.execute_query(
        r#"INSERT INTO events DOCUMENT VALUES ({"gpsLocation":{"type":"Point","coordinates":[-77.15,38.76]}})"#,
    )
    .unwrap();

    let (_, entries) = show_index(&rt, "events", "idx_loc").unwrap();
    assert_eq!(
        entries, 1,
        "document H3 live maintenance must index inserts after CREATE INDEX"
    );
    let hits = spatial_rows(
        &rt,
        "SEARCH SPATIAL RADIUS 38.76 -77.15 10.0 COLLECTION events COLUMN gpsLocation",
    );
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0].1, 0.0_f64.to_bits());
}

#[test]
fn h3_document_geojson_point_lon_lat_order_is_adversarial() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
    rt.execute_query("CREATE DOCUMENT events").unwrap();
    rt.execute_query("CREATE INDEX idx_loc ON events (gpsLocation) USING H3")
        .unwrap();
    rt.execute_query(
        r#"INSERT INTO events DOCUMENT VALUES
        ({"name":"dc","gpsLocation":{"type":"Point","coordinates":[-77.15,38.76]}})"#,
    )
    .unwrap();

    let correct = spatial_rows(
        &rt,
        "SEARCH SPATIAL RADIUS 38.76 -77.15 10.0 COLLECTION events COLUMN gpsLocation",
    );
    assert_eq!(
        correct.len(),
        1,
        "H3 index must encode coordinates[1] as latitude and coordinates[0] as longitude"
    );

    let mirrored = spatial_rows(
        &rt,
        "SEARCH SPATIAL RADIUS -77.15 38.76 10.0 COLLECTION events COLUMN gpsLocation",
    );
    assert!(
        mirrored.is_empty(),
        "a swapped implementation would index this point near the mirrored continent"
    );
}

#[test]
fn h3_document_body_update_delete_and_missing_value_lifecycle() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
    rt.execute_query("CREATE DOCUMENT events").unwrap();
    rt.execute_query(
        r#"INSERT INTO events DOCUMENT VALUES
           ({"name":"moving","gpsLocation":{"lat":38.76,"lon":-77.15}}),
           ({"name":"missing"}),
           ({"name":"bad","gpsLocation":"not-geo"})"#,
    )
    .unwrap();
    rt.execute_query("CREATE INDEX idx_loc ON events (gpsLocation) USING H3")
        .unwrap();

    let (_, entries) = show_index(&rt, "events", "idx_loc").unwrap();
    assert_eq!(
        entries, 1,
        "missing and non-geo document values must be absent from H3"
    );

    rt.execute_query(
        r#"UPDATE events SET gpsLocation = JSON_PARSE('{"lat":40.7,"lon":-74.0}') WHERE name = 'moving'"#,
    )
    .unwrap();
    assert!(
        spatial_rows(
            &rt,
            "SEARCH SPATIAL RADIUS 38.76 -77.15 1.0 COLLECTION events COLUMN gpsLocation",
        )
        .is_empty(),
        "document UPDATE must remove the old H3 cell"
    );
    assert_eq!(
        spatial_rows(
            &rt,
            "SEARCH SPATIAL RADIUS 40.7 -74.0 1.0 COLLECTION events COLUMN gpsLocation",
        )
        .len(),
        1,
        "document UPDATE must insert the new H3 cell"
    );

    rt.execute_query(
        r#"UPDATE events SET gpsLocation = JSON_PARSE('{"lat":38.76,"lon":-77.15}') WHERE name = 'missing'"#,
    )
    .unwrap();
    assert_eq!(
        spatial_rows(
            &rt,
            "SEARCH SPATIAL RADIUS 38.76 -77.15 1.0 COLLECTION events COLUMN gpsLocation",
        )
        .len(),
        1,
        "a document that gains a valid geo field must appear in H3"
    );

    rt.execute_query("DELETE FROM events WHERE name = 'moving'")
        .unwrap();
    assert!(
        spatial_rows(
            &rt,
            "SEARCH SPATIAL RADIUS 40.7 -74.0 1.0 COLLECTION events COLUMN gpsLocation",
        )
        .is_empty(),
        "document DELETE must remove the H3 index entry"
    );
}

#[test]
fn h3_document_body_dotted_path_backfills_and_searches() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
    rt.execute_query("CREATE DOCUMENT events").unwrap();
    rt.execute_query(
        r#"INSERT INTO events DOCUMENT VALUES
           ({"location":{"gps":{"lat":38.76,"lon":-77.15}}})"#,
    )
    .unwrap();

    rt.execute_query("CREATE INDEX idx_loc ON events (location.gps) USING H3")
        .unwrap();

    let (_, entries) = show_index(&rt, "events", "idx_loc").unwrap();
    assert_eq!(entries, 1, "dotted document H3 path must backfill");
    let hits = spatial_rows(
        &rt,
        "SEARCH SPATIAL RADIUS 38.76 -77.15 1.0 COLLECTION events COLUMN location.gps",
    );
    assert_eq!(hits.len(), 1, "dotted document H3 path must search");
    assert_eq!(hits[0].1, 0.0_f64.to_bits());
}

#[test]
fn h3_document_radius_parity_with_full_scan() {
    let queries: Vec<String> = [
        (48.8566, 2.3522, 0.5),
        (48.8566, 2.3522, 5.0),
        (48.8566, 2.3522, 50.0),
    ]
    .iter()
    .map(|(clat, clon, r)| {
        format!("SEARCH SPATIAL RADIUS {clat} {clon} {r} COLLECTION events COLUMN gpsLocation")
    })
    .collect();
    assert_h3_document_parity(
        "CREATE INDEX idx_loc ON events (gpsLocation) USING H3",
        &queries,
    );
}

#[test]
fn h3_document_nearest_parity_with_full_scan() {
    let queries: Vec<String> = [
        (48.8566, 2.3522, 1),
        (48.8566, 2.3522, 4),
        (48.8584, 2.2945, 3),
    ]
    .iter()
    .map(|(lat, lon, k)| {
        format!("SEARCH SPATIAL NEAREST {lat} {lon} K {k} COLLECTION events COLUMN gpsLocation")
    })
    .collect();
    assert_h3_document_parity(
        "CREATE INDEX idx_loc ON events (gpsLocation) USING H3 (9)",
        &queries,
    );
}

#[test]
fn h3_document_bbox_parity_with_full_scan() {
    let queries: Vec<String> = [
        (48.84, 2.33, 48.87, 2.36),
        (48.80, 2.25, 48.90, 2.40),
        (-90.0, -180.0, 90.0, 180.0),
    ]
    .iter()
    .map(|(min_lat, min_lon, max_lat, max_lon)| {
        format!(
            "SEARCH SPATIAL BBOX {min_lat} {min_lon} {max_lat} {max_lon} COLLECTION events COLUMN gpsLocation"
        )
    })
    .collect();
    assert_h3_document_parity(
        "CREATE INDEX idx_loc ON events (gpsLocation) USING H3",
        &queries,
    );
}

#[test]
fn h3_radius_parity_with_full_scan() {
    // Tight radii land on res-9 cell boundaries (the +1 ring margin must
    // still find the neighbouring in-radius points); large radii exceed the
    // cover cap and fall back to the full scan — both must match.
    let queries: Vec<String> = [
        (48.8566, 2.3522, 0.5),
        (48.8566, 2.3522, 1.0),
        (48.8566, 2.3522, 5.0),
        (48.8584, 2.2945, 2.0),
        (48.8566, 2.3522, 50.0),
        (48.8566, 2.3522, 500.0),
        (48.8566, 2.3522, 20000.0),
    ]
    .iter()
    .map(|(clat, clon, r)| {
        format!("SEARCH SPATIAL RADIUS {clat} {clon} {r} COLLECTION places COLUMN loc")
    })
    .collect();
    assert_h3_parity("CREATE INDEX idx ON places (loc) USING H3", &queries);
}

#[test]
fn h3_nearest_parity_with_full_scan() {
    let queries: Vec<String> = [
        (48.8566, 2.3522, 1),
        (48.8566, 2.3522, 4),
        (48.8566, 2.3522, 6),
        (48.8584, 2.2945, 3),
        // K larger than the corpus → ring expansion exhausts and the cover
        // proof falls back to the full scan; results must still match.
        (48.8566, 2.3522, 50),
    ]
    .iter()
    .map(|(lat, lon, k)| {
        format!("SEARCH SPATIAL NEAREST {lat} {lon} K {k} COLLECTION places COLUMN loc")
    })
    .collect();
    assert_h3_parity("CREATE INDEX idx ON places (loc) USING H3 (9)", &queries);
}

/// Two circles of rows around `0,0`, 12 rows each, every row of a circle at
/// exactly the same distance but spread over four directions and H3 cells.
/// `far_rows` picks the H3 route: with many of them the candidates are fetched
/// by id, with none they filter a scan.
fn seed_tied_places(far_rows: usize) -> RedDBRuntime {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
    rt.execute_query("CREATE TABLE places (id INT, loc GEOPOINT)")
        .unwrap();
    let mut points = Vec::new();
    for _ in 0..3 {
        for degrees in [0.006, 0.003] {
            for (lat, lon) in [(1.0, 0.0), (0.0, 1.0), (-1.0, 0.0), (0.0, -1.0)] {
                points.push(format!("{},{}", lat * degrees, lon * degrees));
            }
        }
    }
    points.extend((0..far_rows).map(|_| "51.5074,-0.1278".to_string()));
    for (id, point) in points.iter().enumerate() {
        rt.execute_query(&format!(
            "INSERT INTO places (id, loc) VALUES ({id}, '{point}')"
        ))
        .unwrap();
    }
    rt
}

#[test]
fn spatial_ties_keep_one_order_at_every_limit_with_and_without_h3() {
    const NEAR_ROWS: usize = 24;
    for far_rows in [0, 200] {
        let rt = seed_tied_places(far_rows);
        let nearest = |k: usize| {
            spatial_rows(
                &rt,
                &format!("SEARCH SPATIAL NEAREST 0.0 0.0 K {k} COLLECTION places COLUMN loc"),
            )
        };

        // The reference is the documented order itself, not one of the routes.
        let mut by_distance = nearest(NEAR_ROWS + far_rows);
        assert_eq!(by_distance.len(), NEAR_ROWS + far_rows);
        by_distance.sort_by(|left, right| {
            f64::from_bits(left.1)
                .total_cmp(&f64::from_bits(right.1))
                .then_with(|| left.0.cmp(&right.0))
        });
        let circles: HashSet<u64> = by_distance[..NEAR_ROWS].iter().map(|row| row.1).collect();
        assert_eq!(circles.len(), 2, "each circle must be one exact tie");
        let mut by_id: Vec<u64> = by_distance[..NEAR_ROWS].iter().map(|row| row.0).collect();
        by_id.sort_unstable();

        for route in ["full scan", "H3"] {
            if route == "H3" {
                rt.execute_query("CREATE INDEX idx ON places (loc) USING H3 (9)")
                    .unwrap();
            }
            for limit in 1..=NEAR_ROWS {
                let context = format!("{route}, {far_rows} far rows, limit {limit}");
                assert_eq!(nearest(limit), by_distance[..limit], "NEAREST, {context}");
                assert_eq!(
                    spatial_rows(
                        &rt,
                        &format!(
                            "SEARCH SPATIAL RADIUS 0.0 0.0 2.0 \
                             COLLECTION places COLUMN loc LIMIT {limit}"
                        )
                    ),
                    by_distance[..limit],
                    "RADIUS, {context}"
                );
                for area in [
                    "BBOX -0.01 -0.01 0.01 0.01",
                    "WITHIN POLYGON ((-0.01 -0.01), (-0.01 0.01), (0.01 0.01), (0.01 -0.01))",
                ] {
                    assert_eq!(
                        spatial_entity_ids(
                            &rt,
                            &format!(
                                "SEARCH SPATIAL {area} \
                                 COLLECTION places COLUMN loc LIMIT {limit}"
                            )
                        ),
                        by_id[..limit],
                        "{area}, {context}"
                    );
                }
            }
        }
    }
}

#[test]
fn h3_nearest_finds_a_closer_row_two_rings_away() {
    // Central Buenos Aires, where cell edges are about 0.83 of the average for
    // the resolution. The query point sits next to a cell corner: the closest
    // row is one short edge away in the second ring, the other one is farther
    // away but in the first ring.
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
    rt.execute_query("CREATE TABLE places (id INT, loc GEOPOINT)")
        .unwrap();
    for (id, loc) in [
        (1, "-34.61113,-58.38155"), // ~191 m, first ring
        (2, "-34.61060,-58.38297"), // ~165 m, second ring
    ] {
        rt.execute_query(&format!(
            "INSERT INTO places (id, loc) VALUES ({id}, '{loc}')"
        ))
        .unwrap();
    }
    let query = "SEARCH SPATIAL NEAREST -34.60943 -58.38186 K 1 COLLECTION places COLUMN loc";
    let expected = spatial_rows(&rt, query);
    assert_eq!(expected.len(), 1);
    let distance_km = f64::from_bits(expected[0].1);
    assert!(
        (0.160..0.170).contains(&distance_km),
        "the full scan must return the closest row, got {distance_km} km"
    );

    rt.execute_query("CREATE INDEX idx ON places (loc) USING H3")
        .unwrap();
    assert_eq!(spatial_rows(&rt, query), expected);
}

#[test]
fn h3_bbox_parity_with_full_scan() {
    let queries: Vec<String> = [
        (48.84, 2.33, 48.87, 2.36),   // tight box around the centre cluster
        (48.80, 2.25, 48.90, 2.40),   // wider Paris box
        (48.00, 2.00, 50.00, 3.00),   // region-scale box
        (-90.0, -180.0, 90.0, 180.0), // whole globe
    ]
    .iter()
    .map(|(min_lat, min_lon, max_lat, max_lon)| {
        format!(
            "SEARCH SPATIAL BBOX {min_lat} {min_lon} {max_lat} {max_lon} COLLECTION places COLUMN loc"
        )
    })
    .collect();
    assert_h3_parity("CREATE INDEX idx ON places (loc) USING H3", &queries);
}

#[test]
fn h3_polygon_parity_with_full_scan_for_adversarial_shapes() {
    let queries = vec![
        // Rectangle from the issue: includes interior points plus documented
        // vertex/edge ties.
        "SEARCH SPATIAL WITHIN POLYGON ((38.70 -77.20), (38.80 -77.20), (38.80 -77.05), (38.70 -77.05)) COLLECTION couriers COLUMN loc".to_string(),
        // Tiny polygon inside one H3 cell: H3 covers only prunes; exact
        // point-in-polygon decides the answer.
        "SEARCH SPATIAL WITHIN POLYGON ((38.7499 -77.1501), (38.7501 -77.1501), (38.7501 -77.1499), (38.7499 -77.1499)) COLLECTION couriers COLUMN loc".to_string(),
        // Non-convex shape handled by the exact even-odd post-filter.
        "SEARCH SPATIAL WITHIN POLYGON ((38.70 -77.20), (38.80 -77.20), (38.74 -77.12), (38.80 -77.05), (38.70 -77.05)) COLLECTION couriers COLUMN loc".to_string(),
        // Region-scale polygon at fine resolution exceeds the cover cap and
        // falls back to the full scan; results must still be identical.
        "SEARCH SPATIAL WITHIN POLYGON ((-80.0 -80.0), (80.0 -80.0), (80.0 80.0), (-80.0 80.0)) COLLECTION couriers COLUMN loc".to_string(),
    ];
    assert_polygon_parity("CREATE INDEX idx ON couriers (loc) USING H3 (15)", &queries);
}

#[test]
fn spatial_within_polygon_reads_document_body_column_with_and_without_h3() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
    rt.execute_query("CREATE DOCUMENT couriers").unwrap();
    rt.execute_query(
        r#"INSERT INTO couriers DOCUMENT VALUES
        ({"current":{"lat":38.75,"lon":-77.15},"name":"inside"}),
        ({"current":{"lat":38.69,"lon":-77.15},"name":"outside"}),
        ({"home":{"lat":38.75,"lon":-77.15},"name":"wrong-field"})"#,
    )
    .unwrap();

    let q = "SEARCH SPATIAL WITHIN POLYGON ((38.70 -77.20), (38.80 -77.20), (38.80 -77.05), (38.70 -77.05)) COLLECTION couriers COLUMN current";
    let baseline = spatial_entity_ids(&rt, q);
    assert_eq!(
        baseline.len(),
        1,
        "full scan must read only the named document body field"
    );

    rt.execute_query("CREATE INDEX idx_current ON couriers (current) USING H3")
        .unwrap();
    assert_eq!(
        spatial_entity_ids(&rt, q),
        baseline,
        "indexed document polygon search must match full scan"
    );
}

#[test]
fn spatial_within_polygon_rejects_degenerate_and_antimeridian_inputs() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
    rt.execute_query("CREATE TABLE places (id INT, loc GEOPOINT)")
        .unwrap();
    for (sql, needle) in [
        (
            "SEARCH SPATIAL WITHIN POLYGON ((0 0), (1 1)) COLLECTION places COLUMN loc",
            "at least 3 vertices",
        ),
        (
            "SEARCH SPATIAL WITHIN POLYGON ((91 0), (0 0), (1 1)) COLLECTION places COLUMN loc",
            "lat",
        ),
        (
            "SEARCH SPATIAL WITHIN POLYGON ((0 170), (10 -170), (0 -160)) COLLECTION places COLUMN loc",
            "antimeridian",
        ),
    ] {
        let err = rt
            .execute_query(sql)
            .expect_err("invalid polygon must be rejected");
        let msg = err.to_string();
        assert!(
            msg.contains(needle),
            "expected {needle:?} in error message, got {msg:?}"
        );
    }
}

#[test]
fn h3_polygon_cover_is_superset_for_generated_rectangles() {
    let queries: Vec<String> = [
        (38.73, -77.18, 38.77, -77.12),
        (38.69, -77.21, 38.76, -77.14),
        (38.76, -77.18, 38.81, -77.10),
        (38.70, -77.20, 38.80, -77.05),
        (38.68, -77.22, 38.82, -77.03),
    ]
    .iter()
    .map(|(min_lat, min_lon, max_lat, max_lon)| {
        format!(
            "SEARCH SPATIAL WITHIN POLYGON (({min_lat} {min_lon}), ({max_lat} {min_lon}), ({max_lat} {max_lon}), ({min_lat} {max_lon})) COLLECTION couriers COLUMN loc"
        )
    })
    .collect();
    assert_polygon_parity("CREATE INDEX idx ON couriers (loc) USING H3 (9)", &queries);
}

// ── GEO_WITHIN predicate (PRD #1939 / #1945) ─────────────────────────────────
//
// `GEO_WITHIN(col, POLYGON(...))` is an ordinary boolean predicate. Its truth
// value per entity is the `SEARCH SPATIAL WITHIN POLYGON` verb's inside-test,
// and its planner treatment mirrors the GEO_DISTANCE predicate: H3-accelerated
// when the column is indexed and the polygon is constant, exact scan otherwise,
// byte-identical either way.

/// The rectangle from the issue, spelled for the predicate.
const GEOFENCE_POLYGON: &str =
    "POLYGON((38.70 -77.20), (38.80 -77.20), (38.80 -77.05), (38.70 -77.05))";

/// The same rectangle spelled for the `SEARCH SPATIAL WITHIN POLYGON` verb.
const GEOFENCE_VERB_POLYGON: &str =
    "POLYGON ((38.70 -77.20), (38.80 -77.20), (38.80 -77.05), (38.70 -77.05))";

fn int_ids(rt: &RedDBRuntime, query: &str) -> Vec<i64> {
    rt.execute_query(query)
        .unwrap_or_else(|err| panic!("query must execute: {query}\n  error: {err}"))
        .result
        .records
        .iter()
        .map(|record| match record.get("id") {
            Some(Value::Integer(value)) => *value,
            other => panic!("expected id integer field, got {other:?} in {record:?}"),
        })
        .collect()
}

fn names(rt: &RedDBRuntime, query: &str) -> Vec<String> {
    rt.execute_query(query)
        .unwrap_or_else(|err| panic!("query must execute: {query}\n  error: {err}"))
        .result
        .records
        .iter()
        .map(|record| text_field(record, "name").to_string())
        .collect()
}

/// Couriers carrying the non-spatial attributes the predicate has to
/// compose with. Ids are laid out so that geofence membership, `status`
/// and `shift` each cut the set differently.
fn seed_courier_fleet() -> RedDBRuntime {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
    rt.execute_query(
        "CREATE TABLE couriers (id INT, name TEXT, status TEXT, shift TEXT, loc GEOPOINT)",
    )
    .unwrap();
    for (id, name, status, shift, loc) in [
        (1, "ada", "available", "night", "38.75,-77.15"),
        (2, "bo", "available", "night", "38.79,-77.19"),
        (3, "cy", "busy", "night", "38.75,-77.10"),
        (4, "di", "available", "day", "38.75,-77.10"),
        (5, "eve", "available", "night", "38.69,-77.15"),
        (6, "fen", "available", "night", "39.00,-77.15"),
        (7, "gus", "available", "night", "38.70,-77.20"),
    ] {
        rt.execute_query(&format!(
            "INSERT INTO couriers (id, name, status, shift, loc) \
             VALUES ({id}, '{name}', '{status}', '{shift}', '{loc}')"
        ))
        .unwrap();
    }
    rt
}

/// Documents whose geo field is spelled `current` — a word the lexer reads
/// as the window-frame keyword. The predicate must keep the typed spelling
/// or the case-sensitive body lookup misses.
fn seed_courier_documents() -> RedDBRuntime {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
    rt.execute_query("CREATE DOCUMENT couriers").unwrap();
    rt.execute_query(
        r#"INSERT INTO couriers DOCUMENT VALUES
        ({"name":"ada","status":"available","current":{"lat":38.75,"lon":-77.15}}),
        ({"name":"bo","status":"available","current":{"lat":38.79,"lon":-77.19}}),
        ({"name":"cy","status":"busy","current":{"lat":38.75,"lon":-77.10}}),
        ({"name":"eve","status":"available","current":{"lat":38.69,"lon":-77.15}}),
        ({"name":"hal","status":"available","home":{"lat":38.75,"lon":-77.15}})"#,
    )
    .unwrap();
    rt
}

#[test]
fn geo_within_predicate_composes_with_filters_projections_and_order_by() {
    let rt = seed_courier_fleet();
    let selected = names(
        &rt,
        &format!(
            "SELECT id, name FROM couriers \
             WHERE GEO_WITHIN(loc, {GEOFENCE_POLYGON}) \
               AND status = 'available' \
               AND shift = 'night' \
             ORDER BY name"
        ),
    );
    assert_eq!(
        selected,
        ["ada", "bo", "gus"],
        "geofence membership must intersect with the ordinary predicates"
    );

    let limited = names(
        &rt,
        &format!(
            "SELECT name FROM couriers \
             WHERE GEO_WITHIN(loc, {GEOFENCE_POLYGON}) \
             ORDER BY name DESC LIMIT 2"
        ),
    );
    assert_eq!(
        limited,
        ["gus", "di"],
        "ORDER BY / LIMIT apply on top of the predicate"
    );

    let negated = names(
        &rt,
        &format!(
            "SELECT name FROM couriers \
             WHERE NOT GEO_WITHIN(loc, {GEOFENCE_POLYGON}) \
             ORDER BY name"
        ),
    );
    assert_eq!(
        negated,
        ["eve", "fen"],
        "NOT over the predicate returns exactly the entities outside the fence"
    );
}

#[test]
fn geo_within_predicate_composes_over_documents_with_keyword_column() {
    let rt = seed_courier_documents();
    let query = format!(
        "SELECT name FROM couriers \
         WHERE GEO_WITHIN(current, {GEOFENCE_POLYGON}) \
           AND status = 'available' \
         ORDER BY name"
    );
    assert_eq!(
        names(&rt, &query),
        ["ada", "bo"],
        "the document body field `current` must survive the keyword token"
    );

    rt.execute_query("CREATE INDEX idx_current ON couriers (current) USING H3")
        .unwrap();
    assert_eq!(
        names(&rt, &query),
        ["ada", "bo"],
        "indexed document route must match the full scan"
    );

    // A courier with a `home` but no `current` is outside every fence,
    // exactly as the verb skips an entity with no geo value.
    let home_only = names(
        &rt,
        &format!("SELECT name FROM couriers WHERE GEO_WITHIN(home, {GEOFENCE_POLYGON})"),
    );
    assert_eq!(
        home_only,
        ["hal"],
        "the predicate reads the named field, not any geo field"
    );
}

/// The verb's polygon corpus, re-spelled as predicates. Indexed and
/// unindexed routes must agree row for row.
#[test]
fn geo_within_predicate_indexed_and_scan_routes_are_identical() {
    let polygons = [
        // Rectangle from the issue: interior points plus vertex/edge ties.
        "POLYGON((38.70 -77.20), (38.80 -77.20), (38.80 -77.05), (38.70 -77.05))",
        // Tiny polygon inside one H3 cell: the cover only prunes.
        "POLYGON((38.7499 -77.1501), (38.7501 -77.1501), (38.7501 -77.1499), (38.7499 -77.1499))",
        // Non-convex shape, resolved by the exact even-odd post-filter.
        "POLYGON((38.70 -77.20), (38.80 -77.20), (38.74 -77.12), (38.80 -77.05), (38.70 -77.05))",
        // Region-scale polygon whose cover exceeds the cap: falls back to
        // the exact scan even though the column is indexed.
        "POLYGON((-80.0 -80.0), (80.0 -80.0), (80.0 80.0), (-80.0 80.0))",
    ];
    let queries: Vec<String> = polygons
        .iter()
        .map(|polygon| {
            format!("SELECT id FROM couriers WHERE GEO_WITHIN(loc, {polygon}) ORDER BY id")
        })
        .collect();

    let rt = seed_geofence_rows();
    let baseline: Vec<Vec<i64>> = queries.iter().map(|q| int_ids(&rt, q)).collect();
    rt.execute_query("CREATE INDEX idx ON couriers (loc) USING H3 (15)")
        .unwrap();
    for (query, expected) in queries.iter().zip(&baseline) {
        assert_eq!(
            &int_ids(&rt, query),
            expected,
            "H3-accelerated GEO_WITHIN diverged from the scan for: {query}"
        );
    }
}

/// One inside-test authority: the predicate and the verb must select the
/// same entities from the same data, indexed or not.
#[test]
fn geo_within_predicate_agrees_with_within_polygon_verb() {
    for create_index in [
        None,
        Some("CREATE INDEX idx ON couriers (loc) USING H3 (9)"),
    ] {
        let rt = seed_geofence_rows();
        if let Some(create_index) = create_index {
            rt.execute_query(create_index).unwrap();
        }

        let verb_hits = spatial_hit_keys(
            &rt,
            "couriers",
            &format!(
                "SEARCH SPATIAL WITHIN {GEOFENCE_VERB_POLYGON} COLLECTION couriers COLUMN loc"
            ),
        );
        let predicate_hits: HashSet<String> = int_ids(
            &rt,
            &format!("SELECT id FROM couriers WHERE GEO_WITHIN(loc, {GEOFENCE_POLYGON})"),
        )
        .into_iter()
        .map(|id| id.to_string())
        .collect();

        assert!(
            !verb_hits.is_empty(),
            "the shared corpus must produce hits, indexed={}",
            create_index.is_some()
        );
        assert_eq!(
            predicate_hits,
            verb_hits,
            "predicate and verb must share one inside-test, indexed={}",
            create_index.is_some()
        );
    }
}

#[test]
fn geo_within_explain_distinguishes_accelerated_from_scan_plans() {
    let unindexed = seed_geofence_rows();
    let scan_ops = explain_ops(
        &unindexed,
        &format!("EXPLAIN SELECT id FROM couriers WHERE GEO_WITHIN(loc, {GEOFENCE_POLYGON})"),
    );
    assert!(
        scan_ops.iter().all(|op| op != "geo_h3_index_seek"),
        "an unindexed column must keep the scan path: {scan_ops:?}"
    );

    let indexed = seed_geofence_rows();
    indexed
        .execute_query("CREATE INDEX idx ON couriers (loc) USING H3 (9)")
        .unwrap();
    let indexed_ops = explain_ops(
        &indexed,
        &format!("EXPLAIN SELECT id FROM couriers WHERE GEO_WITHIN(loc, {GEOFENCE_POLYGON})"),
    );
    assert!(
        indexed_ops.iter().any(|op| op == "geo_h3_index_seek"),
        "an indexed constant polygon must explain the H3 route: {indexed_ops:?}"
    );

    // A polygon whose first vertex latitude comes from a column differs
    // per row, so no single covering set describes it: scan path.
    let non_constant_ops = explain_ops(
        &indexed,
        "EXPLAIN SELECT id FROM couriers \
         WHERE GEO_WITHIN(loc, POLYGON((id -77.20), (38.80 -77.20), (38.80 -77.05)))",
    );
    assert!(
        non_constant_ops.iter().all(|op| op != "geo_h3_index_seek"),
        "a non-constant polygon must keep the scan path: {non_constant_ops:?}"
    );

    // A negated predicate says nothing about where non-matches live, so
    // the covering cells cannot prune it.
    let negated_ops = explain_ops(
        &indexed,
        &format!("EXPLAIN SELECT id FROM couriers WHERE NOT GEO_WITHIN(loc, {GEOFENCE_POLYGON})"),
    );
    assert!(
        negated_ops.iter().all(|op| op != "geo_h3_index_seek"),
        "a negated predicate must keep the scan path: {negated_ops:?}"
    );
}

#[test]
fn geo_within_predicate_rejects_degenerate_and_antimeridian_polygons() {
    let rt = seed_geofence_rows();
    for (polygon, needle) in [
        ("POLYGON((0 0), (1 1))", "at least 3 vertices"),
        ("POLYGON((91 0), (0 0), (1 1))", "lat"),
        ("POLYGON((0 170), (10 -170), (0 -160))", "antimeridian"),
    ] {
        let err = rt
            .execute_query(&format!(
                "SELECT id FROM couriers WHERE GEO_WITHIN(loc, {polygon})"
            ))
            .expect_err("invalid polygon must be rejected");
        let message = err.to_string();
        assert!(
            message.contains(needle),
            "expected {needle:?} in error message, got {message:?}"
        );
    }
}

// ── Slice 4 (PRD #1574 / #1578): H3 is the DEFAULT spatial index ─────────────
//
// A generic spatial index request (`USING SPATIAL`) resolves to the
// disk-resident H3 index, NOT the retired in-RAM R-tree.

#[test]
fn bare_spatial_index_defaults_to_h3() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
    seed_places(&rt);

    // Generic spatial request — no explicit backend named.
    rt.execute_query("CREATE INDEX idx_loc ON places (loc) USING SPATIAL")
        .unwrap();

    // It resolves to the H3 disk index.
    let (kind, entries) = show_index(&rt, "places", "idx_loc")
        .expect("generic spatial index must appear in red.show_indexes");
    assert_eq!(
        kind, "H3",
        "a bare/generic spatial index must default to H3"
    );
    assert_eq!(
        entries, 3,
        "the H3 default must build over all existing rows"
    );

    assert!(
        !show_index_kinds(&rt).iter().any(|kind| kind == "RTREE"),
        "the default spatial index must not advertise the retired RTREE method"
    );

    // SEARCH SPATIAL works unchanged against the defaulted index: a radius
    // centred on Paris finds the Paris row (an exact 0-km hit). `entity_id`
    // is the engine's internal id, so we assert on the zero distance of the
    // centre point rather than the user `id` column.
    let hits = spatial_rows(
        &rt,
        "SEARCH SPATIAL RADIUS 48.8566 2.3522 5.0 COLLECTION places COLUMN loc",
    );
    assert!(
        !hits.is_empty(),
        "SEARCH SPATIAL must return hits through the defaulted H3 index"
    );
    assert!(
        hits.iter().any(|(_, dist)| *dist == 0.0_f64.to_bits()),
        "SEARCH SPATIAL must find the Paris centre point (0 km) via the H3 default"
    );
}

#[test]
fn explicit_rtree_is_rejected_with_didactic_message() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
    seed_places(&rt);

    let err = rt
        .execute_query("CREATE INDEX idx_r ON places (loc) USING RTREE")
        .expect_err("USING RTREE must be rejected");
    let msg = err.to_string();
    assert!(msg.contains("USING RTREE was removed"), "{msg}");
    assert!(msg.contains("Use USING H3"), "{msg}");
    assert!(
        msg.contains("CREATE INDEX idx_loc ON events (gpsLocation) USING H3"),
        "{msg}"
    );
    assert!(
        show_index(&rt, "places", "idx_r").is_none(),
        "rejected RTREE DDL must not register a catalog entry"
    );
}

#[test]
fn h3_radius_uses_disk_btree_not_rtree() {
    // The H3 radius path must run off the sorted disk B-tree cell index and
    // never surface the retired in-RAM R-tree for the column.
    let rt = seed_geo_corpus("places");
    rt.execute_query("CREATE INDEX idx ON places (loc) USING H3")
        .unwrap();
    let _ = rt
        .execute_query("SEARCH SPATIAL RADIUS 48.8566 2.3522 5.0 COLLECTION places COLUMN loc")
        .unwrap();
    assert!(
        !show_index_kinds(&rt).iter().any(|kind| kind == "RTREE"),
        "an H3 radius query must not create or advertise a retired RTREE index"
    );
}

fn spatial_hit_keys(rt: &RedDBRuntime, collection: &str, query: &str) -> HashSet<String> {
    let res = rt.execute_query(query).expect("spatial query must execute");
    let store = rt.db().store();
    res.result
        .records
        .iter()
        .map(|r| {
            let id = match r.get("entity_id") {
                Some(Value::UnsignedInteger(n)) => EntityId::new(*n),
                other => panic!("missing entity_id: {other:?}"),
            };
            let entity = store
                .get(collection, id)
                .unwrap_or_else(|| panic!("spatial hit entity {id:?} must exist"));
            stable_spatial_key(&entity)
        })
        .collect()
}

fn stable_spatial_key(entity: &UnifiedEntity) -> String {
    match &entity.data {
        // These queries run against two independent databases. Index
        // metadata can consume physical IDs in only one of the two.
        EntityData::Row(row) => row
            .get_field("id")
            .or_else(|| row.get_field("name"))
            .map(stable_value_key)
            .expect("spatial row has an id or name"),
        EntityData::Node(node) => node
            .properties
            .get("name")
            .map(stable_value_key)
            .unwrap_or_else(|| format!("node:{}", entity.id.raw())),
        EntityData::TimeSeries(ts) => ts
            .fields
            .get("name")
            .map(stable_value_key)
            .unwrap_or_else(|| format!("timeseries:{}", entity.id.raw())),
        _ => format!("entity:{}", entity.id.raw()),
    }
}

fn stable_value_key(value: &Value) -> String {
    match value {
        Value::Integer(n) => n.to_string(),
        Value::UnsignedInteger(n) => n.to_string(),
        Value::Text(text) => text.to_string(),
        other => format!("{other:?}"),
    }
}

fn assert_subset(full_scan: &HashSet<String>, indexed: &HashSet<String>, label: &str) {
    assert!(
        full_scan.is_subset(indexed),
        "{label}: full-scan hits {full_scan:?} must be a subset of indexed-route hits {indexed:?}"
    );
}

#[test]
fn graph_node_h3_index_is_maintained_after_public_insert_update_delete() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
    rt.execute_query("CREATE GRAPH places").unwrap();
    rt.execute_query("CREATE INDEX idx_node_loc ON places (loc) USING H3")
        .unwrap();

    rt.execute_query(
        "INSERT INTO places NODE (label, node_type, name, loc) \
         VALUES ('city', 'city', 'paris', {lat: 48.8566, lon: 2.3522})",
    )
    .unwrap();
    assert!(
        spatial_hit_keys(
            &rt,
            "places",
            "SEARCH SPATIAL RADIUS 48.8566 2.3522 0.1 COLLECTION places COLUMN loc"
        )
        .contains("paris"),
        "single-row INSERT NODE after CREATE INDEX must be searchable through H3"
    );

    rt.execute_query(
        "INSERT INTO places NODE (label, node_type, name, loc) VALUES \
         ('city', 'city', 'rome', {lat: 41.9028, lon: 12.4964}), \
         ('city', 'city', 'singapore', {lat: 1.3521, lon: 103.8198})",
    )
    .unwrap();
    assert!(
        spatial_hit_keys(
            &rt,
            "places",
            "SEARCH SPATIAL RADIUS 41.9028 12.4964 0.1 COLLECTION places COLUMN loc"
        )
        .contains("rome"),
        "multi-row INSERT NODE after CREATE INDEX must be searchable through H3"
    );

    rt.execute_query(
        "UPDATE places NODES SET loc = {lat: 35.6895, lon: 139.6917} WHERE name = 'rome'",
    )
    .unwrap();
    let old_rome = spatial_hit_keys(
        &rt,
        "places",
        "SEARCH SPATIAL RADIUS 41.9028 12.4964 0.1 COLLECTION places COLUMN loc",
    );
    assert!(
        !old_rome.contains("rome"),
        "UPDATE NODES must remove the old H3 cell"
    );
    assert!(
        spatial_hit_keys(
            &rt,
            "places",
            "SEARCH SPATIAL RADIUS 35.6895 139.6917 0.1 COLLECTION places COLUMN loc"
        )
        .contains("rome"),
        "UPDATE NODES must insert the new H3 cell"
    );

    rt.execute_query("DELETE FROM places WHERE name = 'paris'")
        .unwrap();
    assert!(
        !spatial_hit_keys(
            &rt,
            "places",
            "SEARCH SPATIAL RADIUS 48.8566 2.3522 0.1 COLLECTION places COLUMN loc"
        )
        .contains("paris"),
        "DELETE must remove the node from the H3 index"
    );
}

#[derive(Clone, Copy)]
enum SpatialEntityKind {
    Row,
    Node,
    TimeSeries,
}

#[derive(Clone, Copy)]
enum IndexTiming {
    BeforeData,
    AfterSeedData,
}

fn setup_spatial_collection(rt: &RedDBRuntime, kind: SpatialEntityKind) {
    match kind {
        SpatialEntityKind::Row => rt
            .execute_query("CREATE TABLE spatial_items (id INT, name TEXT, loc GEOPOINT)")
            .unwrap(),
        SpatialEntityKind::Node => rt.execute_query("CREATE GRAPH spatial_items").unwrap(),
        SpatialEntityKind::TimeSeries => rt
            .execute_query("CREATE HYPERTABLE spatial_items TIME_COLUMN ts CHUNK_INTERVAL '1h'")
            .unwrap(),
    };
}

fn create_spatial_index(rt: &RedDBRuntime) {
    rt.execute_query("CREATE INDEX idx_loc ON spatial_items (loc) USING H3")
        .unwrap();
}

fn insert_spatial_item(rt: &RedDBRuntime, kind: SpatialEntityKind, id: i64, name: &str, loc: &str) {
    match kind {
        SpatialEntityKind::Row => rt
            .execute_query(&format!(
                "INSERT INTO spatial_items (id, name, loc) VALUES ({id}, '{name}', '{loc}')"
            ))
            .unwrap(),
        SpatialEntityKind::Node => rt
            .execute_query(&format!(
                "INSERT INTO spatial_items NODE (label, node_type, name, loc) \
                 VALUES ('site', 'site', '{name}', {})",
                geo_json_expr(loc)
            ))
            .unwrap(),
        SpatialEntityKind::TimeSeries => rt
            .execute_query(&format!(
                "INSERT INTO spatial_items (metric, value, tags, ts, name, loc) \
                 VALUES ('position', 1.0, '{{\"asset\":\"{name}\"}}', {id}, '{name}', {})",
                geo_json_expr(loc)
            ))
            .unwrap(),
    };
}

fn update_spatial_item(rt: &RedDBRuntime, kind: SpatialEntityKind, name: &str, loc: &str) {
    match kind {
        SpatialEntityKind::Row => {
            rt.execute_query(&format!(
                "UPDATE spatial_items SET loc = '{loc}' WHERE name = '{name}'"
            ))
            .unwrap();
        }
        SpatialEntityKind::Node => {
            rt.execute_query(&format!(
                "UPDATE spatial_items NODES SET loc = {} WHERE name = '{name}'",
                geo_json_expr(loc)
            ))
            .unwrap();
        }
        SpatialEntityKind::TimeSeries => {}
    };
}

fn geo_json_expr(loc: &str) -> String {
    let (lat, lon) = loc
        .split_once(',')
        .unwrap_or_else(|| panic!("invalid test coordinate: {loc}"));
    format!("{{lat: {lat}, lon: {lon}}}")
}

fn delete_spatial_item(rt: &RedDBRuntime, kind: SpatialEntityKind, name: &str) {
    match kind {
        SpatialEntityKind::Row | SpatialEntityKind::Node => {
            rt.execute_query(&format!("DELETE FROM spatial_items WHERE name = '{name}'"))
                .unwrap();
        }
        SpatialEntityKind::TimeSeries => {}
    }
}

fn apply_spatial_seed(rt: &RedDBRuntime, kind: SpatialEntityKind) {
    insert_spatial_item(rt, kind, 1, "paris", "48.8566,2.3522");
    insert_spatial_item(rt, kind, 2, "louvre", "48.8606,2.3376");
    insert_spatial_item(rt, kind, 3, "rome", "41.9028,12.4964");
}

fn apply_spatial_tail_mutations(rt: &RedDBRuntime, kind: SpatialEntityKind) {
    update_spatial_item(rt, kind, "rome", "35.6895,139.6917");
    delete_spatial_item(rt, kind, "louvre");
    insert_spatial_item(rt, kind, 4, "eiffel", "48.8584,2.2945");
    insert_spatial_item(rt, kind, 5, "singapore", "1.3521,103.8198");
}

fn build_spatial_case(kind: SpatialEntityKind, timing: IndexTiming, indexed: bool) -> RedDBRuntime {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
    setup_spatial_collection(&rt, kind);
    if indexed && matches!(timing, IndexTiming::BeforeData) {
        create_spatial_index(&rt);
    }
    apply_spatial_seed(&rt, kind);
    if indexed && matches!(timing, IndexTiming::AfterSeedData) {
        create_spatial_index(&rt);
    }
    apply_spatial_tail_mutations(&rt, kind);
    rt
}

#[test]
fn h3_index_route_superset_invariant_generated_mutation_sequences() {
    let queries = [
        "SEARCH SPATIAL RADIUS 48.8566 2.3522 5.0 COLLECTION spatial_items COLUMN loc",
        "SEARCH SPATIAL BBOX 48.80 2.25 48.90 2.40 COLLECTION spatial_items COLUMN loc",
        "SEARCH SPATIAL NEAREST 48.8566 2.3522 K 3 COLLECTION spatial_items COLUMN loc",
    ];

    for kind in [
        SpatialEntityKind::Row,
        SpatialEntityKind::Node,
        SpatialEntityKind::TimeSeries,
    ] {
        for timing in [IndexTiming::BeforeData, IndexTiming::AfterSeedData] {
            let full_scan = build_spatial_case(kind, timing, false);
            let indexed = build_spatial_case(kind, timing, true);
            for query in queries {
                let full_scan_keys = spatial_hit_keys(&full_scan, "spatial_items", query);
                let indexed_keys = spatial_hit_keys(&indexed, "spatial_items", query);
                assert_subset(&full_scan_keys, &indexed_keys, query);
            }
        }
    }
}

#[test]
fn retired_rtree_descriptors_are_dropped_on_load() {
    let dir = support::temp_data_dir("e2e-retired-rtree-descriptor");
    let path = dir.join("data.rdb");
    {
        let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).unwrap();
        seed_places(&rt);
        insert_legacy_index_descriptor(&rt, "idx_legacy_spatial", "spatial");
        insert_legacy_index_descriptor(&rt, "idx_legacy_rtree", "rtree");
    }

    let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).unwrap();
    assert!(
        show_index(&rt, "places", "idx_legacy_spatial").is_none(),
        "legacy spatial descriptor must be dropped during load"
    );
    assert!(
        show_index(&rt, "places", "idx_legacy_rtree").is_none(),
        "legacy rtree descriptor must be dropped during load"
    );
    assert!(
        rt.execute_query("SELECT * FROM places")
            .expect("store must open and serve queries after dropping descriptors")
            .result
            .records
            .len()
            == 3
    );
}
