//! H3 spatial index (PRD #1574 slice 2, #1576): disk-paged B-tree H3 cell index,
//! restart rehydration, SEARCH SPATIAL / GEO_DISTANCE / GEO_WITHIN parity, and RTREE retirement.

use std::collections::HashSet;
use std::fmt::Debug;
use std::sync::Arc;

use crate::support::{
    self, exec, float as float_field, in_memory_runtime as rt, text_ref as text_field,
    uint as uint_field,
};
use reddb::storage::{EntityData, EntityId, EntityKind, RowData, UnifiedEntity};
use reddb::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;

const GEO_CORPUS: &[(i64, &str)] = &[
    (1, "48.8566,2.3522"),
    (2, "48.8606,2.3376"),
    (3, "48.8530,2.3499"),
    (4, "48.8738,2.2950"),
    (5, "48.8584,2.2945"),
    (6, "48.8000,2.3000"),
    (7, "49.0000,2.5000"),
    (8, "48.8566,2.3522"),
    (9, "51.5074,-0.1278"),
    (10, "-23.5505,-46.6333"),
];

const GEOFENCE_POLYGON: &str =
    "POLYGON((38.70 -77.20), (38.80 -77.20), (38.80 -77.05), (38.70 -77.05))";
const GEOFENCE_VERB_POLYGON: &str =
    "POLYGON ((38.70 -77.20), (38.80 -77.20), (38.80 -77.05), (38.70 -77.05))";

fn show_index(rt: &RedDBRuntime, table: &str, name: &str) -> Option<(String, u64)> {
    exec(
        rt,
        "SELECT name, table, kind, entries_indexed FROM red.show_indexes",
    )
    .result
    .records
    .iter()
    .find_map(|r| {
        let (Some(Value::Text(rn)), Some(Value::Text(rtab)), Some(Value::Text(kind))) =
            (r.get("name"), r.get("table"), r.get("kind"))
        else {
            return None;
        };
        if rn.as_ref() != name || rtab.as_ref() != table {
            return None;
        }
        let entries = match r.get("entries_indexed") {
            Some(Value::UnsignedInteger(n)) => *n,
            Some(Value::Integer(n)) => *n as u64,
            _ => return None,
        };
        Some((kind.to_string(), entries))
    })
}

fn assert_no_rtree(rt: &RedDBRuntime) {
    let has_rtree = exec(rt, "SELECT kind FROM red.show_indexes")
        .result
        .records
        .iter()
        .any(|r| matches!(r.get("kind"), Some(Value::Text(t)) if t.as_ref() == "RTREE"));
    assert!(!has_rtree, "catalog views must not advertise RTREE");
}

fn assert_h3_index(rt: &RedDBRuntime, table: &str, name: &str, expected: u64) {
    let (kind, entries) =
        show_index(rt, table, name).unwrap_or_else(|| panic!("{table}.{name} missing"));
    assert_eq!((kind.as_str(), entries), ("H3", expected));
}

fn seed_places(rt: &RedDBRuntime) {
    exec(rt, "CREATE TABLE places (id INT, loc GEOPOINT)");
    for (id, loc) in [
        (1, "48.8566,2.3522"),
        (2, "-23.550520,-46.633308"),
        (3, "51.5074,-0.1278"),
    ] {
        exec(
            rt,
            &format!("INSERT INTO places (id, loc) VALUES ({id}, '{loc}')"),
        );
    }
}

fn doc_rt(collection: &str, values_sql: Option<&str>) -> RedDBRuntime {
    let rt = rt();
    exec(&rt, &format!("CREATE DOCUMENT {collection}"));
    if let Some(vals) = values_sql {
        exec(
            &rt,
            &format!("INSERT INTO {collection} DOCUMENT VALUES {vals}"),
        );
    }
    rt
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
                    ("collection".into(), Value::text("places")),
                    ("name".into(), Value::text(name)),
                    ("columns".into(), Value::text("loc")),
                    ("method".into(), Value::text(method)),
                    ("resolution".into(), Value::Integer(0)),
                    ("unique".into(), Value::Boolean(false)),
                    ("dropped".into(), Value::Boolean(false)),
                ]
                .into_iter()
                .collect(),
            )),
            schema: None,
        }),
    );
    store
        .insert_auto("red_index_registry", entity)
        .expect("legacy descriptor insert");
}

fn seed_geo_corpus(table: &str) -> RedDBRuntime {
    let rt = rt();
    exec(&rt, &format!("CREATE TABLE {table} (id INT, loc GEOPOINT)"));
    for (id, loc) in GEO_CORPUS {
        exec(
            &rt,
            &format!("INSERT INTO {table} (id, loc) VALUES ({id}, '{loc}')"),
        );
    }
    rt
}

fn seed_document_geo_corpus(collection: &str) -> RedDBRuntime {
    let rt = doc_rt(collection, None);
    for (id, loc) in GEO_CORPUS {
        let (lat, lon) = loc.split_once(',').expect("coord");
        let gps = if id % 2 == 0 {
            format!(r#"{{"type":"Point","coordinates":[{lon},{lat}]}}"#)
        } else {
            format!(r#"{{"lat":{lat},"lon":{lon}}}"#)
        };
        exec(
            &rt,
            &format!(
                r#"INSERT INTO {collection} DOCUMENT VALUES ({{"id":{id},"gpsLocation":{gps}}})"#
            ),
        );
    }
    rt
}

fn seed_geofence_rows() -> RedDBRuntime {
    let rt = rt();
    exec(&rt, "CREATE TABLE couriers (id INT, loc GEOPOINT)");
    for (id, loc) in [
        (1, "38.75,-77.15"),
        (2, "38.70,-77.20"),
        (3, "38.80,-77.12"),
        (4, "38.74,-77.06"),
        (5, "38.79,-77.19"),
        (6, "38.69,-77.15"),
        (7, "38.75,-77.04"),
        (8, "39.00,-77.15"),
    ] {
        exec(
            &rt,
            &format!("INSERT INTO couriers (id, loc) VALUES ({id}, '{loc}')"),
        );
    }
    rt
}

fn seed_courier_fleet() -> RedDBRuntime {
    let rt = rt();
    exec(
        &rt,
        "CREATE TABLE couriers (id INT, name TEXT, status TEXT, shift TEXT, loc GEOPOINT)",
    );
    for (id, name, status, shift, loc) in [
        (1, "ada", "available", "night", "38.75,-77.15"),
        (2, "bo", "available", "night", "38.79,-77.19"),
        (3, "cy", "busy", "night", "38.75,-77.10"),
        (4, "di", "available", "day", "38.75,-77.10"),
        (5, "eve", "available", "night", "38.69,-77.15"),
        (6, "fen", "available", "night", "39.00,-77.15"),
        (7, "gus", "available", "night", "38.70,-77.20"),
    ] {
        exec(&rt, &format!("INSERT INTO couriers (id, name, status, shift, loc) VALUES ({id}, '{name}', '{status}', '{shift}', '{loc}')"));
    }
    rt
}

fn seed_courier_documents() -> RedDBRuntime {
    doc_rt(
        "couriers",
        Some(
            r#"({"name":"ada","status":"available","current":{"lat":38.75,"lon":-77.15}}),
           ({"name":"bo","status":"available","current":{"lat":38.79,"lon":-77.19}}),
           ({"name":"cy","status":"busy","current":{"lat":38.75,"lon":-77.10}}),
           ({"name":"eve","status":"available","current":{"lat":38.69,"lon":-77.15}}),
           ({"name":"hal","status":"available","home":{"lat":38.75,"lon":-77.15}})"#,
        ),
    )
}

fn spatial_rows(rt: &RedDBRuntime, query: &str) -> Vec<(u64, u64)> {
    exec(rt, query)
        .result
        .records
        .iter()
        .map(|r| {
            let id = uint_field(r, "entity_id");
            let dist = match r.get("distance_km") {
                Some(Value::Float(f)) => f.to_bits(),
                _ => 0,
            };
            (id, dist)
        })
        .collect()
}

fn spatial_entity_ids(rt: &RedDBRuntime, query: &str) -> Vec<u64> {
    spatial_rows(rt, query)
        .into_iter()
        .map(|(id, _)| id)
        .collect()
}

fn geo_distance_select_signature(rt: &RedDBRuntime, query: &str) -> Vec<(i64, u64)> {
    exec(rt, query)
        .result
        .records
        .iter()
        .map(|r| {
            let id = match r.get("id") {
                Some(Value::Integer(v)) => *v,
                other => panic!("expected id int, got {other:?}"),
            };
            (id, float_field(r, "dist").to_bits())
        })
        .collect()
}

fn explain_ops(rt: &RedDBRuntime, query: &str) -> Vec<String> {
    exec(rt, query)
        .result
        .records
        .iter()
        .filter_map(|r| match r.get("op") {
            Some(Value::Text(op)) => Some(op.to_string()),
            _ => None,
        })
        .collect()
}

fn result_message(res: &reddb::runtime::RuntimeQueryResult) -> String {
    text_field(res.result.records.first().expect("message row"), "message").to_string()
}

fn int_ids(rt: &RedDBRuntime, query: &str) -> Vec<i64> {
    exec(rt, query)
        .result
        .records
        .iter()
        .map(|r| match r.get("id") {
            Some(Value::Integer(v)) => *v,
            other => panic!("expected id int, got {other:?}"),
        })
        .collect()
}

fn names(rt: &RedDBRuntime, query: &str) -> Vec<String> {
    exec(rt, query)
        .result
        .records
        .iter()
        .map(|r| text_field(r, "name").to_string())
        .collect()
}

fn u64_pairs(rt: &RedDBRuntime, query: &str, a: &str, b: &str) -> Vec<(u64, u64)> {
    exec(rt, query)
        .result
        .records
        .iter()
        .map(|r| (uint_field(r, a), uint_field(r, b)))
        .collect()
}

fn assert_parity<T: PartialEq + Debug>(
    rt: &RedDBRuntime,
    create_index: &str,
    queries: &[String],
    run: impl Fn(&RedDBRuntime, &str) -> T,
) {
    let baseline: Vec<T> = queries.iter().map(|q| run(rt, q)).collect();
    exec(rt, create_index);
    for (q, expected) in queries.iter().zip(&baseline) {
        assert_eq!(
            &run(rt, q),
            expected,
            "H3 index diverged from scan for: {q}"
        );
    }
}

fn spatial_hit_keys(rt: &RedDBRuntime, collection: &str, query: &str) -> HashSet<String> {
    let store = rt.db().store();
    exec(rt, query)
        .result
        .records
        .iter()
        .map(|r| {
            let id = EntityId::new(uint_field(r, "entity_id"));
            let entity = store
                .get(collection, id)
                .unwrap_or_else(|| panic!("entity {id:?} missing"));
            stable_spatial_key(&entity)
        })
        .collect()
}

fn stable_value_key(value: &Value) -> String {
    match value {
        Value::Integer(n) => n.to_string(),
        Value::UnsignedInteger(n) => n.to_string(),
        Value::Text(t) => t.to_string(),
        other => format!("{other:?}"),
    }
}

fn stable_spatial_key(entity: &UnifiedEntity) -> String {
    match &entity.data {
        EntityData::Row(row) => {
            if let Some(named) = &row.named {
                return named
                    .get("id")
                    .or_else(|| named.get("name"))
                    .map(stable_value_key)
                    .unwrap_or_else(|| format!("row:{}", entity.id.raw()));
            }
            if let Some(schema) = &row.schema {
                if let Some(pos) = schema.iter().position(|n| n == "id") {
                    return stable_value_key(&row.columns[pos]);
                }
            }
            format!("row:{}", entity.id.raw())
        }
        EntityData::Node(n) => n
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

#[test]
fn h3_index_builds_and_surfaces_in_introspection() {
    let rt = rt();
    seed_places(&rt);
    exec(&rt, "CREATE INDEX idx_loc ON places (loc) USING H3");
    assert_h3_index(&rt, "places", "idx_loc", 3);
    assert_no_rtree(&rt);
}

#[test]
fn h3_index_accepts_explicit_resolution() {
    let rt = rt();
    seed_places(&rt);
    exec(&rt, "CREATE INDEX idx_loc12 ON places (loc) USING H3 (12)");
    assert_h3_index(&rt, "places", "idx_loc12", 3);
}

#[test]
fn h3_index_write_path_is_single_btree_key_update() {
    let rt = rt();
    seed_places(&rt);
    exec(&rt, "CREATE INDEX idx_loc ON places (loc) USING H3");
    exec(
        &rt,
        "INSERT INTO places (id, loc) VALUES (4, '40.7128,-74.0060')",
    );
    assert_h3_index(&rt, "places", "idx_loc", 4);
    exec(
        &rt,
        "UPDATE places SET loc = '35.6895,139.6917' WHERE id = 1",
    );
    assert_h3_index(&rt, "places", "idx_loc", 4);
    assert_no_rtree(&rt);
}

#[test]
fn h3_index_survives_restart_rebuilt_from_catalog() {
    let dir = support::temp_data_dir("e2e-h3-index-replay");
    let path = dir.join("data.rdb");
    {
        let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).expect("open");
        seed_places(&rt);
        exec(&rt, "CREATE INDEX idx_loc ON places (loc) USING H3 (10)");
        assert_h3_index(&rt, "places", "idx_loc", 3);
    }
    let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).expect("reopen");
    assert_eq!(exec(&rt, "SELECT * FROM places").result.records.len(), 3);
    assert_h3_index(&rt, "places", "idx_loc", 3);
    assert_no_rtree(&rt);
}

#[test]
fn spatial_full_scan_reads_document_body_column() {
    let rt = doc_rt(
        "events",
        Some(r#"({"gpsLocation":{"lat":38.76,"lon":-77.15}})"#),
    );
    let radius = spatial_rows(
        &rt,
        "SEARCH SPATIAL RADIUS 38.76 -77.15 10.0 COLLECTION events COLUMN gpsLocation",
    );
    assert_eq!((radius.len(), radius[0].1), (1, 0.0_f64.to_bits()));
    assert_eq!(
        spatial_rows(
            &rt,
            "SEARCH SPATIAL BBOX 38.75 -77.16 38.77 -77.14 COLLECTION events COLUMN gpsLocation"
        )
        .len(),
        1
    );
    let nearest = spatial_rows(
        &rt,
        "SEARCH SPATIAL NEAREST 38.76 -77.15 K 5 COLLECTION events COLUMN gpsLocation",
    );
    assert_eq!((nearest.len(), nearest[0].1), (1, 0.0_f64.to_bits()));
}

#[test]
fn spatial_reads_document_body_with_the_reported_literals() {
    let rt = doc_rt(
        "events",
        Some(r#"({"gpsLocation":{"lat":38.76000000,"lon":-77.15000000}})"#),
    );
    let radius = spatial_rows(
        &rt,
        "SEARCH SPATIAL RADIUS 38.76000000 -77.15000000 10.0 COLLECTION events COLUMN gpsLocation",
    );
    assert_eq!((radius.len(), radius[0].1), (1, 0.0_f64.to_bits()));
}

#[test]
fn h3_cell_projects_and_groups_row_geopoints() {
    let rt = rt();
    exec(
        &rt,
        "CREATE TABLE events (id INT, gpsLocation GEOPOINT, event_kind TEXT)",
    );
    exec(
        &rt,
        "INSERT INTO events (id, gpsLocation, event_kind) VALUES \
        (1, '38.760000,-77.150000', 'seen'), (2, '38.760100,-77.150100', 'seen'), \
        (3, '40.712800,-74.006000', 'seen'), (4, NULL, 'seen')",
    );
    let dc = reddb::geo::h3::lat_lng_to_cell(38.76, -77.15, 7);
    let ny = reddb::geo::h3::lat_lng_to_cell(40.7128, -74.006, 7);
    let projected = exec(
        &rt,
        "SELECT H3_CELL(gpsLocation, 7) AS cell FROM events WHERE id = 1",
    );
    assert_eq!(
        (
            projected.result.records.len(),
            uint_field(&projected.result.records[0], "cell")
        ),
        (1, dc)
    );
    assert_eq!(
        u64_pairs(&rt, "SELECT H3_CELL(gpsLocation, 7) AS cell, COUNT(*) AS events FROM events GROUP BY cell ORDER BY events DESC LIMIT 50", "cell", "events"),
        vec![(dc, 2), (ny, 1)]
    );
}

#[test]
fn h3_cell_groups_document_body_and_dotted_path_values() {
    let rt = doc_rt(
        "events",
        Some(
            r#"({"id":1,"gpsLocation":{"lat":38.76,"lon":-77.15},"location":{"gps":{"lat":38.76,"lon":-77.15}}}),
           ({"id":2,"gpsLocation":{"lat":38.7601,"lon":-77.1501},"location":{"gps":{"lat":38.7601,"lon":-77.1501}}}),
           ({"id":3,"gpsLocation":{"lat":40.7128,"lon":-74.0060},"location":{"gps":{"lat":40.7128,"lon":-74.0060}}}),
           ({"id":4,"gpsLocation":"not-geo","location":{"gps":"not-geo"}}),
           ({"id":5})"#,
        ),
    );
    let dc = reddb::geo::h3::lat_lng_to_cell(38.76, -77.15, 7);
    let ny = reddb::geo::h3::lat_lng_to_cell(40.7128, -74.006, 7);
    let bare = u64_pairs(&rt, "SELECT H3_CELL(gpsLocation, 7) AS cell, COUNT(*) AS events FROM events GROUP BY cell ORDER BY events DESC LIMIT 50", "cell", "events");
    let dotted = u64_pairs(&rt, "SELECT H3_CELL(body.location.gps, 7) AS cell, COUNT(*) AS events FROM events GROUP BY cell ORDER BY events DESC LIMIT 50", "cell", "events");
    assert_eq!(bare, vec![(dc, 2), (ny, 1)]);
    assert_eq!(dotted, bare);
}

#[test]
fn h3_parent_rolls_child_cells_up_to_documented_parent() {
    let rt = rt();
    exec(&rt, "CREATE TABLE events (id INT, gpsLocation GEOPOINT)");
    exec(
        &rt,
        "INSERT INTO events (id, gpsLocation) VALUES \
        (1, '38.760000,-77.150000'), (2, '38.760100,-77.150100'), \
        (3, '38.761000,-77.151000'), (4, '40.712800,-74.006000')",
    );
    let dc = reddb::geo::h3::cell_to_parent(reddb::geo::h3::lat_lng_to_cell(38.76, -77.15, 9), 4);
    let ny =
        reddb::geo::h3::cell_to_parent(reddb::geo::h3::lat_lng_to_cell(40.7128, -74.006, 9), 4);
    assert_eq!(
        u64_pairs(&rt, "SELECT H3_PARENT(H3_CELL(gpsLocation, 9), 4) AS region, COUNT(*) AS events FROM events GROUP BY region ORDER BY events DESC", "region", "events"),
        vec![(dc, 3), (ny, 1)]
    );
    let fine_total: u64 = u64_pairs(&rt, "SELECT H3_CELL(gpsLocation, 9) AS cell, COUNT(*) AS events FROM events GROUP BY cell ORDER BY events DESC", "cell", "events")
        .into_iter()
        .filter(|(c, _)| reddb::geo::h3::cell_to_parent(*c, 4) == dc)
        .map(|(_, n)| n)
        .sum();
    assert_eq!(fine_total, 3);
}

#[test]
fn h3_cell_and_parent_reject_invalid_resolutions() {
    let rt = rt();
    exec(&rt, "CREATE TABLE events (id INT, gpsLocation GEOPOINT)");
    exec(
        &rt,
        "INSERT INTO events (id, gpsLocation) VALUES (1, '38.76,-77.15')",
    );
    for q in [
        "SELECT H3_CELL(gpsLocation, -1) AS cell, COUNT(*) AS events FROM events GROUP BY cell",
        "SELECT H3_PARENT(H3_CELL(gpsLocation, 9), 16) AS region, COUNT(*) AS events FROM events GROUP BY region",
    ] {
        let msg = rt.execute_query(q).expect_err(q).to_string();
        assert!(msg.contains("H3 resolution") && msg.contains("0..=15"), "{msg}");
    }
}

#[test]
fn geo_distance_predicate_projects_and_orders_row_geopoint() {
    let rt = rt();
    exec(
        &rt,
        "CREATE TABLE events (id INT, name TEXT, event_kind TEXT, gpsLocation GEOPOINT)",
    );
    exec(&rt, "INSERT INTO events (id, name, event_kind, gpsLocation) VALUES \
        (1, 'centre', 'signup', '38.760000,-77.150000'), (2, 'near', 'signup', '38.770000,-77.150000'), \
        (3, 'wrong-kind', 'purchase', '38.760000,-77.150000'), (4, 'far', 'signup', '39.200000,-77.150000'), \
        (5, 'missing', 'signup', NULL)");
    let res = exec(&rt, "SELECT name, GEO_DISTANCE(gpsLocation, 38.76, -77.15) AS dist FROM events \
        WHERE GEO_DISTANCE(gpsLocation, 38.76, -77.15) < 10.0 AND event_kind = 'signup' ORDER BY dist LIMIT 2");
    assert_eq!(res.result.records.len(), 2);
    assert_eq!(
        (
            text_field(&res.result.records[0], "name"),
            float_field(&res.result.records[0], "dist")
        ),
        ("centre", 0.0)
    );
    assert_eq!(text_field(&res.result.records[1], "name"), "near");
    assert!((float_field(&res.result.records[1], "dist") - 1.111_949_266).abs() < 0.000_001);
}

#[test]
fn h3_accelerates_geo_distance_row_predicate_with_parity_and_explain() {
    let queries = vec![
        "SELECT id, GEO_DISTANCE(loc, 48.8566, 2.3522) AS dist FROM places WHERE GEO_DISTANCE(loc, 48.8566, 2.3522) < 5.0 ORDER BY dist LIMIT 4".to_string(),
        "SELECT id, GEO_DISTANCE(loc, 48.8566, 2.3522) AS dist FROM places WHERE GEO_DISTANCE(loc, 48.8566, 2.3522) < 20001.0 ORDER BY id LIMIT 10".to_string(),
    ];
    let rt = seed_geo_corpus("places");
    assert_parity(
        &rt,
        "CREATE INDEX idx_loc ON places (loc) USING H3",
        &queries,
        geo_distance_select_signature,
    );

    let explain_sql =
        "EXPLAIN SELECT id FROM places WHERE GEO_DISTANCE(loc, 48.8566, 2.3522) < 5.0";
    let baseline = seed_geo_corpus("places");
    assert!(explain_ops(&baseline, explain_sql)
        .iter()
        .all(|op| op != "geo_h3_index_seek"));
    let indexed = seed_geo_corpus("places");
    exec(&indexed, "CREATE INDEX idx_loc ON places (loc) USING H3");
    assert!(explain_ops(&indexed, explain_sql)
        .iter()
        .any(|op| op == "geo_h3_index_seek"));
}

#[test]
fn geo_distance_predicate_resolves_document_body_and_dotted_path() {
    let rt = doc_rt(
        "doc_events",
        Some(
            r#"({"name":"centre","category":"signup","gpsLocation":{"lat":38.76,"lon":-77.15},"location":{"gps":{"lat":38.76,"lon":-77.15}}}),
           ({"name":"near","category":"signup","gpsLocation":{"lat":38.77,"lon":-77.15},"location":{"gps":{"lat":38.77,"lon":-77.15}}}),
           ({"name":"wrong-category","category":"purchase","gpsLocation":{"lat":38.76,"lon":-77.15},"location":{"gps":{"lat":38.76,"lon":-77.15}}}),
           ({"name":"far","category":"signup","gpsLocation":{"lat":39.20,"lon":-77.15},"location":{"gps":{"lat":39.20,"lon":-77.15}}}),
           ({"name":"missing","category":"signup"}),
           ({"name":"not-geo","category":"signup","gpsLocation":"not-geo","location":{"gps":"not-geo"}})"#,
        ),
    );
    let bare = exec(&rt, "SELECT name, GEO_DISTANCE(gpsLocation, 38.76, -77.15) AS dist FROM doc_events \
        WHERE GEO_DISTANCE(gpsLocation, 38.76, -77.15) < 10.0 AND category = 'signup' ORDER BY dist LIMIT 2");
    assert_eq!(bare.result.records.len(), 2);
    assert_eq!(
        (
            text_field(&bare.result.records[0], "name"),
            text_field(&bare.result.records[1], "name")
        ),
        ("centre", "near")
    );

    let dotted = exec(&rt, "SELECT name, GEO_DISTANCE(body.location.gps, 38.76, -77.15) AS dist FROM doc_events \
        WHERE (GEO_DISTANCE(body.location.gps, 38.76, -77.15) = 0.0 OR GEO_DISTANCE(body.location.gps, 38.76, -77.15) < 2.0) \
        AND category = 'signup' ORDER BY dist LIMIT 2");
    assert_eq!(dotted.result.records.len(), 2);
    assert_eq!(
        (
            text_field(&dotted.result.records[0], "name"),
            float_field(&dotted.result.records[0], "dist")
        ),
        ("centre", 0.0)
    );
    assert_eq!(text_field(&dotted.result.records[1], "name"), "near");
    assert!((float_field(&dotted.result.records[1], "dist") - 1.111_949_266).abs() < 0.000_001);
}

#[test]
fn h3_accelerates_geo_distance_document_predicate_with_parity() {
    let q = vec![
        "SELECT id, GEO_DISTANCE(gpsLocation, 48.8566, 2.3522) AS dist FROM events \
        WHERE GEO_DISTANCE(gpsLocation, 48.8566, 2.3522) < 5.0 ORDER BY dist LIMIT 4"
            .to_string(),
    ];
    assert_parity(
        &seed_document_geo_corpus("events"),
        "CREATE INDEX idx_loc ON events (gpsLocation) USING H3",
        &q,
        geo_distance_select_signature,
    );
}

#[test]
fn spatial_full_scan_document_column_discriminates_geo_fields() {
    let rt = doc_rt(
        "couriers",
        Some(r#"({"home":{"lat":38.7,"lon":-77.1},"current":{"lat":40.7,"lon":-74.0}})"#),
    );
    assert_eq!(
        spatial_rows(
            &rt,
            "SEARCH SPATIAL RADIUS 40.7 -74.0 1.0 COLLECTION couriers COLUMN current"
        )
        .len(),
        1
    );
    assert!(spatial_rows(
        &rt,
        "SEARCH SPATIAL RADIUS 40.7 -74.0 1.0 COLLECTION couriers COLUMN home"
    )
    .is_empty());
}

#[test]
fn spatial_full_scan_document_column_resolves_dotted_path() {
    let rt = doc_rt(
        "events",
        Some(r#"({"location":{"gps":{"lat":38.76,"lon":-77.15}}})"#),
    );
    let nearest = spatial_rows(
        &rt,
        "SEARCH SPATIAL NEAREST 38.76 -77.15 K 5 COLLECTION events COLUMN location.gps",
    );
    assert_eq!((nearest.len(), nearest[0].1), (1, 0.0_f64.to_bits()));
}

#[test]
fn spatial_full_scan_skips_non_geo_named_document_values() {
    let rt = doc_rt(
        "events",
        Some(
            r#"({"gpsLocation":"not-geo","fallback":{"lat":38.76,"lon":-77.15}}),
           ({"fallback":{"lat":38.76,"lon":-77.15}}),
           ({"gpsLocation":{"type":"Polygon","coordinates":[[[-77.15,38.76]]]}}),
           ({"gpsLocation":{"type":"Point","coordinates":[-77.15]}})"#,
        ),
    );
    assert!(spatial_rows(
        &rt,
        "SEARCH SPATIAL RADIUS 38.76 -77.15 10.0 COLLECTION events COLUMN gpsLocation"
    )
    .is_empty());
}

#[test]
fn spatial_full_scan_document_column_accepts_geojson_point_lon_lat_order() {
    let rt = doc_rt(
        "events",
        Some(
            r#"({"name":"dc","gpsLocation":{"type":"Point","coordinates":[-77.15,38.76]}}),
           ({"name":"antarctic-mirror","gpsLocation":{"type":"Point","coordinates":[38.76,-77.15]}})"#,
        ),
    );
    let dc = spatial_rows(
        &rt,
        "SEARCH SPATIAL RADIUS 38.76 -77.15 10.0 COLLECTION events COLUMN gpsLocation",
    );
    let swapped = spatial_rows(
        &rt,
        "SEARCH SPATIAL RADIUS -77.15 38.76 10.0 COLLECTION events COLUMN gpsLocation",
    );
    assert_eq!((dc.len(), swapped.len()), (1, 1));
    assert!(dc[0].0 < swapped[0].0);
}

#[test]
fn h3_create_index_reports_existing_geo_coverage() {
    let rt = doc_rt(
        "events",
        Some(r#"({"gpsLocation":{"lat":38.76,"lon":-77.15}})"#),
    );
    let res = exec(&rt, "CREATE INDEX idx_loc ON events (gpsLocation) USING H3");
    assert_eq!(
        result_message(&res),
        "index 'idx_loc' created on 'events' (gpsLocation) using H3 (1 of 1 entities indexed)"
    );
}

#[test]
fn h3_create_index_reports_zero_coverage_shape_hint_for_non_empty_collection() {
    let rt = doc_rt(
        "events",
        Some(
            r#"({"gpsLocation":"not-geo"}), ({"name":"missing"}),
           ({"gpsLocation":{"type":"LineString","coordinates":[[-77.15,38.76],[-77.2,38.8]]}})"#,
        ),
    );
    let res = exec(&rt, "CREATE INDEX idx_loc ON events (gpsLocation) USING H3");
    assert_eq!(
        result_message(&res),
        "index 'idx_loc' created on 'events' (gpsLocation) using H3 (0 of 3 entities indexed — no indexable geo value in 'gpsLocation'; expected GEO_POINT, {lat, lon} object, or GeoJSON Point)"
    );
}

#[test]
fn h3_create_index_reports_plain_zero_for_empty_collection() {
    let rt = doc_rt("events", None);
    let res = exec(&rt, "CREATE INDEX idx_loc ON events (gpsLocation) USING H3");
    assert_eq!(
        result_message(&res),
        "index 'idx_loc' created on 'events' (gpsLocation) using H3 (0 of 0 entities indexed)"
    );
}

#[test]
fn spatial_search_reports_zero_geo_notice_only_for_shape_mismatch() {
    let notice = Some("no entity in 'events' has an indexable geo value in column 'gpsLocation' (expected GEO_POINT, {lat, lon} object, or GeoJSON Point).");
    let q = "SEARCH SPATIAL RADIUS 38.76 -77.15 10.0 COLLECTION events COLUMN gpsLocation";
    let rt = doc_rt(
        "events",
        Some(
            r#"({"gpsLocation":"not-geo"}), ({"name":"missing"}),
           ({"gpsLocation":{"type":"LineString","coordinates":[[-77.15,38.76],[-77.2,38.8]]}})"#,
        ),
    );
    let r1 = exec(&rt, q);
    assert!(r1.result.records.is_empty() && r1.notice.as_deref() == notice);
    exec(&rt, "CREATE INDEX idx_loc ON events (gpsLocation) USING H3");
    let r2 = exec(&rt, q);
    assert!(r2.result.records.is_empty() && r2.notice.as_deref() == notice);

    let empty = doc_rt("events", None);
    let r3 = exec(&empty, q);
    assert!(r3.result.records.is_empty() && r3.notice.is_none());

    let miss = doc_rt(
        "events",
        Some(r#"({"gpsLocation":{"lat":40.7,"lon":-74.0}})"#),
    );
    let r4 = exec(
        &miss,
        "SEARCH SPATIAL RADIUS 38.76 -77.15 1.0 COLLECTION events COLUMN gpsLocation",
    );
    assert!(r4.result.records.is_empty() && r4.notice.is_none());
}

#[test]
fn spatial_row_named_column_wins_and_missing_column_uses_legacy_fallback() {
    let rt = rt();
    exec(
        &rt,
        "CREATE TABLE vehicles (id INT, home GEOPOINT, live_loc GEOPOINT)",
    );
    exec(
        &rt,
        "INSERT INTO vehicles (id, home, live_loc) VALUES (1, '38.76,-77.15', '40.7,-74.0')",
    );
    assert_eq!(
        spatial_rows(
            &rt,
            "SEARCH SPATIAL RADIUS 38.76 -77.15 1.0 COLLECTION vehicles COLUMN home"
        )
        .len(),
        1
    );
    assert!(spatial_rows(
        &rt,
        "SEARCH SPATIAL RADIUS 38.76 -77.15 1.0 COLLECTION vehicles COLUMN live_loc"
    )
    .is_empty());

    exec(&rt, "CREATE TABLE fallback_places (id INT, loc GEOPOINT)");
    exec(
        &rt,
        "INSERT INTO fallback_places (id, loc) VALUES (1, '38.76,-77.15')",
    );
    assert_eq!(
        spatial_rows(
            &rt,
            "SEARCH SPATIAL RADIUS 38.76 -77.15 1.0 COLLECTION fallback_places COLUMN missing_geo"
        )
        .len(),
        1
    );
}

#[test]
fn h3_document_body_repro_backfills_existing_documents() {
    let rt = doc_rt(
        "events",
        Some(r#"({"gpsLocation":{"type":"Point","coordinates":[-77.15,38.76]}})"#),
    );
    exec(&rt, "CREATE INDEX idx_loc ON events (gpsLocation) USING H3");
    assert_h3_index(&rt, "events", "idx_loc", 1);
    let hits = spatial_rows(
        &rt,
        "SEARCH SPATIAL RADIUS 38.76 -77.15 10.0 COLLECTION events COLUMN gpsLocation",
    );
    assert_eq!((hits.len(), hits[0].1), (1, 0.0_f64.to_bits()));
}

#[test]
fn h3_document_body_indexes_live_inserts() {
    let rt = doc_rt("events", None);
    exec(&rt, "CREATE INDEX idx_loc ON events (gpsLocation) USING H3");
    exec(
        &rt,
        r#"INSERT INTO events DOCUMENT VALUES ({"gpsLocation":{"type":"Point","coordinates":[-77.15,38.76]}})"#,
    );
    assert_h3_index(&rt, "events", "idx_loc", 1);
    let hits = spatial_rows(
        &rt,
        "SEARCH SPATIAL RADIUS 38.76 -77.15 10.0 COLLECTION events COLUMN gpsLocation",
    );
    assert_eq!((hits.len(), hits[0].1), (1, 0.0_f64.to_bits()));
}

#[test]
fn h3_document_geojson_point_lon_lat_order_is_adversarial() {
    let rt = doc_rt("events", None);
    exec(&rt, "CREATE INDEX idx_loc ON events (gpsLocation) USING H3");
    exec(
        &rt,
        r#"INSERT INTO events DOCUMENT VALUES ({"name":"dc","gpsLocation":{"type":"Point","coordinates":[-77.15,38.76]}})"#,
    );
    assert_eq!(
        spatial_rows(
            &rt,
            "SEARCH SPATIAL RADIUS 38.76 -77.15 10.0 COLLECTION events COLUMN gpsLocation"
        )
        .len(),
        1
    );
    assert!(spatial_rows(
        &rt,
        "SEARCH SPATIAL RADIUS -77.15 38.76 10.0 COLLECTION events COLUMN gpsLocation"
    )
    .is_empty());
}

#[test]
fn h3_document_body_update_delete_and_missing_value_lifecycle() {
    let rt = doc_rt(
        "events",
        Some(
            r#"({"name":"moving","gpsLocation":{"lat":38.76,"lon":-77.15}}),
           ({"name":"missing"}),
           ({"name":"bad","gpsLocation":"not-geo"})"#,
        ),
    );
    exec(&rt, "CREATE INDEX idx_loc ON events (gpsLocation) USING H3");
    assert_h3_index(&rt, "events", "idx_loc", 1);

    let q_dc = "SEARCH SPATIAL RADIUS 38.76 -77.15 1.0 COLLECTION events COLUMN gpsLocation";
    let q_ny = "SEARCH SPATIAL RADIUS 40.7 -74.0 1.0 COLLECTION events COLUMN gpsLocation";
    exec(
        &rt,
        r#"UPDATE events SET gpsLocation = JSON_PARSE('{"lat":40.7,"lon":-74.0}') WHERE name = 'moving'"#,
    );
    assert!(spatial_rows(&rt, q_dc).is_empty());
    assert_eq!(spatial_rows(&rt, q_ny).len(), 1);

    exec(
        &rt,
        r#"UPDATE events SET gpsLocation = JSON_PARSE('{"lat":38.76,"lon":-77.15}') WHERE name = 'missing'"#,
    );
    assert_eq!(spatial_rows(&rt, q_dc).len(), 1);

    exec(&rt, "DELETE FROM events WHERE name = 'moving'");
    assert!(spatial_rows(&rt, q_ny).is_empty());
}

#[test]
fn h3_document_body_dotted_path_backfills_and_searches() {
    let rt = doc_rt(
        "events",
        Some(r#"({"location":{"gps":{"lat":38.76,"lon":-77.15}}})"#),
    );
    exec(
        &rt,
        "CREATE INDEX idx_loc ON events (location.gps) USING H3",
    );
    assert_h3_index(&rt, "events", "idx_loc", 1);
    let hits = spatial_rows(
        &rt,
        "SEARCH SPATIAL RADIUS 38.76 -77.15 1.0 COLLECTION events COLUMN location.gps",
    );
    assert_eq!((hits.len(), hits[0].1), (1, 0.0_f64.to_bits()));
}

#[test]
fn h3_document_radius_parity_with_full_scan() {
    let q: Vec<String> = [
        (48.8566, 2.3522, 0.5),
        (48.8566, 2.3522, 5.0),
        (48.8566, 2.3522, 50.0),
    ]
    .iter()
    .map(|(a, b, r)| {
        format!("SEARCH SPATIAL RADIUS {a} {b} {r} COLLECTION events COLUMN gpsLocation")
    })
    .collect();
    assert_parity(
        &seed_document_geo_corpus("events"),
        "CREATE INDEX idx_loc ON events (gpsLocation) USING H3",
        &q,
        spatial_rows,
    );
}

#[test]
fn h3_document_nearest_parity_with_full_scan() {
    let q: Vec<String> = [
        (48.8566, 2.3522, 1),
        (48.8566, 2.3522, 4),
        (48.8584, 2.2945, 3),
    ]
    .iter()
    .map(|(a, b, k)| {
        format!("SEARCH SPATIAL NEAREST {a} {b} K {k} COLLECTION events COLUMN gpsLocation")
    })
    .collect();
    assert_parity(
        &seed_document_geo_corpus("events"),
        "CREATE INDEX idx_loc ON events (gpsLocation) USING H3 (9)",
        &q,
        spatial_rows,
    );
}

#[test]
fn h3_document_bbox_parity_with_full_scan() {
    let q: Vec<String> = [
        (48.84, 2.33, 48.87, 2.36),
        (48.80, 2.25, 48.90, 2.40),
        (-90.0, -180.0, 90.0, 180.0),
    ]
    .iter()
    .map(|(a, b, c, d)| {
        format!("SEARCH SPATIAL BBOX {a} {b} {c} {d} COLLECTION events COLUMN gpsLocation")
    })
    .collect();
    assert_parity(
        &seed_document_geo_corpus("events"),
        "CREATE INDEX idx_loc ON events (gpsLocation) USING H3",
        &q,
        spatial_rows,
    );
}

#[test]
fn h3_radius_parity_with_full_scan() {
    let q: Vec<String> = [
        (48.8566, 2.3522, 0.5),
        (48.8566, 2.3522, 1.0),
        (48.8566, 2.3522, 5.0),
        (48.8584, 2.2945, 2.0),
        (48.8566, 2.3522, 50.0),
        (48.8566, 2.3522, 500.0),
        (48.8566, 2.3522, 20000.0),
    ]
    .iter()
    .map(|(a, b, r)| format!("SEARCH SPATIAL RADIUS {a} {b} {r} COLLECTION places COLUMN loc"))
    .collect();
    assert_parity(
        &seed_geo_corpus("places"),
        "CREATE INDEX idx ON places (loc) USING H3",
        &q,
        spatial_rows,
    );
}

#[test]
fn h3_nearest_parity_with_full_scan() {
    let q: Vec<String> = [
        (48.8566, 2.3522, 1),
        (48.8566, 2.3522, 4),
        (48.8566, 2.3522, 6),
        (48.8584, 2.2945, 3),
        (48.8566, 2.3522, 50),
    ]
    .iter()
    .map(|(a, b, k)| format!("SEARCH SPATIAL NEAREST {a} {b} K {k} COLLECTION places COLUMN loc"))
    .collect();
    assert_parity(
        &seed_geo_corpus("places"),
        "CREATE INDEX idx ON places (loc) USING H3 (9)",
        &q,
        spatial_rows,
    );
}

#[test]
fn h3_bbox_parity_with_full_scan() {
    let q: Vec<String> = [
        (48.84, 2.33, 48.87, 2.36),
        (48.80, 2.25, 48.90, 2.40),
        (48.00, 2.00, 50.00, 3.00),
        (-90.0, -180.0, 90.0, 180.0),
    ]
    .iter()
    .map(|(a, b, c, d)| format!("SEARCH SPATIAL BBOX {a} {b} {c} {d} COLLECTION places COLUMN loc"))
    .collect();
    assert_parity(
        &seed_geo_corpus("places"),
        "CREATE INDEX idx ON places (loc) USING H3",
        &q,
        spatial_rows,
    );
}

#[test]
fn h3_polygon_parity_with_full_scan_for_adversarial_shapes() {
    let q: Vec<String> = [
        "((38.70 -77.20), (38.80 -77.20), (38.80 -77.05), (38.70 -77.05))",
        "((38.7499 -77.1501), (38.7501 -77.1501), (38.7501 -77.1499), (38.7499 -77.1499))",
        "((38.70 -77.20), (38.80 -77.20), (38.74 -77.12), (38.80 -77.05), (38.70 -77.05))",
        "((-80.0 -80.0), (80.0 -80.0), (80.0 80.0), (-80.0 80.0))",
    ]
    .iter()
    .map(|p| format!("SEARCH SPATIAL WITHIN POLYGON {p} COLLECTION couriers COLUMN loc"))
    .collect();
    assert_parity(
        &seed_geofence_rows(),
        "CREATE INDEX idx ON couriers (loc) USING H3 (15)",
        &q,
        spatial_entity_ids,
    );
}

#[test]
fn spatial_within_polygon_reads_document_body_column_with_and_without_h3() {
    let rt = doc_rt(
        "couriers",
        Some(
            r#"({"current":{"lat":38.75,"lon":-77.15},"name":"inside"}),
           ({"current":{"lat":38.69,"lon":-77.15},"name":"outside"}),
           ({"home":{"lat":38.75,"lon":-77.15},"name":"wrong-field"})"#,
        ),
    );
    let q = "SEARCH SPATIAL WITHIN POLYGON ((38.70 -77.20), (38.80 -77.20), (38.80 -77.05), (38.70 -77.05)) COLLECTION couriers COLUMN current";
    let baseline = spatial_entity_ids(&rt, q);
    assert_eq!(baseline.len(), 1);
    exec(
        &rt,
        "CREATE INDEX idx_current ON couriers (current) USING H3",
    );
    assert_eq!(spatial_entity_ids(&rt, q), baseline);
}

#[test]
fn spatial_within_polygon_rejects_degenerate_and_antimeridian_inputs() {
    let rt = rt();
    exec(&rt, "CREATE TABLE places (id INT, loc GEOPOINT)");
    for (poly, needle) in [
        ("((0 0), (1 1))", "at least 3 vertices"),
        ("((91 0), (0 0), (1 1))", "lat"),
        ("((0 170), (10 -170), (0 -160))", "antimeridian"),
    ] {
        let sql = format!("SEARCH SPATIAL WITHIN POLYGON {poly} COLLECTION places COLUMN loc");
        let msg = rt.execute_query(&sql).expect_err(&sql).to_string();
        assert!(msg.contains(needle), "expected {needle:?}, got {msg:?}");
    }
}

#[test]
fn h3_polygon_cover_is_superset_for_generated_rectangles() {
    let q: Vec<String> = [
        (38.73, -77.18, 38.77, -77.12), (38.69, -77.21, 38.76, -77.14),
        (38.76, -77.18, 38.81, -77.10), (38.70, -77.20, 38.80, -77.05), (38.68, -77.22, 38.82, -77.03),
    ].iter().map(|(a, b, c, d)| {
        format!("SEARCH SPATIAL WITHIN POLYGON (({a} {b}), ({c} {b}), ({c} {d}), ({a} {d})) COLLECTION couriers COLUMN loc")
    }).collect();
    assert_parity(
        &seed_geofence_rows(),
        "CREATE INDEX idx ON couriers (loc) USING H3 (9)",
        &q,
        spatial_entity_ids,
    );
}

#[test]
fn geo_within_predicate_composes_with_filters_projections_and_order_by() {
    let rt = seed_courier_fleet();
    assert_eq!(names(&rt, &format!("SELECT id, name FROM couriers WHERE GEO_WITHIN(loc, {GEOFENCE_POLYGON}) AND status = 'available' AND shift = 'night' ORDER BY name")), ["ada", "bo", "gus"]);
    assert_eq!(names(&rt, &format!("SELECT name FROM couriers WHERE GEO_WITHIN(loc, {GEOFENCE_POLYGON}) ORDER BY name DESC LIMIT 2")), ["gus", "di"]);
    assert_eq!(names(&rt, &format!("SELECT name FROM couriers WHERE NOT GEO_WITHIN(loc, {GEOFENCE_POLYGON}) ORDER BY name")), ["eve", "fen"]);
}

#[test]
fn geo_within_predicate_composes_over_documents_with_keyword_column() {
    let rt = seed_courier_documents();
    let q = format!("SELECT name FROM couriers WHERE GEO_WITHIN(current, {GEOFENCE_POLYGON}) AND status = 'available' ORDER BY name");
    assert_eq!(names(&rt, &q), ["ada", "bo"]);
    exec(
        &rt,
        "CREATE INDEX idx_current ON couriers (current) USING H3",
    );
    assert_eq!(names(&rt, &q), ["ada", "bo"]);
    assert_eq!(
        names(
            &rt,
            &format!("SELECT name FROM couriers WHERE GEO_WITHIN(home, {GEOFENCE_POLYGON})")
        ),
        ["hal"]
    );
}

#[test]
fn geo_within_predicate_indexed_and_scan_routes_are_identical() {
    let q: Vec<String> = [
        "POLYGON((38.70 -77.20), (38.80 -77.20), (38.80 -77.05), (38.70 -77.05))",
        "POLYGON((38.7499 -77.1501), (38.7501 -77.1501), (38.7501 -77.1499), (38.7499 -77.1499))",
        "POLYGON((38.70 -77.20), (38.80 -77.20), (38.74 -77.12), (38.80 -77.05), (38.70 -77.05))",
        "POLYGON((-80.0 -80.0), (80.0 -80.0), (80.0 80.0), (-80.0 80.0))",
    ]
    .iter()
    .map(|p| format!("SELECT id FROM couriers WHERE GEO_WITHIN(loc, {p}) ORDER BY id"))
    .collect();
    assert_parity(
        &seed_geofence_rows(),
        "CREATE INDEX idx ON couriers (loc) USING H3 (15)",
        &q,
        int_ids,
    );
}

#[test]
fn geo_within_predicate_agrees_with_within_polygon_verb() {
    for create_index in [
        None,
        Some("CREATE INDEX idx ON couriers (loc) USING H3 (9)"),
    ] {
        let rt = seed_geofence_rows();
        if let Some(ddl) = create_index {
            exec(&rt, ddl);
        }
        let verb = spatial_hit_keys(
            &rt,
            "couriers",
            &format!(
                "SEARCH SPATIAL WITHIN {GEOFENCE_VERB_POLYGON} COLLECTION couriers COLUMN loc"
            ),
        );
        let pred: HashSet<String> = int_ids(
            &rt,
            &format!("SELECT id FROM couriers WHERE GEO_WITHIN(loc, {GEOFENCE_POLYGON})"),
        )
        .into_iter()
        .map(|i| i.to_string())
        .collect();
        assert!(!verb.is_empty());
        assert_eq!(pred, verb, "indexed={}", create_index.is_some());
    }
}

#[test]
fn geo_within_explain_distinguishes_accelerated_from_scan_plans() {
    let eq = format!("EXPLAIN SELECT id FROM couriers WHERE GEO_WITHIN(loc, {GEOFENCE_POLYGON})");
    assert!(explain_ops(&seed_geofence_rows(), &eq)
        .iter()
        .all(|op| op != "geo_h3_index_seek"));

    let indexed = seed_geofence_rows();
    exec(&indexed, "CREATE INDEX idx ON couriers (loc) USING H3 (9)");
    assert!(explain_ops(&indexed, &eq)
        .iter()
        .any(|op| op == "geo_h3_index_seek"));
    assert!(explain_ops(&indexed, "EXPLAIN SELECT id FROM couriers WHERE GEO_WITHIN(loc, POLYGON((id -77.20), (38.80 -77.20), (38.80 -77.05)))").iter().all(|op| op != "geo_h3_index_seek"));
    assert!(explain_ops(
        &indexed,
        &format!("EXPLAIN SELECT id FROM couriers WHERE NOT GEO_WITHIN(loc, {GEOFENCE_POLYGON})")
    )
    .iter()
    .all(|op| op != "geo_h3_index_seek"));
}

#[test]
fn geo_within_predicate_rejects_degenerate_and_antimeridian_polygons() {
    let rt = seed_geofence_rows();
    for (poly, needle) in [
        ("POLYGON((0 0), (1 1))", "at least 3 vertices"),
        ("POLYGON((91 0), (0 0), (1 1))", "lat"),
        ("POLYGON((0 170), (10 -170), (0 -160))", "antimeridian"),
    ] {
        let sql = format!("SELECT id FROM couriers WHERE GEO_WITHIN(loc, {poly})");
        let msg = rt.execute_query(&sql).expect_err(&sql).to_string();
        assert!(msg.contains(needle), "expected {needle:?}, got {msg:?}");
    }
}

#[test]
fn bare_spatial_index_defaults_to_h3() {
    let rt = rt();
    seed_places(&rt);
    exec(&rt, "CREATE INDEX idx_loc ON places (loc) USING SPATIAL");
    assert_h3_index(&rt, "places", "idx_loc", 3);
    assert_no_rtree(&rt);
    let hits = spatial_rows(
        &rt,
        "SEARCH SPATIAL RADIUS 48.8566 2.3522 5.0 COLLECTION places COLUMN loc",
    );
    assert!(hits.iter().any(|(_, d)| *d == 0.0_f64.to_bits()));
}

#[test]
fn explicit_rtree_is_rejected_with_didactic_message() {
    let rt = rt();
    seed_places(&rt);
    let msg = rt
        .execute_query("CREATE INDEX idx_r ON places (loc) USING RTREE")
        .expect_err("RTREE rejected")
        .to_string();
    for needle in [
        "USING RTREE was removed",
        "Use USING H3",
        "CREATE INDEX idx_loc ON events (gpsLocation) USING H3",
    ] {
        assert!(msg.contains(needle), "missing {needle:?} in {msg}");
    }
    assert!(show_index(&rt, "places", "idx_r").is_none());
}

#[test]
fn h3_radius_uses_disk_btree_not_rtree() {
    let rt = seed_geo_corpus("places");
    exec(&rt, "CREATE INDEX idx ON places (loc) USING H3");
    exec(
        &rt,
        "SEARCH SPATIAL RADIUS 48.8566 2.3522 5.0 COLLECTION places COLUMN loc",
    );
    assert_no_rtree(&rt);
}

#[test]
fn graph_node_h3_index_is_maintained_after_public_insert_update_delete() {
    let rt = rt();
    exec(&rt, "CREATE GRAPH places");
    exec(&rt, "CREATE INDEX idx_node_loc ON places (loc) USING H3");

    let hit = |lat: &str, lon: &str| {
        spatial_hit_keys(
            &rt,
            "places",
            &format!("SEARCH SPATIAL RADIUS {lat} {lon} 0.1 COLLECTION places COLUMN loc"),
        )
    };
    exec(&rt, "INSERT INTO places NODE (label, node_type, name, loc) VALUES ('city', 'city', 'paris', {lat: 48.8566, lon: 2.3522})");
    assert!(hit("48.8566", "2.3522").contains("paris"));

    exec(&rt, "INSERT INTO places NODE (label, node_type, name, loc) VALUES ('city', 'city', 'rome', {lat: 41.9028, lon: 12.4964}), ('city', 'city', 'singapore', {lat: 1.3521, lon: 103.8198})");
    assert!(hit("41.9028", "12.4964").contains("rome"));

    exec(
        &rt,
        "UPDATE places NODES SET loc = {lat: 35.6895, lon: 139.6917} WHERE name = 'rome'",
    );
    assert!(!hit("41.9028", "12.4964").contains("rome"));
    assert!(hit("35.6895", "139.6917").contains("rome"));

    exec(&rt, "DELETE FROM places WHERE name = 'paris'");
    assert!(!hit("48.8566", "2.3522").contains("paris"));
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

fn geo_json_expr(loc: &str) -> String {
    let (lat, lon) = loc.split_once(',').expect("coord");
    format!("{{lat: {lat}, lon: {lon}}}")
}

fn build_spatial_case(kind: SpatialEntityKind, timing: IndexTiming, indexed: bool) -> RedDBRuntime {
    let rt = rt();
    let setup = match kind {
        SpatialEntityKind::Row => "CREATE TABLE spatial_items (id INT, name TEXT, loc GEOPOINT)",
        SpatialEntityKind::Node => "CREATE GRAPH spatial_items",
        SpatialEntityKind::TimeSeries => {
            "CREATE HYPERTABLE spatial_items TIME_COLUMN ts CHUNK_INTERVAL '1h'"
        }
    };
    exec(&rt, setup);
    if indexed && matches!(timing, IndexTiming::BeforeData) {
        exec(&rt, "CREATE INDEX idx_loc ON spatial_items (loc) USING H3");
    }
    let insert = |id: i64, name: &str, loc: &str| {
        let sql = match kind {
            SpatialEntityKind::Row => format!("INSERT INTO spatial_items (id, name, loc) VALUES ({id}, '{name}', '{loc}')"),
            SpatialEntityKind::Node => format!("INSERT INTO spatial_items NODE (label, node_type, name, loc) VALUES ('site', 'site', '{name}', {})", geo_json_expr(loc)),
            SpatialEntityKind::TimeSeries => format!("INSERT INTO spatial_items (metric, value, tags, ts, name, loc) VALUES ('position', 1.0, '{{\"asset\":\"{name}\"}}', {id}, '{name}', {})", geo_json_expr(loc)),
        };
        exec(&rt, &sql);
    };
    for (id, name, loc) in [
        (1, "paris", "48.8566,2.3522"),
        (2, "louvre", "48.8606,2.3376"),
        (3, "rome", "41.9028,12.4964"),
    ] {
        insert(id, name, loc);
    }
    if indexed && matches!(timing, IndexTiming::AfterSeedData) {
        exec(&rt, "CREATE INDEX idx_loc ON spatial_items (loc) USING H3");
    }
    match kind {
        SpatialEntityKind::Row => {
            exec(
                &rt,
                "UPDATE spatial_items SET loc = '35.6895,139.6917' WHERE name = 'rome'",
            );
            exec(&rt, "DELETE FROM spatial_items WHERE name = 'louvre'");
        }
        SpatialEntityKind::Node => {
            exec(
                &rt,
                &format!(
                    "UPDATE spatial_items NODES SET loc = {} WHERE name = 'rome'",
                    geo_json_expr("35.6895,139.6917")
                ),
            );
            exec(&rt, "DELETE FROM spatial_items WHERE name = 'louvre'");
        }
        SpatialEntityKind::TimeSeries => {}
    }
    insert(4, "eiffel", "48.8584,2.2945");
    insert(5, "singapore", "1.3521,103.8198");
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
            for q in queries {
                let s = spatial_hit_keys(&full_scan, "spatial_items", q);
                let i = spatial_hit_keys(&indexed, "spatial_items", q);
                assert!(s.is_subset(&i), "{q}: {s:?} not subset of {i:?}");
            }
        }
    }
}

#[test]
fn retired_rtree_descriptors_are_dropped_on_load() {
    let dir = support::temp_data_dir("e2e-retired-rtree-descriptor");
    let path = dir.join("data.rdb");
    {
        let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).expect("open");
        seed_places(&rt);
        insert_legacy_index_descriptor(&rt, "idx_legacy_spatial", "spatial");
        insert_legacy_index_descriptor(&rt, "idx_legacy_rtree", "rtree");
    }
    let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).expect("reopen");
    assert!(show_index(&rt, "places", "idx_legacy_spatial").is_none());
    assert!(show_index(&rt, "places", "idx_legacy_rtree").is_none());
    assert_eq!(exec(&rt, "SELECT * FROM places").result.records.len(), 3);
}
