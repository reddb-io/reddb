//! With an H3 index, each geo statement answers what the points answer.
use std::collections::BTreeMap;

use super::*;
use crate::geo::{haversine_km, point_in_polygon_even_odd};

/// The document's number and its point.
type Points = BTreeMap<i64, (f64, f64)>;

/// Places with the date line, a pole or nothing special near.
const CENTERS: &[(f64, f64)] = &[
    (48.8566, 2.3522),
    (-23.55, -46.63),
    (0.0, 0.0),
    (0.001, 179.999),
    (-17.0, -180.0),
    (65.0, 180.0),
    (90.0, 0.0),
    (89.99, 120.0),
    (-90.0, 45.0),
];

struct Random(u64);

impl Random {
    fn next(&mut self) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        self.0 >> 33
    }

    /// A point at most `degrees` from `center`, on either side of the date line.
    fn near(&mut self, center: (f64, f64), degrees: f64) -> (f64, f64) {
        let mut offset = || (self.next() % 20_001) as f64 / 10_000.0 - 1.0;
        let lat = (center.0 + offset() * degrees).clamp(-90.0, 90.0);
        let lon = (center.1 + offset() * degrees + 540.0).rem_euclid(360.0) - 180.0;
        let short = |degrees: f64| (degrees * 1e6).round() / 1e6;
        (short(lat), short(lon))
    }
}

fn points() -> Points {
    let mut random = Random(7);
    let mut points = Points::new();
    for &center in CENTERS {
        points.insert(points.len() as i64, center);
        for degrees in [0.01, 0.05, 0.4] {
            for _ in 0..40 {
                points.insert(points.len() as i64, random.near(center, degrees));
            }
        }
    }
    for _ in 0..300 {
        points.insert(points.len() as i64, random.near((0.0, 0.0), 180.0));
    }
    points
}

/// A number as SQL text that reads back as the same number.
fn number(value: f64) -> String {
    if value.fract() == 0.0 {
        format!("{value:.1}")
    } else {
        format!("{value}")
    }
}

fn insert(runtime: &RedDBRuntime, points: &Points, pad: &str) {
    let documents: Vec<String> = points
        .iter()
        .map(|(n, (lat, lon))| {
            let (lat, lon) = (number(*lat), number(*lon));
            format!(r#"({{"n":{n},"loc":{{"lat":{lat},"lon":{lon}}},"pad":"{pad}{n}"}})"#)
        })
        .collect();
    for documents in documents.chunks(200) {
        let values = documents.join(", ");
        run(
            runtime,
            &format!("INSERT INTO places DOCUMENT VALUES {values}"),
        );
    }
}

fn run(runtime: &RedDBRuntime, sql: &str) -> RuntimeQueryResult {
    let short: String = sql.chars().take(300).collect();
    runtime
        .execute_query(sql)
        .unwrap_or_else(|error| panic!("{short}: {error}"))
}

/// `points` in the collection `places`, in memory or as saved pages.
fn places(
    points: &Points,
    resolution: u8,
    saved: bool,
    pad: &str,
) -> (tempfile::TempDir, RedDBRuntime) {
    let directory = tempfile::tempdir().expect("tempdir");
    let fill = |runtime: &RedDBRuntime| {
        run(runtime, "CREATE DOCUMENT places");
        insert(runtime, points, pad);
        run(
            runtime,
            &format!("CREATE INDEX places_loc ON places (loc) USING H3 ({resolution})"),
        );
    };
    let mut runtime = if saved {
        let options = RedDBOptions::persistent(directory.path().join("places.rdb"))
            .with_memory_budget(64 * 1024 * 1024)
            .with_bounded_disk_residency(true)
            .with_auto_checkpoint(0);
        let runtime = RedDBRuntime::with_options(options.clone()).expect("open");
        fill(&runtime);
        runtime.checkpoint().expect("checkpoint");
        drop(runtime);
        RedDBRuntime::with_options(options).expect("open again")
    } else {
        let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("open");
        fill(&runtime);
        runtime
    };
    runtime.stop_background_tasks_for_test();
    run(&runtime, "SET CONFIG runtime.result_cache.enabled = false");
    (directory, runtime)
}

/// The numbers of the documents that `SELECT n` gives, in ascending order.
fn numbers(runtime: &RedDBRuntime, sql: &str) -> Vec<i64> {
    let mut numbers: Vec<i64> = run(runtime, sql)
        .result
        .records
        .iter()
        .map(|row| {
            row.get("n")
                .expect("n")
                .to_string()
                .parse()
                .expect("number")
        })
        .collect();
    numbers.sort_unstable();
    numbers
}

fn distances(runtime: &RedDBRuntime, sql: &str) -> Vec<f64> {
    run(runtime, sql)
        .result
        .records
        .iter()
        .map(|row| match row.get("distance_km") {
            Some(Value::Float(distance)) => *distance,
            other => panic!("{sql}: {other:?}"),
        })
        .collect()
}

/// `SELECT` and `COUNT(*)` with `filter` give the documents that `matches`.
fn check_filter(
    runtime: &RedDBRuntime,
    points: &Points,
    filter: &str,
    matches: impl Fn(f64, f64) -> bool,
) {
    let right: Vec<i64> = points
        .iter()
        .filter(|(_, (lat, lon))| matches(*lat, *lon))
        .map(|(n, _)| *n)
        .collect();
    let rows = numbers(runtime, &format!("SELECT n FROM places WHERE {filter}"));
    assert_eq!(rows, right, "SELECT WHERE {filter}");
    let count = numbers(
        runtime,
        &format!("SELECT COUNT(*) AS n FROM places WHERE {filter}"),
    );
    assert_eq!(count, [right.len() as i64], "COUNT WHERE {filter}");
}

fn check_circle(runtime: &RedDBRuntime, points: &Points, center: (f64, f64), radius: f64) {
    let (lat, lon) = (number(center.0), number(center.1));
    let distance = |p_lat, p_lon| haversine_km(p_lat, p_lon, center.0, center.1);
    let call = format!("GEO_DISTANCE(loc, {lat}, {lon})");
    let radius_text = number(radius);
    check_filter(
        runtime,
        points,
        &format!("{call} <= {radius_text}"),
        |a, b| distance(a, b) <= radius,
    );
    check_filter(
        runtime,
        points,
        &format!("{call} < {radius_text}"),
        |a, b| distance(a, b) < radius,
    );
    if radius == 0.0 {
        return;
    }
    // A search measures from the center to the point, and rounds that way.
    let mut right: Vec<f64> = points
        .values()
        .map(|(p_lat, p_lon)| haversine_km(center.0, center.1, *p_lat, *p_lon))
        .filter(|distance| *distance <= radius)
        .collect();
    right.sort_by(f64::total_cmp);
    let sql = format!(
        "SEARCH SPATIAL RADIUS {lat} {lon} {radius_text} COLLECTION places COLUMN loc LIMIT 100000"
    );
    assert_eq!(distances(runtime, &sql), right, "{sql}");
}

fn check_nearest(runtime: &RedDBRuntime, points: &Points, center: (f64, f64), k: usize) {
    let mut right: Vec<f64> = points
        .values()
        .map(|(lat, lon)| haversine_km(center.0, center.1, *lat, *lon))
        .collect();
    right.sort_by(f64::total_cmp);
    right.truncate(k);
    let sql = format!(
        "SEARCH SPATIAL NEAREST {} {} K {k} COLLECTION places COLUMN loc",
        number(center.0),
        number(center.1)
    );
    assert_eq!(distances(runtime, &sql), right, "{sql}");
}

fn check_areas(runtime: &RedDBRuntime, points: &Points, center: (f64, f64), half: f64) {
    let (low, high) = ((center.0 - half).max(-90.0), (center.0 + half).min(90.0));
    let (left, right) = ((center.1 - half).max(-180.0), (center.1 + half).min(180.0));
    let inside = points
        .values()
        .filter(|(lat, lon)| (low..=high).contains(lat) && (left..=right).contains(lon))
        .count();
    let sql = format!(
        "SEARCH SPATIAL BBOX {} {} {} {} COLLECTION places COLUMN loc LIMIT 100000",
        number(low),
        number(left),
        number(high),
        number(right)
    );
    assert_eq!(run(runtime, &sql).result.records.len(), inside, "{sql}");

    if center.0.abs() > 80.0 {
        return;
    }
    let middle = (left + right) / 2.0;
    let corners = [
        (low, middle),
        (center.0, right),
        (high, middle),
        (center.0 + half * 0.2, left),
    ];
    let text: Vec<String> = corners
        .iter()
        .map(|(lat, lon)| format!("({} {})", number(*lat), number(*lon)))
        .collect();
    let filter = format!("GEO_WITHIN(loc, POLYGON({}))", text.join(", "));
    check_filter(runtime, points, &filter, |lat, lon| {
        point_in_polygon_even_odd(lat, lon, &corners)
    });
}

fn check_all(runtime: &RedDBRuntime, points: &Points) {
    for &center in CENTERS {
        // The last radius ends exactly on a point.
        let border = points
            .values()
            .map(|(lat, lon)| haversine_km(*lat, *lon, center.0, center.1))
            .filter(|distance| (2.0..6.0).contains(distance))
            .fold(0.0, f64::max);
        for radius in [0.0, 0.7, 5.0, 45.0, border] {
            check_circle(runtime, points, center, radius);
        }
        for k in [1, 10, 200] {
            check_nearest(runtime, points, center, k);
        }
        for half in [0.02, 0.3] {
            check_areas(runtime, points, center, half);
        }
    }
    check_circle(runtime, points, CENTERS[0], 12_000.0);
    check_nearest(runtime, points, CENTERS[0], points.len() + 5);
    // Two circles, and a circle with another condition.
    let (first, second) = (CENTERS[0], CENTERS[1]);
    let near = |lat, lon, center: (f64, f64)| haversine_km(lat, lon, center.0, center.1) <= 5.0;
    let circle = |center: (f64, f64)| {
        format!(
            "GEO_DISTANCE(loc, {}, {}) <= 5.0",
            number(center.0),
            number(center.1)
        )
    };
    check_filter(
        runtime,
        points,
        &format!("{} OR {}", circle(first), circle(second)),
        |lat, lon| near(lat, lon, first) || near(lat, lon, second),
    );
    // The same tests, once in a form that no index and no short cut knows.
    let values = |sql: String| -> Vec<String> {
        run(runtime, &sql)
            .result
            .records
            .iter()
            .map(|row| format!("{:?} {:?}", row.get("n"), row.get("far")))
            .collect()
    };
    let distance = "GEO_DISTANCE(loc, 48.8566, 2.3522)";
    for filter in [
        "{} > 5.0",
        "{} >= 5",
        "5.0 > {}",
        "NOT ({} <= 5.0)",
        "{} <= 5.0 AND NOT ({} < 0.7)",
        "{} <= 5.0 OR n < 40",
        "{} <> 0.0 AND n < 200",
        "{} <= 5.0 AND GEO_WITHIN(loc, POLYGON((48.8 2.3), (48.9 2.3), (48.9 2.4)))",
    ] {
        for select in [
            "SELECT n FROM places WHERE {} ORDER BY n",
            "SELECT COUNT(*) AS n, MAX(n) AS far FROM places WHERE {}",
        ] {
            let short = select.replace("{}", &filter.replace("{}", distance));
            let long = select.replace("{}", &filter.replace("{}", &format!("({distance} + 0)")));
            assert_eq!(values(short.clone()), values(long), "{short}");
        }
    }
    let some: Points = points
        .iter()
        .filter(|(n, _)| **n >= 20)
        .map(|(n, point)| (*n, *point))
        .collect();
    check_filter(
        runtime,
        &some,
        &format!("{} AND n >= 20", circle(first)),
        |lat, lon| near(lat, lon, first),
    );
}

/// Documents without a point in `loc`.
fn insert_other_values(runtime: &RedDBRuntime) {
    let values = [
        r#","loc":null"#,
        "",
        r#","loc":"48.8566,2.3522""#,
        r#","loc":{"lat":91.0,"lon":2.0}"#,
        r#","loc":{"lat":48.0}"#,
        r#","loc":[48.8566,2.3522]"#,
        r#","loc":7"#,
    ];
    for (number, value) in values.iter().enumerate() {
        let n = 1_000_000 + number;
        run(
            runtime,
            &format!(r#"INSERT INTO places DOCUMENT VALUES ({{"n":{n}{value}}})"#),
        );
    }
}

/// Moves, removes and adds documents, and undoes the same kind of changes.
fn change(runtime: &RedDBRuntime, points: &mut Points, seed: u64) {
    let mut random = Random(seed);
    let mut new_place = |n: i64| {
        let center = CENTERS[random.next() as usize % CENTERS.len()];
        let (lat, lon) = random.near(center, 0.06);
        let sql = format!(
            "UPDATE places SET loc = {{lat: {}, lon: {}}} WHERE n = {n}",
            number(lat),
            number(lon)
        );
        ((lat, lon), sql)
    };
    let all: Vec<i64> = points.keys().copied().collect();
    run(runtime, "BEGIN");
    for n in all.iter().skip(3).step_by(11) {
        run(runtime, &new_place(*n).1);
    }
    for n in all.iter().skip(4).step_by(29) {
        run(runtime, &format!("DELETE FROM places WHERE n = {n}"));
    }
    run(runtime, "ROLLBACK");
    for n in all.iter().step_by(7) {
        let (point, sql) = new_place(*n);
        run(runtime, &sql);
        points.insert(*n, point);
    }
    for n in all.iter().skip(2).step_by(23) {
        run(runtime, &format!("DELETE FROM places WHERE n = {n}"));
        points.remove(n);
    }
    let first = points.keys().last().expect("points") + 1;
    let new: Points = (first..first + 30).map(|n| (n, new_place(n).0)).collect();
    insert(runtime, &new, "");
    points.extend(new);
}

fn check_through_changes(resolution: u8, saved: bool) {
    let mut points = points();
    let (_directory, runtime) = places(&points, resolution, saved, "");
    check_all(&runtime, &points);
    insert_other_values(&runtime);
    change(&runtime, &mut points, 11);
    check_all(&runtime, &points);
    if saved {
        runtime.checkpoint().expect("checkpoint");
        check_all(&runtime, &points);
    }
}

#[test]
fn geo_statements_with_an_index_give_the_right_points_in_memory() {
    check_through_changes(7, false);
}

#[test]
fn geo_statements_with_an_index_give_the_right_points_from_disk() {
    check_through_changes(7, true);
}

#[test]
fn geo_statements_with_large_cells_give_the_right_points() {
    check_through_changes(3, true);
}

/// A table keeps its points in a column, and its counts use the index too.
#[test]
fn counts_of_a_table_use_the_index() {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("open");
    run(&runtime, "SET CONFIG runtime.result_cache.enabled = false");
    run(
        &runtime,
        "CREATE TABLE shops (n INT, kind TEXT, loc GEOPOINT)",
    );
    let mut random = Random(5);
    let points: Points = (0..3_000)
        .map(|n| (n, random.near((48.8566, 2.3522), 0.5)))
        .collect();
    let rows: Vec<String> = points
        .iter()
        .map(|(n, (lat, lon))| format!("({n}, 'k{}', '{lat},{lon}')", n % 3))
        .collect();
    for rows in rows.chunks(500) {
        let rows = rows.join(", ");
        run(
            &runtime,
            &format!("INSERT INTO shops (n, kind, loc) VALUES {rows}"),
        );
    }
    let near = "GEO_DISTANCE(loc, 48.8566, 2.3522) <= 6.0";
    let statements = [
        format!("SELECT COUNT(*) AS n FROM shops WHERE {near}"),
        format!("SELECT MAX(n) AS n FROM shops WHERE {near} AND kind = 'k1'"),
        format!("SELECT COUNT(*) AS n FROM shops WHERE {near} GROUP BY kind"),
    ];
    let answers = || statements.each_ref().map(|sql| numbers(&runtime, sql));
    let without_index = answers();
    let expected = points
        .values()
        .filter(|(lat, lon)| haversine_km(*lat, *lon, 48.8566, 2.3522) <= 6.0)
        .count();
    assert_eq!(without_index[0], [expected as i64]);
    run(
        &runtime,
        "CREATE INDEX shops_loc ON shops (loc) USING H3 (7)",
    );
    let uses = || crate::storage::geo_envelope::geo_envelope_stats_snapshot().h3_reuses_total;
    let before = uses();
    assert_eq!(answers(), without_index);
    assert!(uses() >= before + 3, "{} uses", uses() - before);
}

/// B-811: a few near rows of a large table cost a few reads.
#[test]
fn rows_near_a_point_do_not_read_the_whole_table() {
    let mut random = Random(3);
    let points: Points = (0..8_000)
        .map(|n| (n, random.near((48.8566, 2.3522), 0.5)))
        .collect();
    let pad: String = (0..60).map(|_| format!("{:x}", random.next())).collect();
    // Small cells, so that the index names few rows that are too far away.
    let (_directory, runtime) = places(&points, 9, true, &pad);
    let pages = |sql: &str| {
        let (rows, metrics) =
            reddb_engine::storage::scan_metrics::capture(|| numbers(&runtime, sql));
        (rows.len(), metrics.logical_page_reads)
    };
    let near = "GEO_DISTANCE(loc, 48.8566, 2.3522)";
    let (rows, reads) = pages(&format!("SELECT n FROM places WHERE {near} <= 1.0"));
    let (all, all_reads) = pages(&format!("SELECT n FROM places WHERE {near} <= 100.0"));
    assert!(rows > 0 && all == points.len(), "{rows} of {all} rows");
    assert!(
        reads * 3 < all_reads,
        "{reads} of {all_reads} page reads for {rows} of {all} rows"
    );
}

#[test]
fn diag_page_reads() {
    for resolution in [7, 9] {
        let mut random = Random(3);
        let points: Points = (0..8_000)
            .map(|n| (n, random.near((48.8566, 2.3522), 0.5)))
            .collect();
        let pad: String = (0..60).map(|_| format!("{:x}", random.next())).collect();
        let (_directory, runtime) = places(&points, resolution, true, &pad);
        let near = "GEO_DISTANCE(loc, 48.8566, 2.3522)";
        let cells = crate::geo::h3::radius_cover_cells(48.8566, 2.3522, 1.0, resolution);
        eprintln!(
            "DIAG res {resolution} cells {:?} registered {} built {}",
            cells.as_ref().map(Vec::len),
            runtime.inner.index_store.list_indices("places").len(),
            runtime.inner.index_store.sorted.has_index("places", "loc"),
        );
        for sql in [
            format!("SELECT n FROM places WHERE {near} <= 1.0"),
            format!("SELECT n FROM places WHERE {near} <= 1.0"),
            format!("SELECT n FROM places WHERE {near} <= 100.0"),
            format!("SELECT n FROM places WHERE {near} <= 1.0"),
            "SELECT n FROM places WHERE n = 17".to_string(),
        ] {
            let filter = match reddb_rql::parser::parse(&sql).expect("parse").query {
                reddb_rql::ast::QueryExpr::Table(table) => {
                    reddb_rql::sql_lowering::effective_table_filter(&table)
                }
                _ => None,
            };
            let ids = filter.and_then(|filter| {
                runtime.existing_h3_filter_candidate_ids("places", "places", &filter)
            });
            let (rows, m) =
                reddb_engine::storage::scan_metrics::capture(|| numbers(&runtime, &sql).len());
            eprintln!(
                "DIAG {sql}: ids {:?} rows {rows} logical {} hits {} file {} count {:?}",
                ids.map(|ids| ids.len()),
                m.logical_page_reads,
                m.page_cache_hits,
                m.file_page_reads,
                m.count_scan.map(|c| (c.resident, c.decoded, c.matched)),
            );
        }
    }
}
