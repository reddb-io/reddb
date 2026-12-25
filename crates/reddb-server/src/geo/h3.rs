//! H3 hexagonal hierarchical geospatial index wrapper.
//!
//! A thin boundary over the pure-Rust [`h3o`] crate that maps its
//! typed `CellIndex` / `LatLng` / `Resolution` to and from the raw
//! `u64` cell ids and `f64` degrees the rest of the engine speaks.
//! Keeping every `h3o` reference inside this module means the storage
//! and query layers stay h3o-agnostic (PRD #1574 slice 1, #1575).
//!
//! This slice is pure and storage-free: encode/decode, kRing
//! (`grid_disk`) and parent truncation only. No on-disk index is
//! touched here — that arrives in later slices.

use geo::{LineString, Polygon};
use h3o::{
    geom::{ContainmentMode, TilerBuilder},
    CellIndex, LatLng, Resolution,
};

use crate::geo::EARTH_RADIUS_KM;

pub const MIN_RESOLUTION: i64 = 0;
pub const MAX_RESOLUTION: i64 = 15;

/// Cap on the polyfill cover of a query polygon. Past it the covering
/// set costs more to enumerate than a full scan, so every caller —
/// the `SEARCH SPATIAL WITHIN POLYGON` verb and the `GEO_WITHIN`
/// predicate alike — falls back to the exact scan. Shared so the two
/// surfaces prune identically and stay result-identical.
pub const MAX_POLYGON_COVER_CELLS: usize = 50_000;

/// Cap on the kRing cover of a radius query. Past it the ring costs more to
/// enumerate than a full scan, so every caller falls back to the exact scan.
pub const MAX_COVER_RING: u32 = 128;

/// The kRing radius that covers `radius_km` around a point at `res`.
///
/// `None` when the cover would exceed [`MAX_COVER_RING`] — the caller then
/// takes the exact full scan. Shared by the executor and by `EXPLAIN` so the
/// plan that `EXPLAIN` reports is the plan the executor runs; the two drifting
/// apart would make `EXPLAIN` announce an index route that never happens.
pub fn radius_cover_ring(radius_km: f64, res: u8) -> Option<u32> {
    let edge_km = edge_length_km(res).max(f64::MIN_POSITIVE);
    let k = (radius_km / edge_km).ceil() + 1.0;
    (k.is_finite() && k <= f64::from(MAX_COVER_RING)).then_some(k as u32)
}

pub fn valid_resolution(res: i64) -> Option<u8> {
    if (MIN_RESOLUTION..=MAX_RESOLUTION).contains(&res) {
        Some(res as u8)
    } else {
        None
    }
}

/// Clamp an arbitrary resolution byte into h3o's valid `0..=15` range.
///
/// H3 has 16 resolutions; anything coarser/finer than the bounds is
/// clamped rather than rejected so callers get a usable cell.
fn clamp_resolution(res: u8) -> Resolution {
    Resolution::try_from(res.min(15)).unwrap_or(Resolution::Zero)
}

/// Encode a `(lat, lon)` degree pair into an H3 cell id at `res`.
///
/// Latitude/longitude are degrees. Returns `0` when the coordinate is
/// not a valid WGS-84 point (h3o rejects non-finite / out-of-range
/// inputs); `0` is never a valid H3 cell id so it doubles as a sentinel.
pub fn lat_lng_to_cell(lat: f64, lon: f64, res: u8) -> u64 {
    match LatLng::new(lat, lon) {
        Ok(ll) => u64::from(ll.to_cell(clamp_resolution(res))),
        Err(_) => 0,
    }
}

/// Returns `true` when `cell` is a syntactically valid non-zero H3 cell index.
#[inline]
pub fn is_valid_cell(cell: u64) -> bool {
    cell != 0 && CellIndex::try_from(cell).is_ok()
}

/// Decode an H3 cell id to its center `(lat, lon)` in degrees.
///
/// Returns `(0.0, 0.0)` for an invalid cell id.
pub fn cell_to_lat_lng(cell: u64) -> (f64, f64) {
    match CellIndex::try_from(cell) {
        Ok(c) => {
            let ll = LatLng::from(c);
            (ll.lat(), ll.lng())
        }
        Err(_) => (0.0, 0.0),
    }
}

/// kRing: `cell` plus every cell within `k` grid steps of it. For a
/// hexagon and `k == 1` this is 7 cells (self + 6 neighbors).
///
/// Returns an empty vec for an invalid cell id.
pub fn grid_disk(cell: u64, k: u32) -> Vec<u64> {
    match CellIndex::try_from(cell) {
        Ok(c) => c
            .grid_disk::<Vec<CellIndex>>(k)
            .into_iter()
            .map(u64::from)
            .collect(),
        Err(_) => Vec::new(),
    }
}

/// The cells that can hold a point at most `radius_km` away from `(lat, lon)`.
///
/// `None` for an invalid coordinate and for a cover past [`MAX_COVER_RING`].
/// The caller then reads the whole table.
pub fn radius_cover_cells(lat: f64, lon: f64, radius_km: f64, res: u8) -> Option<Vec<u64>> {
    // Rounding of the distances, which grows towards the antipode.
    let slack = 1e-6 + radius_km * 1e-7;
    ring_cover(lat, lon, radius_km, res, |center, reach_km| {
        let distance_km = crate::geo::haversine_km(lat, lon, center.0, center.1);
        // A distance that rounds to NaN proves nothing, so its cell stays.
        distance_km.is_nan() || distance_km <= radius_km + reach_km + slack
    })
}

/// The cells that can hold a point of a box, given in degrees as
/// `[min_lat, min_lon, max_lat, max_lon]`.
///
/// `None` as in [`radius_cover_cells`], and for a box wider than half the globe,
/// whose farthest point may not be a corner.
pub fn bbox_cover_cells(bbox: [f64; 4], res: u8) -> Option<Vec<u64>> {
    let [min_lat, min_lon, max_lat, max_lon] = bbox;
    if max_lon - min_lon > 180.0 {
        return None;
    }
    let (lat, lon) = ((min_lat + max_lat) / 2.0, (min_lon + max_lon) / 2.0);
    let radius_km = [min_lat, max_lat]
        .into_iter()
        .flat_map(|corner_lat| [(corner_lat, min_lon), (corner_lat, max_lon)])
        .map(|corner| crate::geo::haversine_km(lat, lon, corner.0, corner.1))
        .fold(0.0_f64, f64::max);
    ring_cover(lat, lon, radius_km, res, |center, reach_km| {
        let reach = reach_km / EARTH_RADIUS_KM + 1e-9;
        let lat_reach = reach.to_degrees();
        if center.0 + lat_reach < min_lat || center.0 - lat_reach > max_lat {
            return false;
        }
        // The same reach spans more degrees of longitude towards a pole, and
        // all of them around it.
        if center.0.abs() + lat_reach >= 90.0 {
            return true;
        }
        let lon_reach = (reach.sin() / center.0.to_radians().cos())
            .min(1.0)
            .asin()
            .to_degrees();
        [-360.0, 0.0, 360.0].into_iter().any(|turn| {
            center.1 + turn + lon_reach >= min_lon && center.1 + turn - lon_reach <= max_lon
        })
    })
}

/// The cells of [`radius_cover_ring`] for which `may_touch(center, reach_km)`
/// holds. All points of a cell are at most its reach away from its center.
fn ring_cover(
    lat: f64,
    lon: f64,
    radius_km: f64,
    res: u8,
    may_touch: impl Fn((f64, f64), f64) -> bool,
) -> Option<Vec<u64>> {
    let ring = radius_cover_ring(radius_km, res)?;
    let center = CellIndex::try_from(lat_lng_to_cell(lat, lon, res)).ok()?;
    let longest_reach = MAX_REACH_EDGES * edge_length_km(res);
    let touches = |cell: &CellIndex| {
        let center = LatLng::from(*cell);
        let center = (center.lat(), center.lng());
        // Most cells are clearly in or out. The corners decide only the rest.
        may_touch(center, 0.0)
            || (may_touch(center, longest_reach) && may_touch(center, cell_reach_km(*cell)))
    };
    let cells = center.grid_disk::<Vec<CellIndex>>(ring);
    Some(cells.into_iter().filter(touches).map(u64::from).collect())
}

/// No corner is farther from the center of its cell than this many average
/// edges. A regular hexagon has 1.
const MAX_REACH_EDGES: f64 = 2.0;

/// The distance from the center of a cell to its farthest corner. The edges
/// are arcs of great circles, so no other point of the cell is farther.
fn cell_reach_km(cell: CellIndex) -> f64 {
    let center = LatLng::from(cell);
    cell.boundary()
        .iter()
        .map(|corner| {
            crate::geo::haversine_km(center.lat(), center.lng(), corner.lat(), corner.lng())
        })
        .fold(0.0, f64::max)
}

/// Average hexagon edge length, in kilometres, for an H3 resolution.
///
/// Sourced from h3o's per-resolution *average*-edge table, and used by
/// [`radius_cover_ring`] to size the covering kRing for a radius search
/// (`k ≈ radius_km / edge_km`).
///
/// Why an average is safe there: centres `n` grid steps apart are at least
/// `1.5 · n` edges apart, and each cell reaches one edge from its centre, so
/// cells outside ring `k` start at least `1.5 · (k + 1) − 2` edges away. The
/// ring is one more than the radius in edges, which leaves room for local
/// edges down to two thirds of the average; the shortest ones, next to the
/// pentagons, are about 0.7 (PRD #1574 slice 3).
///
/// A plain `k · edge` is *not* a safe distance: outside ring 1 the nearest
/// point is one local edge away, which is often shorter than the average.
pub fn edge_length_km(res: u8) -> f64 {
    clamp_resolution(res).edge_length_km()
}

/// Truncate `cell` to its ancestor cell at the coarser resolution
/// `res` (hierarchical parent).
///
/// Returns `0` for an invalid cell id, or when `res` is finer than the
/// cell's own resolution (no such parent exists).
pub fn cell_to_parent(cell: u64, res: u8) -> u64 {
    match CellIndex::try_from(cell) {
        Ok(c) => c.parent(clamp_resolution(res)).map(u64::from).unwrap_or(0),
        Err(_) => 0,
    }
}

/// Cover a polygon with every H3 cell whose boundary intersects or covers the
/// polygon at `res`.
///
/// Input vertices are `(lat, lon)` degrees. Returns `None` when the geometry
/// cannot be tiled or when the caller-supplied cap would be exceeded, so query
/// execution can fall back to an exact full scan.
pub fn polygon_to_cover_cells(
    vertices: &[(f64, f64)],
    res: u8,
    max_cells: usize,
) -> Option<Vec<u64>> {
    if vertices.len() < 3 {
        return None;
    }
    let mut coords: Vec<(f64, f64)> = vertices.iter().map(|(lat, lon)| (*lon, *lat)).collect();
    if coords.first() != coords.last() {
        coords.push(*coords.first()?);
    }
    let polygon = Polygon::new(LineString::from(coords), vec![]);
    let mut tiler = TilerBuilder::new(clamp_resolution(res))
        .containment_mode(ContainmentMode::Covers)
        .disable_transmeridian_heuristic()
        .build();
    tiler.add(polygon).ok()?;
    if tiler.coverage_size_hint() > max_cells {
        return None;
    }
    let mut cells = Vec::new();
    for cell in tiler.into_coverage() {
        if cells.len() >= max_cells {
            return None;
        }
        cells.push(u64::from(cell));
    }
    cells.sort_unstable();
    cells.dedup();
    Some(cells)
}

#[cfg(test)]
mod tests {
    use super::*;

    // Paris (Notre-Dame) at resolution 9.
    const PARIS_LAT: f64 = 48.8566;
    const PARIS_LON: f64 = 2.3522;

    #[test]
    fn round_trip_within_cell_tolerance() {
        // res 9 cells are ~174 m edge; the center must be within a
        // few hundred metres of the source coordinate.
        for (lat, lon, res) in [
            (PARIS_LAT, PARIS_LON, 9u8),
            (-23.550_520, -46.633_309, 10), // São Paulo
            (0.0, 0.0, 7),                  // null island
            (51.5074, -0.1278, 12),         // London, fine res
        ] {
            let cell = lat_lng_to_cell(lat, lon, res);
            assert_ne!(cell, 0, "cell should encode for ({lat},{lon})@{res}");
            let (rlat, rlon) = cell_to_lat_lng(cell);
            assert!(
                (rlat - lat).abs() < 0.05 && (rlon - lon).abs() < 0.05,
                "round-trip drift too large: ({lat},{lon}) -> ({rlat},{rlon})"
            );
        }
    }

    #[test]
    fn grid_disk_k1_returns_self_plus_six_neighbors() {
        let cell = lat_lng_to_cell(PARIS_LAT, PARIS_LON, 9);
        let ring = grid_disk(cell, 1);
        assert_eq!(ring.len(), 7, "k=1 disk over a hexagon is self + 6");
        assert!(
            ring.contains(&cell),
            "the disk must include the center cell"
        );
    }

    #[test]
    fn grid_disk_k0_is_just_self() {
        let cell = lat_lng_to_cell(PARIS_LAT, PARIS_LON, 9);
        let ring = grid_disk(cell, 0);
        assert_eq!(ring, vec![cell]);
    }

    #[test]
    fn cell_to_parent_truncates_resolution() {
        let fine = lat_lng_to_cell(PARIS_LAT, PARIS_LON, 9);
        let coarse = cell_to_parent(fine, 5);
        assert_ne!(coarse, 0);
        // The parent at res 5 is the same as encoding the point at res 5.
        assert_eq!(coarse, lat_lng_to_cell(PARIS_LAT, PARIS_LON, 5));
        // A "parent" finer than the cell's own resolution has no answer.
        assert_eq!(cell_to_parent(fine, 12), 0);
    }

    #[test]
    fn edge_length_km_is_positive_and_shrinks_with_resolution() {
        // Coarser resolutions have longer edges than finer ones, and the
        // length is always a usable positive number for the cover sizing.
        let coarse = edge_length_km(5);
        let fine = edge_length_km(12);
        assert!(coarse > 0.0 && fine > 0.0);
        assert!(coarse > fine, "edge length must shrink as resolution grows");
        // Out-of-range bytes clamp to res 15 rather than panicking.
        assert!(edge_length_km(200) > 0.0);
    }

    #[test]
    fn radius_cover_ring_grows_with_radius_and_caps() {
        // A radius under one edge still needs a ring, and the ring grows with
        // the radius at a fixed resolution.
        let small = radius_cover_ring(0.1, 9).expect("small radius must cover");
        let large = radius_cover_ring(5.0, 9).expect("larger radius must cover");
        assert!(small >= 1, "the cover always includes the neighbour ring");
        assert!(large > small, "a wider radius needs a wider ring");
        // Past the cap the caller must fall back to the exact full scan.
        assert_eq!(
            radius_cover_ring(20_000.0, 15),
            None,
            "a cover beyond MAX_COVER_RING must decline, not truncate"
        );
        assert_eq!(radius_cover_ring(f64::NAN, 9), None);
    }

    #[test]
    fn radius_cover_ring_stays_a_superset_of_the_radius() {
        // The ring must reach at least as far as the radius it covers: `k`
        // grid steps span at least `k * edge` km (the √3 short-diagonal
        // margin is on top of that), so `k * edge >= radius` must hold.
        for res in [5u8, 7, 9, 12] {
            let edge = edge_length_km(res);
            for radius_km in [0.05, 0.5, 2.0, 10.0] {
                let Some(k) = radius_cover_ring(radius_km, res) else {
                    continue;
                };
                assert!(
                    f64::from(k) * edge >= radius_km,
                    "ring {k} at res {res} must reach {radius_km} km (edge {edge})"
                );
            }
        }
    }

    #[test]
    fn radius_cover_ring_holds_every_point_of_the_disk() {
        // Cell size varies within a resolution and is smallest next to the
        // pentagons, so check real points instead of the average edge. The
        // centres sit on cell corners, where the cover has the least room.
        let mut centers = vec![(PARIS_LAT, PARIS_LON), (-34.60943, -58.38186)];
        for pentagon in CellIndex::base_cells()
            .filter(|base| base.is_pentagon())
            .filter_map(|base| base.center_child(Resolution::Nine))
        {
            for cell in pentagon.grid_disk::<Vec<CellIndex>>(3) {
                centers.extend(cell.boundary().iter().map(|v| (v.lat(), v.lng())));
            }
        }
        assert!(
            centers.len() > 1_000,
            "expected corners around 12 pentagons"
        );

        let res = 9;
        for (lat, lon) in centers {
            let center = lat_lng_to_cell(lat, lon, res);
            for edges in [0.95, 1.95, 3.95] {
                let radius_km = edges * edge_length_km(res);
                let ring = radius_cover_ring(radius_km, res).expect("small radius");
                let cover = grid_disk(center, ring);
                for bearing in 0..24 {
                    let angle = f64::from(bearing) * std::f64::consts::TAU / 24.0;
                    let degrees = radius_km * 0.999 / 111.2;
                    let point_lat = lat + degrees * angle.cos();
                    let point_lon = lon + degrees * angle.sin() / lat.to_radians().cos();
                    assert!(
                        cover.contains(&lat_lng_to_cell(point_lat, point_lon, res)),
                        "ring {ring} around ({lat}, {lon}) misses ({point_lat}, {point_lon})"
                    );
                }
            }
        }
    }

    #[test]
    fn no_corner_is_farther_than_the_longest_reach() {
        let mut longest = 0.0_f64;
        for res in 0..=4 {
            let resolution = clamp_resolution(res);
            for cell in CellIndex::base_cells().flat_map(|base| base.children(resolution)) {
                longest = longest.max(cell_reach_km(cell) / edge_length_km(res));
            }
        }
        // The cells next to the pentagons differ most from the average.
        for res in [7, 9, 12, 15] {
            for base in CellIndex::base_cells() {
                let cell = base.center_child(clamp_resolution(res)).expect("child");
                for cell in cell.grid_disk::<Vec<CellIndex>>(4) {
                    longest = longest.max(cell_reach_km(cell) / edge_length_km(res));
                }
            }
        }
        assert!(longest > 1.0 && longest < MAX_REACH_EDGES, "{longest}");
    }

    /// Centers with the date line, a pole or nothing special near.
    const CENTERS: &[(f64, f64)] = &[
        (PARIS_LAT, PARIS_LON),
        (-23.55, -46.63),
        (0.0, 0.0),
        (0.001, 179.999),
        (-17.0, -180.0),
        (65.0, 180.0),
        (90.0, 0.0),
        (89.99, 120.0),
        (-90.0, 45.0),
        (-89.5, -179.9),
    ];

    /// [`CENTERS`] and the center of a pentagon, which is the same at each
    /// resolution.
    fn centers() -> Vec<(f64, f64)> {
        let pentagon = CellIndex::base_cells()
            .find(|cell| cell.is_pentagon())
            .map(LatLng::from)
            .expect("pentagon");
        let mut centers = CENTERS.to_vec();
        centers.push((pentagon.lat(), pentagon.lng()));
        centers
    }

    /// Points in a spiral out to `radius_km`, with some on the border.
    fn points_within(lat: f64, lon: f64, radius_km: f64) -> Vec<(f64, f64)> {
        (0..600)
            .map(|step| {
                let share = (f64::from(step % 100) / 99.0).sqrt();
                crate::geo::destination(lat, lon, f64::from(step) * 137.508, radius_km * share)
            })
            .map(|(lat, lon)| (lat, (lon + 540.0).rem_euclid(360.0) - 180.0))
            .filter(|p| crate::geo::haversine_km(lat, lon, p.0, p.1) <= radius_km)
            .collect()
    }

    #[test]
    fn radius_cover_holds_the_circle_and_little_more() {
        for (lat, lon) in centers() {
            for res in [0, 3, 7, 9] {
                for edges in [0.0, 0.01, 0.4, 1.0, 3.6, 12.0] {
                    let radius_km = edges * edge_length_km(res);
                    let cover = radius_cover_cells(lat, lon, radius_km, res).expect("cover");
                    for (lat, lon) in points_within(lat, lon, radius_km) {
                        assert!(
                            cover.contains(&lat_lng_to_cell(lat, lon, res)),
                            "res {res}, {radius_km} km around {lat} {lon}"
                        );
                    }
                }
            }
        }
        // 5 km at resolution 7: the ring has 91 cells.
        let cover = radius_cover_cells(PARIS_LAT, PARIS_LON, 5.0, 7).expect("cover");
        assert!((18..=32).contains(&cover.len()), "{} cells", cover.len());
    }

    #[test]
    fn bbox_cover_holds_the_box_and_little_more() {
        for (lat, lon) in centers() {
            for res in [2, 7] {
                for edges in [0.0, 0.5, 4.0] {
                    let half = edges * edge_length_km(res) / 111.2;
                    let (low, high) = ((lat - half).max(-90.0), (lat + half).min(90.0));
                    let (left, right) = ((lon - half).max(-180.0), (lon + half).min(180.0));
                    let bbox = [low, left, high, right];
                    let cover = bbox_cover_cells(bbox, res).expect("cover");
                    for step in 0..=400 {
                        let (up, along) =
                            (f64::from(step / 20) / 20.0, f64::from(step % 20) / 19.0);
                        let point = (low + (high - low) * up, left + (right - left) * along);
                        assert!(
                            cover.contains(&lat_lng_to_cell(point.0, point.1, res)),
                            "res {res}, {bbox:?} misses {point:?}"
                        );
                    }
                }
            }
        }
        let cover = bbox_cover_cells([48.838, 2.330, 48.874, 2.374], 7).expect("cover");
        assert!(cover.len() < 16, "{} cells", cover.len());
        assert_eq!(bbox_cover_cells([-10.0, -100.0, 10.0, 100.0], 0), None);
    }

    #[test]
    fn invalid_inputs_are_sentinelled() {
        // h3o rejects only non-finite coordinates (finite out-of-range
        // values are normalized), so NaN/inf sentinel to 0.
        assert_eq!(lat_lng_to_cell(f64::NAN, 0.0, 9), 0);
        assert_eq!(lat_lng_to_cell(0.0, f64::INFINITY, 9), 0);
        assert_eq!(cell_to_lat_lng(0), (0.0, 0.0));
        assert!(grid_disk(0, 1).is_empty());
        assert_eq!(cell_to_parent(0, 5), 0);
    }
}
