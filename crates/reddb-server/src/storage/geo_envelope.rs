use std::sync::atomic::{AtomicU64, AtomicU8, Ordering};
use std::sync::OnceLock;

use reddb_types::Value;

pub const DISABLE_GEO_ENVELOPE_ENV: &str = "REDDB_DISABLE_GEO_ENVELOPE";

const EARTH_RADIUS_KM: f64 = 6_371.0;

const MIN_LAT_MICRO: i32 = -90_000_000;
const MAX_LAT_MICRO: i32 = 90_000_000;
const MIN_LON_MICRO: i32 = -180_000_000;
const MAX_LON_MICRO: i32 = 180_000_000;

static GEO_ENVELOPE_ENV_ENABLED: OnceLock<bool> = OnceLock::new();
static GEO_ENVELOPE_OVERRIDE: AtomicU8 = AtomicU8::new(0);

static GEO_ENVELOPES_BUILT_TOTAL: AtomicU64 = AtomicU64::new(0);
static GEO_ENVELOPE_PROBES_TOTAL: AtomicU64 = AtomicU64::new(0);
static GEO_ENVELOPE_PAGES_PRUNED_TOTAL: AtomicU64 = AtomicU64::new(0);
static GEO_ENVELOPE_ROWS_PRUNED_TOTAL: AtomicU64 = AtomicU64::new(0);
static GEO_ENVELOPE_H3_REUSES_TOTAL: AtomicU64 = AtomicU64::new(0);
static GEO_ENVELOPE_H3_PAGES_PRUNED_TOTAL: AtomicU64 = AtomicU64::new(0);
static GEO_ENVELOPE_HOLLOW_FALLBACKS_TOTAL: AtomicU64 = AtomicU64::new(0);

#[inline]
pub fn geo_envelope_enabled() -> bool {
    match GEO_ENVELOPE_OVERRIDE.load(Ordering::Relaxed) {
        1 => return false,
        2 => return true,
        _ => {}
    }
    *GEO_ENVELOPE_ENV_ENABLED.get_or_init(|| {
        !std::env::var(DISABLE_GEO_ENVELOPE_ENV)
            .ok()
            .is_some_and(|raw| {
                matches!(
                    raw.trim().to_ascii_lowercase().as_str(),
                    "1" | "true" | "yes" | "on"
                )
            })
    })
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct GeoEnvelopeStatsSnapshot {
    pub enabled: bool,
    pub envelopes_built_total: u64,
    pub probes_total: u64,
    pub pages_pruned_total: u64,
    pub rows_pruned_total: u64,
    pub h3_reuses_total: u64,
    pub h3_pages_pruned_total: u64,
    pub hollow_fallbacks_total: u64,
}

pub fn geo_envelope_stats_snapshot() -> GeoEnvelopeStatsSnapshot {
    GeoEnvelopeStatsSnapshot {
        enabled: geo_envelope_enabled(),
        envelopes_built_total: GEO_ENVELOPES_BUILT_TOTAL.load(Ordering::Relaxed),
        probes_total: GEO_ENVELOPE_PROBES_TOTAL.load(Ordering::Relaxed),
        pages_pruned_total: GEO_ENVELOPE_PAGES_PRUNED_TOTAL.load(Ordering::Relaxed),
        rows_pruned_total: GEO_ENVELOPE_ROWS_PRUNED_TOTAL.load(Ordering::Relaxed),
        h3_reuses_total: GEO_ENVELOPE_H3_REUSES_TOTAL.load(Ordering::Relaxed),
        h3_pages_pruned_total: GEO_ENVELOPE_H3_PAGES_PRUNED_TOTAL.load(Ordering::Relaxed),
        hollow_fallbacks_total: GEO_ENVELOPE_HOLLOW_FALLBACKS_TOTAL.load(Ordering::Relaxed),
    }
}

#[inline]
pub(crate) fn record_envelopes_built(count: u64) {
    if count > 0 {
        GEO_ENVELOPES_BUILT_TOTAL.fetch_add(count, Ordering::Relaxed);
    }
}

#[inline]
pub(crate) fn record_envelope_probe(pages_pruned: u64, rows_pruned: u64) {
    GEO_ENVELOPE_PROBES_TOTAL.fetch_add(1, Ordering::Relaxed);
    if pages_pruned > 0 {
        GEO_ENVELOPE_PAGES_PRUNED_TOTAL.fetch_add(pages_pruned, Ordering::Relaxed);
    }
    if rows_pruned > 0 {
        GEO_ENVELOPE_ROWS_PRUNED_TOTAL.fetch_add(rows_pruned, Ordering::Relaxed);
    }
}

#[inline]
pub(crate) fn record_h3_reuse(pages_pruned: u64) {
    GEO_ENVELOPE_H3_REUSES_TOTAL.fetch_add(1, Ordering::Relaxed);
    if pages_pruned > 0 {
        GEO_ENVELOPE_H3_PAGES_PRUNED_TOTAL.fetch_add(pages_pruned, Ordering::Relaxed);
    }
}

#[inline]
pub(crate) fn record_hollow_fallback() {
    GEO_ENVELOPE_HOLLOW_FALLBACKS_TOTAL.fetch_add(1, Ordering::Relaxed);
}

#[cfg(test)]
pub(crate) fn geo_envelope_override_lock() -> std::sync::MutexGuard<'static, ()> {
    static LOCK: OnceLock<std::sync::Mutex<()>> = OnceLock::new();
    LOCK.get_or_init(|| std::sync::Mutex::new(()))
        .lock()
        .unwrap_or_else(|p| p.into_inner())
}

#[cfg(test)]
pub(crate) struct ScopedGeoEnvelopeOverride {
    prev: u8,
}

#[cfg(test)]
impl ScopedGeoEnvelopeOverride {
    pub(crate) fn force(enabled: bool) -> Self {
        let prev = GEO_ENVELOPE_OVERRIDE.swap(if enabled { 2 } else { 1 }, Ordering::AcqRel);
        Self { prev }
    }
}

#[cfg(test)]
impl Drop for ScopedGeoEnvelopeOverride {
    fn drop(&mut self) {
        GEO_ENVELOPE_OVERRIDE.store(self.prev, Ordering::Release);
    }
}

#[inline]
const fn bias_i32(v: i32) -> u32 {
    (v as u32) ^ 0x8000_0000
}

#[inline]
fn bias_i64_clamped(v: i64) -> u32 {
    bias_i32(v.clamp(i64::from(i32::MIN), i64::from(i32::MAX)) as i32)
}

#[inline]
const fn pack_interval(min_biased: u32, max_biased: u32) -> u64 {
    ((min_biased as u64) << 32) | (max_biased as u64)
}

#[inline]
const fn unpack_min(word: u64) -> u32 {
    (word >> 32) as u32
}

#[inline]
const fn unpack_max(word: u64) -> u32 {
    word as u32
}

#[inline]
fn four_axes(lat_micro: i32, lon_micro: i32) -> [i64; 4] {
    let y = i64::from(lat_micro);
    let x = i64::from(lon_micro);
    [y, x, 2 * y - x, 2 * y + x]
}

#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct GeoPageEnvelope([u64; 4]);

const _: () = assert!(std::mem::size_of::<GeoPageEnvelope>() == 32);

impl Default for GeoPageEnvelope {
    fn default() -> Self {
        Self::empty()
    }
}

impl GeoPageEnvelope {
    #[inline]
    pub const fn empty() -> Self {
        Self([pack_interval(u32::MAX, 0); 4])
    }

    #[inline]
    pub const fn unbounded() -> Self {
        Self([pack_interval(0, u32::MAX); 4])
    }

    #[inline]
    pub const fn is_empty(&self) -> bool {
        unpack_min(self.0[0]) > unpack_max(self.0[0])
    }

    #[inline]
    pub fn mark_unbounded(&mut self) {
        *self = Self::unbounded();
    }

    #[inline]
    pub fn add_micro(&mut self, lat_micro: i32, lon_micro: i32) {
        if !(MIN_LAT_MICRO..=MAX_LAT_MICRO).contains(&lat_micro)
            || !(MIN_LON_MICRO..=MAX_LON_MICRO).contains(&lon_micro)
        {
            self.mark_unbounded();
            return;
        }
        let proj = four_axes(lat_micro, lon_micro);
        for (word, val) in self.0.iter_mut().zip(proj) {
            let b = bias_i64_clamped(val);
            let lo = unpack_min(*word).min(b);
            let hi = unpack_max(*word).max(b);
            *word = pack_interval(lo, hi);
        }
    }

    #[inline]
    pub fn add_degrees(&mut self, lat_deg: f64, lon_deg: f64) {
        if !lat_deg.is_finite()
            || !lon_deg.is_finite()
            || !(-90.0..=90.0).contains(&lat_deg)
            || !(-180.0..=180.0).contains(&lon_deg)
        {
            self.mark_unbounded();
            return;
        }
        let y_lo = (lat_deg * 1_000_000.0)
            .floor()
            .clamp(f64::from(MIN_LAT_MICRO), f64::from(MAX_LAT_MICRO)) as i32;
        let y_hi = (lat_deg * 1_000_000.0)
            .ceil()
            .clamp(f64::from(MIN_LAT_MICRO), f64::from(MAX_LAT_MICRO)) as i32;
        let x_lo = (lon_deg * 1_000_000.0)
            .floor()
            .clamp(f64::from(MIN_LON_MICRO), f64::from(MAX_LON_MICRO)) as i32;
        let x_hi = (lon_deg * 1_000_000.0)
            .ceil()
            .clamp(f64::from(MIN_LON_MICRO), f64::from(MAX_LON_MICRO)) as i32;
        self.add_micro(y_lo, x_lo);
        if y_lo != y_hi || x_lo != x_hi {
            self.add_micro(y_lo, x_hi);
            self.add_micro(y_hi, x_lo);
            self.add_micro(y_hi, x_hi);
        }
    }

    #[inline]
    pub fn add_value(&mut self, value: Option<&Value>) {
        match value {
            None | Some(Value::Null) => {}
            Some(Value::GeoPoint(lat_m, lon_m)) => self.add_micro(*lat_m, *lon_m),
            Some(val @ Value::Json(_)) => {
                if let Some((lat, lon)) = reddb_engine::geo::recognize_geo_value(val) {
                    self.add_degrees(lat, lon);
                }
            }
            Some(Value::Float(_)) => {
                self.mark_unbounded();
            }
            Some(_) => {}
        }
    }

    #[inline]
    pub fn intersects(&self, region: &GeoQueryRegion) -> bool {
        if self.is_empty() {
            return false;
        }
        (0..4).all(|i| {
            let env_lo = unpack_min(self.0[i]);
            let env_hi = unpack_max(self.0[i]);
            env_lo <= region.max_biased[i] && env_hi >= region.min_biased[i]
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct GeoQueryRegion {
    min_biased: [u32; 4],
    max_biased: [u32; 4],
}

impl GeoQueryRegion {
    pub fn from_polygon(vertices: &[(f64, f64)]) -> Option<Self> {
        if vertices.len() < 3 {
            return None;
        }
        let mut lo = [i64::MAX; 4];
        let mut hi = [i64::MIN; 4];
        for &(lat, lon) in vertices {
            if !lat.is_finite()
                || !lon.is_finite()
                || !(-90.0..=90.0).contains(&lat)
                || !(-180.0..=180.0).contains(&lon)
            {
                return None;
            }
            let y_f = lat * 1_000_000.0;
            let x_f = lon * 1_000_000.0;
            let vals = [y_f, x_f, 2.0 * y_f - x_f, 2.0 * y_f + x_f];
            for (i, v) in vals.into_iter().enumerate() {
                lo[i] = lo[i].min((v.floor() as i64).saturating_sub(1));
                hi[i] = hi[i].max((v.ceil() as i64).saturating_add(1));
            }
        }
        Some(Self {
            min_biased: lo.map(bias_i64_clamped),
            max_biased: hi.map(bias_i64_clamped),
        })
    }

    pub fn from_bbox(min_lat: f64, min_lon: f64, max_lat: f64, max_lon: f64) -> Option<Self> {
        if !min_lat.is_finite()
            || !min_lon.is_finite()
            || !max_lat.is_finite()
            || !max_lon.is_finite()
            || min_lat > max_lat
            || min_lon > max_lon
            || min_lat < -90.0
            || max_lat > 90.0
            || min_lon < -180.0
            || max_lon > 180.0
        {
            return None;
        }
        let corners = [
            (min_lat, min_lon),
            (min_lat, max_lon),
            (max_lat, max_lon),
            (max_lat, min_lon),
        ];
        Self::from_polygon(&corners)
    }

    pub fn from_radius_km(center_lat: f64, center_lon: f64, radius_km: f64) -> Option<Self> {
        if !center_lat.is_finite()
            || !center_lon.is_finite()
            || !radius_km.is_finite()
            || radius_km <= 0.0
            || !(-90.0..=90.0).contains(&center_lat)
            || !(-180.0..=180.0).contains(&center_lon)
        {
            return None;
        }
        let ang_rad = radius_km / EARTH_RADIUS_KM + 1e-6;
        if ang_rad >= std::f64::consts::FRAC_PI_2 - 1e-3 {
            return None;
        }
        let lat_delta = ang_rad.to_degrees();
        let min_lat = center_lat - lat_delta;
        let max_lat = center_lat + lat_delta;
        if min_lat <= -89.5 || max_lat >= 89.5 {
            return None;
        }
        let cos_lat = center_lat.to_radians().cos();
        let sin_ratio = ang_rad.sin() / cos_lat;
        if !sin_ratio.is_finite() || sin_ratio >= 0.999_999 {
            return None;
        }
        let lon_delta = sin_ratio.asin().to_degrees() + 1e-4;
        let min_lon = center_lon - lon_delta;
        let max_lon = center_lon + lon_delta;
        if min_lon < -180.0 || max_lon > 180.0 {
            return None;
        }
        Self::from_bbox(min_lat, min_lon, max_lat, max_lon)
    }
}

#[inline]
const fn h3_bloom_taps(mut x: u64) -> [usize; 3] {
    x ^= x >> 30;
    x = x.wrapping_mul(0xbf58_476d_1ce4_e5b9);
    x ^= x >> 27;
    x = x.wrapping_mul(0x94d0_49bb_1331_11eb);
    x ^= x >> 31;
    [
        (x as u8) as usize,
        ((x >> 8) as u8) as usize,
        ((x >> 16) as u8) as usize,
    ]
}

#[repr(C)]
#[derive(Clone, Copy, Default, Debug, PartialEq, Eq)]
pub struct H3CellLeafBloom([u64; 4]);

const _: () = assert!(std::mem::size_of::<H3CellLeafBloom>() == 32);

impl H3CellLeafBloom {
    #[inline]
    pub const fn empty() -> Self {
        Self([0; 4])
    }

    #[inline]
    pub const fn unbounded() -> Self {
        Self([u64::MAX; 4])
    }

    #[inline]
    pub fn add_cell(&mut self, cell: u64) {
        if cell == 0 {
            self.0 = [u64::MAX; 4];
            return;
        }
        for bit in h3_bloom_taps(cell) {
            self.0[bit / 64] |= 1u64 << (bit % 64);
        }
    }

    #[inline]
    pub fn add_value(&mut self, value: Option<&Value>) {
        match value {
            None | Some(Value::Null) => {}
            Some(Value::UnsignedInteger(cell)) => self.add_cell(*cell),
            Some(Value::Integer(cell)) if *cell > 0 => self.add_cell(*cell as u64),
            Some(Value::BigInt(cell)) if *cell > 0 => self.add_cell(*cell as u64),
            Some(_) => *self = Self::unbounded(),
        }
    }

    #[inline]
    pub fn may_contain(&self, cell: u64) -> bool {
        h3_bloom_taps(cell)
            .into_iter()
            .all(|bit| (self.0[bit / 64] & (1u64 << (bit % 64))) != 0)
    }

    #[inline]
    pub fn may_contain_any(&self, cells: &[u64]) -> bool {
        cells.iter().any(|&c| self.may_contain(c))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use reddb_engine::geo::{haversine_km, point_in_polygon_even_odd};

    #[test]
    fn structs_are_exactly_32_bytes() {
        assert_eq!(std::mem::size_of::<GeoPageEnvelope>(), 32);
        assert_eq!(std::mem::size_of::<H3CellLeafBloom>(), 32);
    }

    #[test]
    fn eight_sided_envelope_prunes_diagonal_two_city_clusters_where_bbox_fails() {
        let mut env = GeoPageEnvelope::empty();
        env.add_degrees(-23.40, -46.80);
        env.add_degrees(-23.70, -46.45);

        let query_ne =
            GeoQueryRegion::from_bbox(-23.44, -46.49, -23.41, -46.46).expect("valid NE query box");

        assert!(unpack_min(env.0[0]) <= query_ne.max_biased[0]);
        assert!(unpack_max(env.0[0]) >= query_ne.min_biased[0]);
        assert!(unpack_min(env.0[1]) <= query_ne.max_biased[1]);
        assert!(unpack_max(env.0[1]) >= query_ne.min_biased[1]);
        assert!(
            !env.intersects(&query_ne),
            "8-sided convex envelope must prune diagonal off-corridor leaf"
        );

        let query_nw =
            GeoQueryRegion::from_bbox(-23.42, -46.82, -23.38, -46.78).expect("valid NW query box");
        assert!(env.intersects(&query_nw));
    }

    #[test]
    fn hollow_surrounding_clusters_remain_conservative_with_zero_false_negatives() {
        let mut env = GeoPageEnvelope::empty();
        env.add_degrees(-23.40, -46.80);
        env.add_degrees(-23.40, -46.45);
        env.add_degrees(-23.70, -46.80);
        env.add_degrees(-23.70, -46.45);
        let center = GeoQueryRegion::from_bbox(-23.56, -46.64, -23.54, -46.62).expect("center");
        assert!(env.intersects(&center));
    }

    #[test]
    fn randomized_100k_inclusion_probes_have_zero_false_negatives() {
        let mut rng = 0x517c_c1b7_2722_0a95u64;
        let mut next_u64 = || {
            rng ^= rng << 13;
            rng ^= rng >> 7;
            rng ^= rng << 17;
            rng
        };

        let poly = [
            (-23.560, -46.645),
            (-23.540, -46.650),
            (-23.535, -46.625),
            (-23.550, -46.630),
            (-23.562, -46.620),
        ];
        let poly_region = GeoQueryRegion::from_polygon(&poly).expect("polygon region");

        let radius_cases = [
            (-23.5505, -46.6333, 5.0),
            (0.0, 0.0, 25.0),
            (59.9139, 10.7522, 15.0),
            (-54.8019, -68.3030, 12.0),
        ];
        let radius_regions: Vec<_> = radius_cases
            .iter()
            .map(|&(lat, lon, r)| GeoQueryRegion::from_radius_km(lat, lon, r).expect("radius"))
            .collect();

        for i in 0..100_000usize {
            let (lat, lon) = if i < 25_000 {
                let dy = ((next_u64() % 100_000) as f64 / 1_000_000.0) - 0.05;
                let dx = ((next_u64() % 100_000) as f64 / 1_000_000.0) - 0.05;
                (-23.55 + dy, -46.635 + dx)
            } else {
                let (clat, clon, _) = radius_cases[i % radius_cases.len()];
                let dy = ((next_u64() % 1_000_000) as f64 / 1_000_000.0) - 0.5;
                let dx = ((next_u64() % 2_000_000) as f64 / 1_000_000.0) - 1.0;
                (
                    (clat + dy).clamp(-89.0, 89.0),
                    (clon + dx).clamp(-179.0, 179.0),
                )
            };

            let mut env = GeoPageEnvelope::empty();
            env.add_degrees(lat, lon);

            if point_in_polygon_even_odd(lat, lon, &poly) {
                assert!(
                    env.intersects(&poly_region),
                    "FALSE NEGATIVE on polygon for ({lat}, {lon})"
                );
            }
            for ((clat, clon, r_km), region) in radius_cases.iter().zip(radius_regions.iter()) {
                if haversine_km(*clat, *clon, lat, lon) <= *r_km {
                    assert!(
                        env.intersects(region),
                        "FALSE NEGATIVE on radius ({clat},{clon},{r_km}km) for ({lat},{lon})"
                    );
                }
            }
        }

        assert!(GeoQueryRegion::from_radius_km(0.0, 179.95, 20.0).is_none());
        assert!(GeoQueryRegion::from_radius_km(89.9, 0.0, 50.0).is_none());
        assert!(GeoQueryRegion::from_radius_km(0.0, 0.0, -1.0).is_none());
        assert!(GeoQueryRegion::from_radius_km(f64::NAN, 0.0, 5.0).is_none());
    }

    #[test]
    fn h3_leaf_bloom_reuses_stored_cells_and_saturates_safely() {
        let sp = crate::geo::h3::lat_lng_to_cell(-23.5505, -46.6333, 7);
        let rj = crate::geo::h3::lat_lng_to_cell(-22.9068, -43.1729, 7);
        let ny = crate::geo::h3::lat_lng_to_cell(40.7128, -74.0060, 7);
        assert!(crate::geo::h3::is_valid_cell(sp));
        assert!(!crate::geo::h3::is_valid_cell(42));

        let mut bloom = H3CellLeafBloom::empty();
        bloom.add_value(Some(&Value::Integer(sp as i64)));
        bloom.add_value(Some(&Value::UnsignedInteger(rj)));
        bloom.add_value(Some(&Value::Null));
        bloom.add_value(None);
        assert!(bloom.may_contain(sp));
        assert!(bloom.may_contain(rj));
        assert!(bloom.may_contain_any(&[ny, sp]));
        assert!(!bloom.may_contain(ny));

        bloom.add_value(Some(&Value::text("unexpected".to_string())));
        assert!(bloom.may_contain(ny));
    }

    #[test]
    fn rollback_switch_override_toggles_geo_envelope_enabled() {
        let _lock = geo_envelope_override_lock();
        {
            let _off = ScopedGeoEnvelopeOverride::force(false);
            assert!(!geo_envelope_enabled());
            assert!(!geo_envelope_stats_snapshot().enabled);
        }
        {
            let _on = ScopedGeoEnvelopeOverride::force(true);
            assert!(geo_envelope_enabled());
            assert!(geo_envelope_stats_snapshot().enabled);
        }
    }
}
