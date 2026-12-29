//! Portable statistical sketches backing Tier B SQL analytics (ADR 0087):
//! - [`HyperLogLog`]: constant-memory approximate distinct count + mergeable HLL state.
//! - [`TDigest`]: Dunning-Ertl merging approximate quantiles + mergeable binary state.
//! - [`SpaceSavingTopK`]: bounded-memory heavy-hitter frequency sketch for `APPROX_TOP_K`.

use std::collections::HashMap;
use std::fmt;

const DEFAULT_HLL_PRECISION: u8 = 14;
const MIN_HLL_PRECISION: u8 = 4;
const MAX_HLL_PRECISION: u8 = 18;

const DEFAULT_TDIGEST_COMPRESSION: f64 = 100.0;
const TDIGEST_MAGIC: &[u8; 4] = b"RTD1";
const TOPK_MAGIC: &[u8; 4] = b"RTK1";
const DEFAULT_TOPK_CAPACITY: usize = 256;

/// Error returned when two sketches cannot be merged safely.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SketchMergeError {
    IncompatiblePrecision {
        left_precision: u8,
        right_precision: u8,
    },
}

impl fmt::Display for SketchMergeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::IncompatiblePrecision {
                left_precision,
                right_precision,
            } => write!(
                f,
                "incompatible HLL precision: left={left_precision}, right={right_precision}"
            ),
        }
    }
}

impl std::error::Error for SketchMergeError {}

/// HyperLogLog cardinality estimator (binary-compatible with `reddb-server` standalone HLLs).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HyperLogLog {
    precision: u8,
    registers: Vec<u8>,
}

impl Default for HyperLogLog {
    fn default() -> Self {
        Self::new()
    }
}

impl HyperLogLog {
    pub fn new() -> Self {
        Self::with_precision(DEFAULT_HLL_PRECISION).expect("default HLL precision is valid")
    }

    pub fn with_precision(precision: u8) -> Option<Self> {
        if !(MIN_HLL_PRECISION..=MAX_HLL_PRECISION).contains(&precision) {
            return None;
        }
        Some(Self {
            precision,
            registers: vec![0u8; 1usize << precision],
        })
    }

    pub fn precision(&self) -> u8 {
        self.precision
    }

    pub fn add(&mut self, data: &[u8]) {
        let hash = Self::hash(data);
        let precision = self.precision as u32;
        let index = (hash >> (64 - precision)) as usize;
        let remaining = (hash << precision) | (1 << (precision - 1));
        let rho = remaining.leading_zeros() as u8 + 1;
        if rho > self.registers[index] {
            self.registers[index] = rho;
        }
    }

    pub fn count(&self) -> u64 {
        let m = self.registers.len() as f64;
        let alpha = 0.7213 / (1.0 + 1.079 / m);
        let mut sum = 0.0f64;
        let mut zeros = 0u32;
        for &reg in &self.registers {
            sum += 2.0f64.powi(-(reg as i32));
            if reg == 0 {
                zeros += 1;
            }
        }
        let raw_estimate = alpha * m * m / sum;
        if raw_estimate <= 2.5 * m && zeros > 0 {
            let lc = m * (m / zeros as f64).ln();
            return lc as u64;
        }
        let two_pow_64 = 2.0f64.powi(64);
        if raw_estimate > two_pow_64 / 30.0 {
            let corrected = -two_pow_64 * (1.0 - raw_estimate / two_pow_64).ln();
            return corrected as u64;
        }
        raw_estimate as u64
    }

    /// Fail-closed HLL merge: rejects mismatched precision instead of silently ignoring updates.
    pub fn try_merge(&mut self, other: &Self) -> Result<(), SketchMergeError> {
        if self.precision != other.precision {
            return Err(SketchMergeError::IncompatiblePrecision {
                left_precision: self.precision,
                right_precision: other.precision,
            });
        }
        assert_eq!(
            self.registers.len(),
            other.registers.len(),
            "invariant: HLLs with equal precision must have identical register counts"
        );
        for (dst, &src) in self.registers.iter_mut().zip(other.registers.iter()) {
            if src > *dst {
                *dst = src;
            }
        }
        Ok(())
    }

    pub fn merge(&mut self, other: &Self) {
        let _ = self.try_merge(other);
    }

    pub fn as_bytes(&self) -> &[u8] {
        &self.registers
    }

    pub fn from_bytes(bytes: Vec<u8>) -> Option<Self> {
        let precision = bytes.len().checked_ilog2()? as u8;
        if 1usize << precision != bytes.len()
            || !(MIN_HLL_PRECISION..=MAX_HLL_PRECISION).contains(&precision)
        {
            return None;
        }
        Some(Self {
            precision,
            registers: bytes,
        })
    }

    fn hash(data: &[u8]) -> u64 {
        let mut hash = 0xcbf29ce484222325u64;
        for &byte in data {
            hash ^= byte as u64;
            hash = hash.wrapping_mul(0x100000001b3);
        }
        hash ^= hash >> 33;
        hash = hash.wrapping_mul(0xff51afd7ed558ccd);
        hash ^= hash >> 33;
        hash = hash.wrapping_mul(0xc4ceb9fe1a85ec53);
        hash ^= hash >> 33;
        hash
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
struct Centroid {
    mean: f64,
    weight: f64,
}

/// Merging T-Digest approximate quantile estimator with compact binary serialization.
#[derive(Debug, Clone)]
pub struct TDigest {
    compression: f64,
    centroids: Vec<Centroid>,
    buffer: Vec<Centroid>,
    buffer_limit: usize,
    total_weight: f64,
    min: f64,
    max: f64,
}

impl Default for TDigest {
    fn default() -> Self {
        Self::with_compression(DEFAULT_TDIGEST_COMPRESSION)
    }
}

impl TDigest {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_compression(compression: f64) -> Self {
        let c = compression.max(10.0);
        Self {
            compression: c,
            centroids: Vec::new(),
            buffer: Vec::new(),
            buffer_limit: (6.0 * c) as usize + 10,
            total_weight: 0.0,
            min: f64::INFINITY,
            max: f64::NEG_INFINITY,
        }
    }

    pub fn is_empty(&self) -> bool {
        self.total_weight == 0.0
    }

    pub fn add(&mut self, value: f64) {
        self.add_weighted(value, 1.0);
    }

    pub fn add_weighted(&mut self, value: f64, weight: f64) {
        if !value.is_finite() || weight <= 0.0 {
            return;
        }
        self.buffer.push(Centroid {
            mean: value,
            weight,
        });
        self.total_weight += weight;
        if value < self.min {
            self.min = value;
        }
        if value > self.max {
            self.max = value;
        }
        if self.buffer.len() >= self.buffer_limit {
            self.flush();
        }
    }

    fn flush(&mut self) {
        if self.buffer.is_empty() {
            return;
        }
        let mut merged = Vec::with_capacity(self.centroids.len() + self.buffer.len());
        merged.extend_from_slice(&self.centroids);
        merged.extend_from_slice(&self.buffer);
        merged.sort_by(|a, b| {
            a.mean
                .partial_cmp(&b.mean)
                .unwrap_or(std::cmp::Ordering::Equal)
        });
        self.centroids = compact_centroids(&merged, self.compression, self.total_weight);
        self.buffer.clear();
    }

    pub fn merge(&mut self, other: &Self) {
        if other.is_empty() {
            return;
        }
        self.total_weight += other.total_weight;
        if other.min < self.min {
            self.min = other.min;
        }
        if other.max > self.max {
            self.max = other.max;
        }
        self.buffer.extend_from_slice(&other.centroids);
        self.buffer.extend_from_slice(&other.buffer);
        self.flush();
    }

    pub fn quantile(&self, q: f64) -> Option<f64> {
        if self.is_empty() {
            return None;
        }
        let mut snapshot = self.clone();
        snapshot.flush();
        if snapshot.centroids.is_empty() {
            return Some(snapshot.min);
        }
        if q <= 0.0 {
            return Some(snapshot.min);
        }
        if q >= 1.0 {
            return Some(snapshot.max);
        }
        let target = q * snapshot.total_weight;
        let mut cumulative = 0.0;
        let mut prev: Option<(f64, f64)> = None;
        for c in &snapshot.centroids {
            let next = cumulative + c.weight;
            if target <= next {
                if let Some((pm, pc)) = prev {
                    let span = cumulative - pc;
                    if span <= 0.0 {
                        return Some(c.mean);
                    }
                    let frac = ((target - pc) / span).clamp(0.0, 1.0);
                    return Some(pm + (c.mean - pm) * frac);
                }
                return Some(c.mean);
            }
            cumulative = next;
            prev = Some((c.mean, cumulative));
        }
        Some(snapshot.max)
    }

    /// Encode flushed digest state to a portable binary blob (`RTD1` framing).
    pub fn to_bytes(&self) -> Vec<u8> {
        let mut snapshot = self.clone();
        snapshot.flush();
        let n = snapshot.centroids.len() as u32;
        let mut out = Vec::with_capacity(4 + 32 + 4 + snapshot.centroids.len() * 16);
        out.extend_from_slice(TDIGEST_MAGIC);
        out.extend_from_slice(&snapshot.compression.to_le_bytes());
        out.extend_from_slice(&snapshot.total_weight.to_le_bytes());
        out.extend_from_slice(&snapshot.min.to_le_bytes());
        out.extend_from_slice(&snapshot.max.to_le_bytes());
        out.extend_from_slice(&n.to_le_bytes());
        for c in &snapshot.centroids {
            out.extend_from_slice(&c.mean.to_le_bytes());
            out.extend_from_slice(&c.weight.to_le_bytes());
        }
        out
    }

    /// Decode a binary T-Digest blob produced by [`Self::to_bytes`].
    pub fn from_bytes(bytes: &[u8]) -> Option<Self> {
        if bytes.len() < 40 || &bytes[0..4] != TDIGEST_MAGIC {
            return None;
        }
        let compression = f64::from_le_bytes(bytes[4..12].try_into().ok()?);
        let total_weight = f64::from_le_bytes(bytes[12..20].try_into().ok()?);
        let min = f64::from_le_bytes(bytes[20..28].try_into().ok()?);
        let max = f64::from_le_bytes(bytes[28..36].try_into().ok()?);
        let count = u32::from_le_bytes(bytes[36..40].try_into().ok()?) as usize;
        let expected_len = 40usize.checked_add(count.checked_mul(16)?)?;
        if bytes.len() != expected_len || !compression.is_finite() || compression <= 0.0 {
            return None;
        }
        let mut centroids = Vec::with_capacity(count);
        let mut offset = 40;
        for _ in 0..count {
            let mean = f64::from_le_bytes(bytes[offset..offset + 8].try_into().ok()?);
            let weight = f64::from_le_bytes(bytes[offset + 8..offset + 16].try_into().ok()?);
            if !mean.is_finite() || !weight.is_finite() || weight <= 0.0 {
                return None;
            }
            centroids.push(Centroid { mean, weight });
            offset += 16;
        }
        let c = compression.max(10.0);
        Some(Self {
            compression: c,
            centroids,
            buffer: Vec::new(),
            buffer_limit: (6.0 * c) as usize + 10,
            total_weight,
            min,
            max,
        })
    }
}

fn compact_centroids(sorted: &[Centroid], compression: f64, total: f64) -> Vec<Centroid> {
    if sorted.is_empty() || total <= 0.0 {
        return Vec::new();
    }
    let mut out: Vec<Centroid> = Vec::with_capacity((compression * 2.0) as usize);
    let mut current = sorted[0];
    let mut weight_so_far = 0.0;
    for &c in &sorted[1..] {
        let proposed_weight = current.weight + c.weight;
        let q = (weight_so_far + proposed_weight / 2.0) / total;
        let limit = (4.0 * total * q * (1.0 - q) / compression).max(1.0);
        if proposed_weight <= limit {
            current.mean = (current.mean * current.weight + c.mean * c.weight) / proposed_weight;
            current.weight = proposed_weight;
        } else {
            out.push(current);
            weight_so_far += current.weight;
            current = c;
        }
    }
    out.push(current);
    out
}

/// Bounded-memory Space-Saving heavy-hitter frequency sketch backing `APPROX_TOP_K`.
#[derive(Debug, Clone)]
pub struct SpaceSavingTopK {
    capacity: usize,
    counts: HashMap<String, u64>,
}

impl Default for SpaceSavingTopK {
    fn default() -> Self {
        Self::with_capacity(DEFAULT_TOPK_CAPACITY)
    }
}

impl SpaceSavingTopK {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_capacity(capacity: usize) -> Self {
        Self {
            capacity: capacity.max(16),
            counts: HashMap::new(),
        }
    }

    pub fn add(&mut self, item: String, count: u64) {
        if count == 0 {
            return;
        }
        if let Some(existing) = self.counts.get_mut(&item) {
            *existing = existing.saturating_add(count);
            return;
        }
        if self.counts.len() < self.capacity {
            self.counts.insert(item, count);
            return;
        }
        // Evict the minimum-count entry and carry over its count (Space-Saving).
        if let Some((min_key, min_val)) = self
            .counts
            .iter()
            .min_by(|(ka, va), (kb, vb)| va.cmp(vb).then_with(|| kb.cmp(ka)))
            .map(|(k, &v)| (k.clone(), v))
        {
            self.counts.remove(&min_key);
            self.counts.insert(item, min_val.saturating_add(count));
        }
    }

    pub fn merge(&mut self, other: &Self) {
        for (item, &count) in &other.counts {
            self.add(item.clone(), count);
        }
    }

    pub fn top_k(&self, k: usize) -> Vec<(String, u64)> {
        let mut entries: Vec<(String, u64)> =
            self.counts.iter().map(|(k, &v)| (k.clone(), v)).collect();
        entries.sort_by(|(ka, va), (kb, vb)| vb.cmp(va).then_with(|| ka.cmp(kb)));
        entries.truncate(k);
        entries
    }

    pub fn to_bytes(&self) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend_from_slice(TOPK_MAGIC);
        out.extend_from_slice(&(self.capacity as u32).to_le_bytes());
        out.extend_from_slice(&(self.counts.len() as u32).to_le_bytes());
        for (item, &count) in &self.counts {
            let b = item.as_bytes();
            out.extend_from_slice(&(b.len() as u32).to_le_bytes());
            out.extend_from_slice(b);
            out.extend_from_slice(&count.to_le_bytes());
        }
        out
    }

    pub fn from_bytes(bytes: &[u8]) -> Option<Self> {
        if bytes.len() < 12 || &bytes[0..4] != TOPK_MAGIC {
            return None;
        }
        let capacity = u32::from_le_bytes(bytes[4..8].try_into().ok()?) as usize;
        let len = u32::from_le_bytes(bytes[8..12].try_into().ok()?) as usize;
        let mut offset = 12;
        let mut counts = HashMap::with_capacity(len.min(capacity.max(16)));
        for _ in 0..len {
            if offset + 4 > bytes.len() {
                return None;
            }
            let slen = u32::from_le_bytes(bytes[offset..offset + 4].try_into().ok()?) as usize;
            offset += 4;
            if offset + slen + 8 > bytes.len() {
                return None;
            }
            let item = std::str::from_utf8(&bytes[offset..offset + slen])
                .ok()?
                .to_string();
            offset += slen;
            let count = u64::from_le_bytes(bytes[offset..offset + 8].try_into().ok()?);
            offset += 8;
            counts.insert(item, count);
        }
        Some(Self {
            capacity: capacity.max(16),
            counts,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hll_roundtrip_and_merge_match_union() {
        let mut a = HyperLogLog::new();
        let mut b = HyperLogLog::new();
        for i in 0..500u64 {
            a.add(format!("user-{i}").as_bytes());
        }
        for i in 250..750u64 {
            b.add(format!("user-{i}").as_bytes());
        }
        let mut merged = HyperLogLog::from_bytes(a.as_bytes().to_vec()).unwrap();
        let b2 = HyperLogLog::from_bytes(b.as_bytes().to_vec()).unwrap();
        merged.merge(&b2);
        let est = merged.count();
        assert!(
            (720..=780).contains(&est),
            "expected ~750 distinct users, got {est}"
        );
    }

    #[test]
    fn tdigest_binary_roundtrip_and_merge() {
        let mut a = TDigest::new();
        let mut b = TDigest::new();
        for i in 1..=500 {
            a.add(i as f64);
        }
        for i in 501..=1000 {
            b.add(i as f64);
        }
        let mut merged = TDigest::from_bytes(&a.to_bytes()).unwrap();
        let b2 = TDigest::from_bytes(&b.to_bytes()).unwrap();
        merged.merge(&b2);
        let p50 = merged.quantile(0.50).unwrap();
        let p99 = merged.quantile(0.99).unwrap();
        assert!((480.0..=520.0).contains(&p50), "p50={p50}");
        assert!((975.0..=1000.0).contains(&p99), "p99={p99}");
    }

    #[test]
    fn topk_tracks_heavy_hitters_and_merges() {
        let mut a = SpaceSavingTopK::new();
        let mut b = SpaceSavingTopK::new();
        for _ in 0..50 {
            a.add("BR".into(), 1);
        }
        for _ in 0..30 {
            a.add("US".into(), 1);
        }
        for _ in 0..40 {
            b.add("US".into(), 1);
        }
        for _ in 0..10 {
            b.add("DE".into(), 1);
        }
        let mut merged = SpaceSavingTopK::from_bytes(&a.to_bytes()).unwrap();
        merged.merge(&SpaceSavingTopK::from_bytes(&b.to_bytes()).unwrap());
        let top = merged.top_k(2);
        assert_eq!(top, vec![("US".to_string(), 70), ("BR".to_string(), 50)]);
    }

    #[test]
    fn hll_empty_single_precision_bounds_and_corrupt_decode() {
        let empty = HyperLogLog::new();
        assert_eq!(empty.count(), 0);
        let decoded_empty = HyperLogLog::from_bytes(empty.as_bytes().to_vec()).unwrap();
        assert_eq!(decoded_empty, empty);
        assert_eq!(decoded_empty.count(), 0);

        let mut single = HyperLogLog::new();
        single.add(b"only-user");
        assert_eq!(single.count(), 1);

        let mut empty_plus_single = HyperLogLog::new();
        empty_plus_single.merge(&single);
        assert_eq!(empty_plus_single, single);
        assert_eq!(empty_plus_single.count(), 1);

        let mut single_plus_empty = single.clone();
        single_plus_empty.merge(&empty);
        assert_eq!(single_plus_empty, single);

        // Precision bounds: [4..=18]
        assert!(HyperLogLog::with_precision(3).is_none());
        assert!(HyperLogLog::with_precision(19).is_none());
        assert_eq!(HyperLogLog::with_precision(4).unwrap().precision(), 4);
        assert_eq!(HyperLogLog::with_precision(18).unwrap().precision(), 18);

        // Mismatched precision merge is a safe no-op.
        let mut p10 = HyperLogLog::with_precision(10).unwrap();
        p10.add(b"a");
        let before = p10.clone();
        let mut p12 = HyperLogLog::with_precision(12).unwrap();
        p12.add(b"b");
        p10.merge(&p12);
        assert_eq!(p10, before);

        // Corrupt / truncated / non-power-of-two byte buffers return None cleanly.
        assert!(HyperLogLog::from_bytes(Vec::new()).is_none());
        assert!(HyperLogLog::from_bytes(vec![0u8; 8]).is_none()); // precision 3 (< MIN)
        assert!(HyperLogLog::from_bytes(vec![0u8; 100]).is_none()); // not power of two
        assert!(HyperLogLog::from_bytes(vec![0u8; 1 << 19]).is_none()); // precision 19 (> MAX)
    }

    #[test]
    fn hll_merge_is_associative_commutative_and_idempotent() {
        let mut a = HyperLogLog::with_precision(12).unwrap();
        let mut b = HyperLogLog::with_precision(12).unwrap();
        let mut c = HyperLogLog::with_precision(12).unwrap();
        for i in 0..300u64 {
            a.add(format!("u-{i}").as_bytes());
        }
        for i in 150..450u64 {
            b.add(format!("u-{i}").as_bytes());
        }
        for i in 300..600u64 {
            c.add(format!("u-{i}").as_bytes());
        }

        // Commutativity: merge(a, b) == merge(b, a)
        let mut ab = a.clone();
        ab.merge(&b);
        let mut ba = b.clone();
        ba.merge(&a);
        assert_eq!(ab, ba);

        // Associativity: merge(merge(a, b), c) == merge(a, merge(b, c))
        let mut ab_c = ab.clone();
        ab_c.merge(&c);

        let mut bc = b.clone();
        bc.merge(&c);
        let mut a_bc = a.clone();
        a_bc.merge(&bc);
        assert_eq!(ab_c, a_bc);

        // Idempotence: merge(a, a) == a
        let mut aa = a.clone();
        aa.merge(&a);
        assert_eq!(aa, a);
    }

    #[test]
    fn tdigest_empty_single_extremes_and_corrupt_decode() {
        let empty = TDigest::new();
        assert!(empty.is_empty());
        assert_eq!(empty.quantile(0.5), None);
        let decoded_empty = TDigest::from_bytes(&empty.to_bytes()).unwrap();
        assert!(decoded_empty.is_empty());
        assert_eq!(decoded_empty.quantile(0.5), None);

        // Non-finite values and non-positive weights are ignored.
        let mut filtered = TDigest::new();
        filtered.add(f64::NAN);
        filtered.add(f64::INFINITY);
        filtered.add(f64::NEG_INFINITY);
        filtered.add_weighted(10.0, 0.0);
        filtered.add_weighted(10.0, -2.5);
        assert!(filtered.is_empty());

        // Single element + empty merge identity.
        let mut single = TDigest::new();
        single.add(42.5);
        assert!(!single.is_empty());
        assert_eq!(single.quantile(0.0), Some(42.5));
        assert_eq!(single.quantile(0.5), Some(42.5));
        assert_eq!(single.quantile(1.0), Some(42.5));
        assert_eq!(single.quantile(-1.0), Some(42.5));
        assert_eq!(single.quantile(2.0), Some(42.5));

        let mut empty_plus_single = TDigest::new();
        empty_plus_single.merge(&single);
        assert_eq!(empty_plus_single.quantile(0.5), Some(42.5));

        let mut single_plus_empty = single.clone();
        single_plus_empty.merge(&empty);
        assert_eq!(single_plus_empty.quantile(0.5), Some(42.5));

        // Corrupt / truncated binary blobs return None cleanly.
        assert!(TDigest::from_bytes(&[]).is_none());
        assert!(TDigest::from_bytes(b"NOPE").is_none());
        let valid = single.to_bytes();
        assert!(TDigest::from_bytes(&valid[..20]).is_none()); // truncated header
        assert!(TDigest::from_bytes(&valid[..valid.len() - 4]).is_none()); // truncated centroid
        let mut trailing = valid.clone();
        trailing.push(0xAA);
        assert!(TDigest::from_bytes(&trailing).is_none()); // trailing byte

        let mut bad_magic = valid.clone();
        bad_magic[0] = b'X';
        assert!(TDigest::from_bytes(&bad_magic).is_none());

        let mut zero_compression = valid.clone();
        zero_compression[4..12].copy_from_slice(&0.0f64.to_le_bytes());
        assert!(TDigest::from_bytes(&zero_compression).is_none());

        let mut nan_mean = valid.clone();
        nan_mean[40..48].copy_from_slice(&f64::NAN.to_le_bytes());
        assert!(TDigest::from_bytes(&nan_mean).is_none());

        let mut zero_weight = valid;
        zero_weight[48..56].copy_from_slice(&0.0f64.to_le_bytes());
        assert!(TDigest::from_bytes(&zero_weight).is_none());
    }

    #[test]
    fn tdigest_merge_associativity_and_commutativity() {
        let mut a = TDigest::new();
        let mut b = TDigest::new();
        let mut c = TDigest::new();
        let mut direct = TDigest::new();
        for i in 1..=300 {
            a.add(i as f64);
            direct.add(i as f64);
        }
        for i in 301..=600 {
            b.add(i as f64);
            direct.add(i as f64);
        }
        for i in 601..=900 {
            c.add(i as f64);
            direct.add(i as f64);
        }

        // Commutativity: merge(a, b) vs merge(b, a)
        let mut ab = a.clone();
        ab.merge(&b);
        let mut ba = b.clone();
        ba.merge(&a);
        for q in [0.0, 0.25, 0.5, 0.75, 0.95, 1.0] {
            let lhs = ab.quantile(q).unwrap();
            let rhs = ba.quantile(q).unwrap();
            assert!(
                (lhs - rhs).abs() <= 2.0,
                "commutativity drift at q={q}: lhs={lhs}, rhs={rhs}"
            );
        }

        // Associativity: merge(merge(a, b), c) vs merge(a, merge(b, c)) vs direct
        let mut ab_c = ab.clone();
        ab_c.merge(&c);

        let mut bc = b.clone();
        bc.merge(&c);
        let mut a_bc = a.clone();
        a_bc.merge(&bc);

        assert_eq!(ab_c.quantile(0.0), Some(1.0));
        assert_eq!(a_bc.quantile(0.0), Some(1.0));
        assert_eq!(ab_c.quantile(1.0), Some(900.0));
        assert_eq!(a_bc.quantile(1.0), Some(900.0));
        for q in [0.1, 0.5, 0.9, 0.99] {
            let v1 = ab_c.quantile(q).unwrap();
            let v2 = a_bc.quantile(q).unwrap();
            let v_direct = direct.quantile(q).unwrap();
            assert!(
                (v1 - v2).abs() <= 5.0,
                "associativity drift at q={q}: ab_c={v1}, a_bc={v2}"
            );
            assert!(
                (v1 - v_direct).abs() <= 10.0,
                "merged vs direct drift at q={q}: merged={v1}, direct={v_direct}"
            );
        }
    }

    #[test]
    fn topk_empty_single_tiebreak_eviction_merge_and_corrupt_decode() {
        let mut empty = SpaceSavingTopK::new();
        assert!(empty.top_k(5).is_empty());
        empty.add("ignored".into(), 0);
        assert!(empty.top_k(5).is_empty());
        let decoded_empty = SpaceSavingTopK::from_bytes(&empty.to_bytes()).unwrap();
        assert!(decoded_empty.top_k(5).is_empty());

        // Single element + tie-breaking (lexicographical ascending on equal counts).
        let mut tied = SpaceSavingTopK::new();
        tied.add("charlie".into(), 10);
        tied.add("alpha".into(), 10);
        tied.add("bravo".into(), 10);
        assert_eq!(
            tied.top_k(3),
            vec![
                ("alpha".to_string(), 10),
                ("bravo".to_string(), 10),
                ("charlie".to_string(), 10),
            ]
        );

        // Associativity and commutativity for merges within capacity.
        let mut a = SpaceSavingTopK::new();
        a.add("x".into(), 5);
        a.add("y".into(), 3);
        let mut b = SpaceSavingTopK::new();
        b.add("y".into(), 4);
        b.add("z".into(), 2);
        let mut c = SpaceSavingTopK::new();
        c.add("x".into(), 2);
        c.add("z".into(), 6);

        let mut ab = a.clone();
        ab.merge(&b);
        let mut ba = b.clone();
        ba.merge(&a);
        assert_eq!(ab.top_k(10), ba.top_k(10));

        let mut ab_c = ab;
        ab_c.merge(&c);
        let mut bc = b;
        bc.merge(&c);
        let mut a_bc = a;
        a_bc.merge(&bc);
        assert_eq!(ab_c.top_k(10), a_bc.top_k(10));
        assert_eq!(
            ab_c.top_k(3),
            vec![
                ("z".to_string(), 8),
                ("x".to_string(), 7),
                ("y".to_string(), 7),
            ]
        );

        // Bounded eviction preserves heavy hitters when distinct items exceed capacity.
        let mut bounded = SpaceSavingTopK::with_capacity(16);
        bounded.add("heavy_1".into(), 500);
        bounded.add("heavy_2".into(), 300);
        bounded.add("heavy_3".into(), 200);
        for i in 0..40 {
            bounded.add(format!("noise_{i}"), 1);
        }
        let top3 = bounded.top_k(3);
        assert_eq!(
            top3.iter().map(|(k, _)| k.as_str()).collect::<Vec<_>>(),
            vec!["heavy_1", "heavy_2", "heavy_3"]
        );

        // Corrupt / truncated binary blobs return None cleanly.
        assert!(SpaceSavingTopK::from_bytes(&[]).is_none());
        assert!(SpaceSavingTopK::from_bytes(b"BAD!").is_none());
        let valid = tied.to_bytes();
        assert!(SpaceSavingTopK::from_bytes(&valid[..8]).is_none()); // truncated header
        assert!(SpaceSavingTopK::from_bytes(&valid[..valid.len() - 4]).is_none()); // truncated entry
        let mut bad_utf8 = Vec::new();
        bad_utf8.extend_from_slice(TOPK_MAGIC);
        bad_utf8.extend_from_slice(&16u32.to_le_bytes()); // capacity
        bad_utf8.extend_from_slice(&1u32.to_le_bytes()); // len = 1
        bad_utf8.extend_from_slice(&2u32.to_le_bytes()); // slen = 2
        bad_utf8.extend_from_slice(&[0xFF, 0xFE]); // invalid UTF-8
        bad_utf8.extend_from_slice(&1u64.to_le_bytes()); // count
        assert!(SpaceSavingTopK::from_bytes(&bad_utf8).is_none());
    }

    #[test]
    fn hll_try_merge_succeeds_on_matching_and_fails_closed_on_mismatched_precision() {
        let mut a = HyperLogLog::with_precision(12).expect("invariant: precision 12 is valid");
        let mut b = HyperLogLog::with_precision(12).expect("invariant: precision 12 is valid");
        for i in 0..400u64 {
            a.add(format!("org-{i}").as_bytes());
        }
        for i in 200..600u64 {
            b.add(format!("org-{i}").as_bytes());
        }
        let mut expected = a.clone();
        expected.merge(&b);
        a.try_merge(&b)
            .expect("invariant: matching HLL precisions merge cleanly");
        assert_eq!(a, expected);

        let mut p10 = HyperLogLog::with_precision(10).expect("invariant: precision 10 is valid");
        p10.add(b"region-a");
        let before = p10.clone();
        let mut p12 = HyperLogLog::with_precision(12).expect("invariant: precision 12 is valid");
        p12.add(b"region-b");

        let err = p10
            .try_merge(&p12)
            .expect_err("invariant: mismatched HLL precisions must fail closed");
        assert_eq!(
            err,
            SketchMergeError::IncompatiblePrecision {
                left_precision: 10,
                right_precision: 12,
            }
        );
        assert_eq!(p10, before);
        assert!(err.to_string().contains("left=10"));
        assert!(err.to_string().contains("right=12"));

        // Even empty sketches with mismatched precision must fail closed.
        let mut empty_p10 =
            HyperLogLog::with_precision(10).expect("invariant: precision 10 is valid");
        let empty_p12 = HyperLogLog::with_precision(12).expect("invariant: precision 12 is valid");
        assert_eq!(
            empty_p10.try_merge(&empty_p12),
            Err(SketchMergeError::IncompatiblePrecision {
                left_precision: 10,
                right_precision: 12,
            })
        );
    }
}
