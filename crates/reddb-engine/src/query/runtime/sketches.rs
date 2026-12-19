//! Portable statistical sketches backing Tier B SQL analytics (ADR 0087):
//! - [`HyperLogLog`]: constant-memory approximate distinct count + mergeable HLL state.
//! - [`TDigest`]: Dunning-Ertl merging approximate quantiles + mergeable binary state.
//! - [`SpaceSavingTopK`]: bounded-memory heavy-hitter frequency sketch for `APPROX_TOP_K`.

use std::collections::HashMap;

const DEFAULT_HLL_PRECISION: u8 = 14;
const MIN_HLL_PRECISION: u8 = 4;
const MAX_HLL_PRECISION: u8 = 18;

const DEFAULT_TDIGEST_COMPRESSION: f64 = 100.0;
const TDIGEST_MAGIC: &[u8; 4] = b"RTD1";
const TOPK_MAGIC: &[u8; 4] = b"RTK1";
const DEFAULT_TOPK_CAPACITY: usize = 256;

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

    pub fn merge(&mut self, other: &Self) {
        if self.precision != other.precision {
            return;
        }
        for (dst, &src) in self.registers.iter_mut().zip(other.registers.iter()) {
            if src > *dst {
                *dst = src;
            }
        }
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
}
