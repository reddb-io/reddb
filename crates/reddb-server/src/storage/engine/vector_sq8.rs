//! Exact-Reranked `SQ8` Scalar Quantization & 4-Way Cache-Tiled SIMD Vector Engine (`M-05` / `M-19`).
//!
//! Compresses full-precision `f32` vectors into contiguous 1-byte-per-dimension
//! affine `u8` codes (**~4× smaller memory footprint & scan bandwidth** than raw
//! `f32`), evaluates candidates with a **4-way register-tiled asymmetric `f32 × u8`
//! SIMD kernel** (`AVX2 + FMA` on x86_64, `NEON` on AArch64, 4-way scalar fallback),
//! and supports two production search modes:
//!
//! 1. **Exact-Bound Search (`EXACT` mode — 100% mathematical recall):**
//!    Stores each vector's exact `||v||^2` and quantization residual norm
//!    `err_l2 = ||v - v_hat||_2` (24 B/vector sidecar). Using Cauchy-Schwarz
//!    (`|q · v - q · v_hat| <= ||q||_2 * err_l2`), computes a provable distance
//!    lower bound per vector, visits candidates in ascending approximate distance
//!    order to tighten the exact top-`k` cutoff immediately, and mathematically
//!    prunes every vector whose lower bound strictly exceeds the `k`-th exact
//!    distance (or query threshold). Every surviving candidate is exact-reranked
//!    against the stored `f32` vector, preserving exact scores and `EntityId`
//!    tie-breaking.
//! 2. **Approximate + Exact-Rerank Search (`APPROXIMATE` mode):**
//!    Scores the entire collection in 4-way tiled `SQ8`, selects the top
//!    `k * overfetch` candidates in `O(N)`, and exact-reranks them against stored
//!    `f32` vectors (automatically widening to all vectors when RLS or a metadata
//!    filter is active so post-filtering can never lose valid matches).
//!
//! Governed by [`MemoryPool::IndexMemory`] via [`VectorSq8Cache`], supports
//! graceful pressure shedding, automatic generation invalidation on writes or
//! checkpoints, an independent rollback switch (`REDDB_DISABLE_VECTOR_SQ8=1`),
//! and live Prometheus `/metrics` telemetry.

use std::cmp::Ordering;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering as AtomicOrdering};
use std::sync::{Arc, Weak};

use parking_lot::Mutex;

use super::distance::DistanceMetric;
use super::simd_distance::{dot_product_simd, simd_level};
use crate::storage::unified::SegmentManager;
use crate::storage::EntityId;

/// Minimum vector count before admitting a collection into [`VectorSq8Cache`].
/// Smaller collections are already sub-microsecond on direct `PreparedQuery` SIMD.
pub const MIN_SQ8_VECTORS: usize = 64;

/// Default overfetch multiplier for `APPROXIMATE` SQ8 + exact FP32 rerank.
pub const SQ8_APPROX_OVERFETCH: usize = 16;

/// Fallback global byte cap when no runtime memory budget is attached.
const DEFAULT_FALLBACK_BUDGET_BYTES: usize = 8 * 1024 * 1024;

/// Maximum share of `MemoryPool::IndexMemory` granted to [`VectorSq8Cache`].
const MAX_SQ8_GLOBAL_BUDGET_BYTES: usize = 64 * 1024 * 1024;

/// Minimum per-collection budget floor (unless global budget itself is smaller).
const MIN_COLLECTION_BUDGET_BYTES: usize = 4 * 1024;

// ============================================================================
// Rollback Switch (`REDDB_DISABLE_VECTOR_SQ8=1`) & Live Atomic Counters
// ============================================================================

#[cfg(test)]
static TEST_VECTOR_SQ8_OVERRIDE: std::sync::atomic::AtomicU8 = std::sync::atomic::AtomicU8::new(0);

#[cfg(test)]
static TEST_VECTOR_SQ8_OVERRIDE_LOCK: Mutex<()> = Mutex::new(());

/// Test-only scoped override for `REDDB_DISABLE_VECTOR_SQ8`.
#[cfg(test)]
pub(crate) struct ScopedVectorSq8Override {
    prev: u8,
}

#[cfg(test)]
impl ScopedVectorSq8Override {
    pub(crate) fn force(enabled: bool) -> Self {
        let val = if enabled { 2 } else { 1 };
        let prev = TEST_VECTOR_SQ8_OVERRIDE.swap(val, AtomicOrdering::SeqCst);
        Self { prev }
    }
}

#[cfg(test)]
impl Drop for ScopedVectorSq8Override {
    fn drop(&mut self) {
        TEST_VECTOR_SQ8_OVERRIDE.store(self.prev, AtomicOrdering::SeqCst);
    }
}

#[cfg(test)]
pub(crate) fn vector_sq8_override_lock() -> parking_lot::MutexGuard<'static, ()> {
    TEST_VECTOR_SQ8_OVERRIDE_LOCK.lock()
}

/// Returns `true` unless `REDDB_DISABLE_VECTOR_SQ8` is truthy (`1`, `true`, `yes`, `on`).
#[inline]
pub fn vector_sq8_enabled() -> bool {
    #[cfg(test)]
    match TEST_VECTOR_SQ8_OVERRIDE.load(AtomicOrdering::SeqCst) {
        1 => return false,
        2 => return true,
        _ => {}
    }
    static DISABLED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    !*DISABLED.get_or_init(|| {
        std::env::var("REDDB_DISABLE_VECTOR_SQ8")
            .ok()
            .is_some_and(|raw| {
                matches!(
                    raw.trim().to_ascii_lowercase().as_str(),
                    "1" | "true" | "yes" | "on"
                )
            })
    })
}

static VECTOR_SQ8_BUILDS_TOTAL: AtomicU64 = AtomicU64::new(0);
static VECTOR_SQ8_HITS_TOTAL: AtomicU64 = AtomicU64::new(0);
static VECTOR_SQ8_CANDIDATES_PRUNED_TOTAL: AtomicU64 = AtomicU64::new(0);
static VECTOR_SQ8_EXACT_RERANKS_TOTAL: AtomicU64 = AtomicU64::new(0);
static VECTOR_SQ8_EVICTIONS_TOTAL: AtomicU64 = AtomicU64::new(0);

/// Snapshot of process-wide `SQ8` vector acceleration counters for `/metrics`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct VectorSq8StatsSnapshot {
    pub enabled: bool,
    pub simd_kernel: &'static str,
    pub builds_total: u64,
    pub hits_total: u64,
    pub candidates_pruned_total: u64,
    pub exact_reranks_total: u64,
    pub evictions_total: u64,
}

pub fn vector_sq8_stats_snapshot() -> VectorSq8StatsSnapshot {
    VectorSq8StatsSnapshot {
        enabled: vector_sq8_enabled(),
        simd_kernel: simd_level().as_str(),
        builds_total: VECTOR_SQ8_BUILDS_TOTAL.load(AtomicOrdering::Relaxed),
        hits_total: VECTOR_SQ8_HITS_TOTAL.load(AtomicOrdering::Relaxed),
        candidates_pruned_total: VECTOR_SQ8_CANDIDATES_PRUNED_TOTAL.load(AtomicOrdering::Relaxed),
        exact_reranks_total: VECTOR_SQ8_EXACT_RERANKS_TOTAL.load(AtomicOrdering::Relaxed),
        evictions_total: VECTOR_SQ8_EVICTIONS_TOTAL.load(AtomicOrdering::Relaxed),
    }
}

#[inline]
pub fn record_sq8_search_stats(pruned: u64, reranked: u64) {
    VECTOR_SQ8_HITS_TOTAL.fetch_add(1, AtomicOrdering::Relaxed);
    if pruned > 0 {
        VECTOR_SQ8_CANDIDATES_PRUNED_TOTAL.fetch_add(pruned, AtomicOrdering::Relaxed);
    }
    if reranked > 0 {
        VECTOR_SQ8_EXACT_RERANKS_TOTAL.fetch_add(reranked, AtomicOrdering::Relaxed);
    }
}

/// Derive the global `VectorSq8Cache` ceiling from `MemoryPool::IndexMemory`.
#[inline]
pub fn default_vector_sq8_budget_bytes(index_memory_share: u64) -> usize {
    if index_memory_share == 0 {
        return DEFAULT_FALLBACK_BUDGET_BYTES;
    }
    let quarter = (index_memory_share / 4) as usize;
    quarter.min(MAX_SQ8_GLOBAL_BUDGET_BYTES)
}

// ============================================================================
// Compact Per-Vector SQ8 Representation & Flat Arena
// ============================================================================

/// Compact 24-byte sidecar metadata per quantized vector.
#[derive(Debug, Clone, Copy)]
pub struct Sq8Meta {
    pub entity_id: EntityId,
    pub min: f32,
    pub scale: f32,
    pub norm_sq: f32,
    /// Exact residual norm `||v - v_hat||_2` (slightly inflated for FP32 safety).
    pub err_l2: f32,
}

/// Scored candidate returned by the 4-way tiled `SQ8` distance pass.
#[derive(Debug, Clone, Copy)]
pub struct Sq8Candidate {
    pub entity_id: EntityId,
    pub approx_distance: f32,
    /// Provable lower bound on the exact full-precision distance (Cauchy-Schwarz).
    pub lower_bound: f32,
}

/// Collection generation key binding a cached [`Sq8Index`] to an exact storage state.
#[derive(Debug, Clone)]
pub struct VectorCollectionGeneration {
    /// The collection itself. The counters below repeat when a collection is
    /// dropped and created again with the same name and number of rows.
    pub source: Weak<SegmentManager>,
    pub dim: usize,
    pub count: usize,
    /// `(backing_revision, total_entities)` when the collection has paged backing.
    pub backing: Option<(u64, u64)>,
    /// `(segment_id, checkpoint_revision)` snapshot of all resident segments.
    pub segment_revisions: Vec<(u64, u64)>,
}

impl PartialEq for VectorCollectionGeneration {
    fn eq(&self, other: &Self) -> bool {
        self.source.ptr_eq(&other.source)
            && self.dim == other.dim
            && self.count == other.count
            && self.backing == other.backing
            && self.segment_revisions == other.segment_revisions
    }
}

impl Eq for VectorCollectionGeneration {}

impl VectorCollectionGeneration {
    /// The rows changed since this state, in ID order. `None` when the
    /// collection doesn't know them, for example after a checkpoint.
    ///
    /// `now` is a state of the same collection that was read earlier.
    fn changed_rows(
        &self,
        now: &Self,
        manager: &SegmentManager,
        backing: impl Fn() -> Option<(u64, u64)>,
    ) -> Option<Vec<EntityId>> {
        let same_base =
            self.source.ptr_eq(&now.source) && self.dim == now.dim && self.backing == now.backing;
        if !same_base {
            return None;
        }
        let changed = manager.checkpoint_mutations_since(&self.segment_revisions)?;
        // A checkpoint in between would have moved changed rows to the base.
        (backing() == self.backing).then_some(changed)
    }
}

/// Immutable flat-arena `SQ8` quantized vector index (~4× smaller than raw `f32`).
#[derive(Debug)]
pub struct Sq8Index {
    dim: usize,
    generation: VectorCollectionGeneration,
    /// Contiguous row-major `u8` codes of length `meta.len() * dim`.
    codes: Vec<u8>,
    meta: Vec<Sq8Meta>,
    payload_bytes: usize,
    /// A search is building the next copy.
    replacing: AtomicBool,
}

/// Rows scored before a search drops the candidates that cannot be a result:
/// 64 KiB of candidates.
pub const SQ8_SCORE_BLOCK: usize = 4096;

/// A query prepared by [`Sq8Index::prepare`].
pub struct Sq8Query<'q> {
    vector: &'q [f32],
    metric: DistanceMetric,
    sum: f64,
    l1: f64,
    norm: f64,
    norm_sq: f64,
}

/// Incremental builder that piggybacks on a collection scan with zero extra I/O.
pub struct Sq8Builder {
    dim: usize,
    max_bytes: usize,
    codes: Vec<u8>,
    meta: Vec<Sq8Meta>,
    aborted: bool,
}

impl Sq8Builder {
    pub fn new(dim: usize, capacity_hint: usize, max_bytes: usize) -> Self {
        let per_vec = dim.saturating_add(std::mem::size_of::<Sq8Meta>());
        let max_vecs = if per_vec == 0 || max_bytes == 0 {
            0
        } else {
            max_bytes / per_vec
        };
        let prealloc = capacity_hint.min(max_vecs).min(16_384);
        Self {
            dim,
            max_bytes,
            codes: Vec::with_capacity(prealloc.saturating_mul(dim)),
            meta: Vec::with_capacity(prealloc),
            aborted: dim == 0 || max_bytes == 0,
        }
    }

    #[inline]
    pub fn is_aborted(&self) -> bool {
        self.aborted
    }

    /// Quantize and append one full-precision vector into the contiguous `SQ8` arena.
    /// Aborts cleanly without error if a vector is non-finite, has mismatched dim,
    /// or would exceed `max_bytes`.
    pub fn push(&mut self, entity_id: EntityId, vector: &[f32]) {
        if self.aborted {
            return;
        }
        if vector.len() != self.dim {
            self.aborted = true;
            return;
        }
        let next_bytes = (self.meta.len() + 1)
            .saturating_mul(self.dim.saturating_add(std::mem::size_of::<Sq8Meta>()));
        if next_bytes > self.max_bytes {
            self.aborted = true;
            return;
        }

        let mut min_v = f32::INFINITY;
        let mut max_v = f32::NEG_INFINITY;
        for &x in vector {
            if !x.is_finite() {
                self.aborted = true;
                return;
            }
            if x < min_v {
                min_v = x;
            }
            if x > max_v {
                max_v = x;
            }
        }
        let norm_sq = dot_product_simd(vector, vector);
        if !norm_sq.is_finite() {
            self.aborted = true;
            return;
        }

        let span = max_v - min_v;
        let (scale, inv_scale) = if span > 0.0 && span.is_finite() {
            let s = span / 255.0;
            (s, 255.0 / span)
        } else {
            (0.0, 0.0)
        };

        let mut err_sq = 0.0f64;
        self.codes.reserve(self.dim);
        for &x in vector {
            let q = if inv_scale > 0.0 {
                ((x - min_v) * inv_scale).round().clamp(0.0, 255.0) as u8
            } else {
                0u8
            };
            self.codes.push(q);
            let reconstructed = (min_v as f64) + (scale as f64) * (q as f64);
            let diff = (x as f64) - reconstructed;
            err_sq += diff * diff;
        }
        let err_l2 = (err_sq.sqrt() * 1.0002) as f32;
        if !err_l2.is_finite() {
            self.aborted = true;
            return;
        }

        self.meta.push(Sq8Meta {
            entity_id,
            min: min_v,
            scale,
            norm_sq,
            err_l2,
        });
    }

    pub fn finish(mut self, generation: VectorCollectionGeneration) -> Option<Sq8Index> {
        if self.aborted || self.meta.is_empty() {
            return None;
        }
        self.codes.shrink_to_fit();
        self.meta.shrink_to_fit();
        let payload_bytes = self.codes.capacity()
            + self.meta.capacity() * std::mem::size_of::<Sq8Meta>()
            + std::mem::size_of::<Sq8Index>();
        if payload_bytes > self.max_bytes {
            return None;
        }
        Some(Sq8Index {
            dim: self.dim,
            generation,
            codes: self.codes,
            meta: self.meta,
            payload_bytes,
            replacing: AtomicBool::new(false),
        })
    }
}

impl Sq8Index {
    /// Build an `SQ8` index directly from an iterator of `(EntityId, &[f32])`.
    pub fn build_from_iter<'a>(
        dim: usize,
        generation: VectorCollectionGeneration,
        max_bytes: usize,
        vectors: impl IntoIterator<Item = (EntityId, &'a [f32])>,
    ) -> Option<Self> {
        let iter = vectors.into_iter();
        let mut builder = Sq8Builder::new(dim, iter.size_hint().0, max_bytes);
        for (id, v) in iter {
            builder.push(id, v);
            if builder.is_aborted() {
                return None;
            }
        }
        builder.finish(generation)
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.meta.len()
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.meta.is_empty()
    }

    #[inline]
    pub fn dim(&self) -> usize {
        self.dim
    }

    #[inline]
    pub fn payload_bytes(&self) -> usize {
        self.payload_bytes
    }

    /// Whether a search should compare `changed` rows one by one and use this
    /// copy for the others, or build a new copy.
    ///
    /// One search builds the next copy. The others go on with this one, unless
    /// too many rows have changed by then.
    fn worth_using(&self, changed: usize) -> bool {
        let few = (self.len() / 64).max(64);
        changed <= few || (changed <= few * 8 && self.replacing.swap(true, AtomicOrdering::AcqRel))
    }

    #[inline]
    pub fn generation(&self) -> &VectorCollectionGeneration {
        &self.generation
    }

    /// Precompute what every row needs from `query`. `None` when the index
    /// cannot bound its distances: another dimension or a non-finite value.
    pub fn prepare<'q>(&self, query: &'q [f32], metric: DistanceMetric) -> Option<Sq8Query<'q>> {
        if query.len() != self.dim {
            return None;
        }
        let mut sum = 0.0f64;
        let mut l1 = 0.0f64;
        let mut norm_sq = 0.0f64;
        for &x in query {
            if !x.is_finite() {
                return None;
            }
            let xf = x as f64;
            sum += xf;
            l1 += xf.abs();
            norm_sq += xf * xf;
        }
        let norm = norm_sq.sqrt();
        norm.is_finite().then_some(Sq8Query {
            vector: query,
            metric,
            sum,
            l1,
            norm,
            norm_sq,
        })
    }

    /// Append one candidate for each vector in `rows` to `out`. Score at most
    /// [`SQ8_SCORE_BLOCK`] rows at a time and drop what cannot be a result, so
    /// a search does not hold a list as long as the collection.
    pub fn score_rows(
        &self,
        query: &Sq8Query<'_>,
        rows: std::ops::Range<usize>,
        out: &mut Vec<Sq8Candidate>,
    ) {
        let dim = self.dim;
        let codes = |row: usize| &self.codes[row * dim..(row + 1) * dim];
        out.reserve(rows.len());

        // Process 4 contiguous quantized vectors at a time so `query` stays hot
        // in registers/L1 and we sustain 4 independent FMA accumulator streams.
        let mut row = rows.start;
        while row + 4 <= rows.end {
            let raw_dots = sq8_dot_tile4(
                query.vector,
                [codes(row), codes(row + 1), codes(row + 2), codes(row + 3)],
            );
            for (lane, raw_dot) in raw_dots.into_iter().enumerate() {
                out.push(finalize_sq8_candidate(
                    self.meta[row + lane],
                    raw_dot,
                    query,
                ));
            }
            row += 4;
        }
        #[allow(clippy::needless_range_loop)]
        for row in row..rows.end {
            let raw_dot = sq8_dot_one(query.vector, codes(row));
            out.push(finalize_sq8_candidate(self.meta[row], raw_dot, query));
        }
    }

    /// The first `count` candidates that follow `after` in
    /// [`cmp_sq8_candidate`] order, unsorted. Scores every row and holds at
    /// most `2 * count` candidates plus one block.
    pub fn nearest_after(
        &self,
        query: &Sq8Query<'_>,
        after: Option<&Sq8Candidate>,
        count: usize,
    ) -> Vec<Sq8Candidate> {
        let rows = self.len();
        let mut kept = Vec::new();
        let mut row = 0;
        while row < rows {
            let end = row.saturating_add(SQ8_SCORE_BLOCK).min(rows);
            let mut scored = kept.len();
            self.score_rows(query, row..end, &mut kept);
            row = end;
            if let Some(after) = after {
                while scored < kept.len() {
                    if cmp_sq8_candidate(&kept[scored], after).is_gt() {
                        scored += 1;
                    } else {
                        kept.swap_remove(scored);
                    }
                }
            }
            // Selecting only once the list has doubled keeps the total work
            // linear in the number of rows.
            if kept.len() > count && (row == rows || kept.len() >= count.saturating_mul(2)) {
                kept.select_nth_unstable_by(count, cmp_sq8_candidate);
                kept.truncate(count);
            }
        }
        kept
    }
}

#[inline]
fn finalize_sq8_candidate(meta: Sq8Meta, raw_dot: f32, query: &Sq8Query<'_>) -> Sq8Candidate {
    let (q_norm, q_norm_sq) = (query.norm, query.norm_sq);
    let v_norm_sq = meta.norm_sq as f64;
    let v_norm = v_norm_sq.sqrt();
    let approx_dot = (meta.min as f64) * query.sum + (meta.scale as f64) * (raw_dot as f64);

    // Conservative IEEE-754 f32 accumulation margin on top of the exact
    // Cauchy-Schwarz residual bound `||q||_2 * ||v - v_hat||_2`.
    let fp_slack = (q_norm * v_norm + (meta.min.abs() as f64) * query.l1) * 1.5e-5 + 1.0e-5;
    let eps = q_norm * (meta.err_l2 as f64) + fp_slack;
    let upper_dot = approx_dot + eps;

    let (approx_distance, lower_bound) = match query.metric {
        DistanceMetric::InnerProduct => (-(approx_dot as f32), -(upper_dot as f32)),
        DistanceMetric::Cosine => {
            let denom = q_norm * v_norm;
            if denom == 0.0 {
                (1.0, 1.0)
            } else {
                let approx_sim = (approx_dot / denom).clamp(-1.0, 1.0);
                let upper_sim = (upper_dot / denom).clamp(-1.0, 1.0);
                ((1.0 - approx_sim) as f32, (1.0 - upper_sim) as f32)
            }
        }
        DistanceMetric::L2 => {
            let approx_l2 = (q_norm_sq + v_norm_sq - 2.0 * approx_dot).max(0.0);
            let lower_l2 = (q_norm_sq + v_norm_sq - 2.0 * upper_dot).max(0.0);
            (approx_l2 as f32, lower_l2 as f32)
        }
    };

    Sq8Candidate {
        entity_id: meta.entity_id,
        approx_distance,
        lower_bound,
    }
}

/// Compare candidates by `approx_distance` ascending, breaking ties by `EntityId`.
#[inline]
pub fn cmp_sq8_candidate(a: &Sq8Candidate, b: &Sq8Candidate) -> Ordering {
    a.approx_distance
        .total_cmp(&b.approx_distance)
        .then_with(|| a.entity_id.raw().cmp(&b.entity_id.raw()))
}

// ============================================================================
// 4-Way Cache-Tiled Asymmetric `f32 × u8` SIMD Dot Kernels
// ============================================================================

#[inline]
fn sq8_dot_tile4(query: &[f32], codes: [&[u8]; 4]) -> [f32; 4] {
    #[cfg(target_arch = "x86_64")]
    {
        if std::is_x86_feature_detected!("avx2") && std::is_x86_feature_detected!("fma") {
            // SAFETY: runtime dispatch checked AVX2 + FMA and caller sliced all
            // 4 code slices to `query.len()`.
            return unsafe { sq8_dot_tile4_avx2_fma(query, codes) };
        }
    }
    #[cfg(target_arch = "aarch64")]
    {
        // SAFETY: NEON is mandatory on AArch64 and all 4 code slices match `query.len()`.
        return unsafe { sq8_dot_tile4_neon(query, codes) };
    }
    #[allow(unreachable_code)]
    sq8_dot_tile4_scalar(query, codes)
}

#[inline]
fn sq8_dot_one(query: &[f32], codes: &[u8]) -> f32 {
    #[cfg(target_arch = "x86_64")]
    {
        if std::is_x86_feature_detected!("avx2") && std::is_x86_feature_detected!("fma") {
            // SAFETY: runtime dispatch checked AVX2 + FMA and `codes.len() == query.len()`.
            return unsafe { sq8_dot_one_avx2_fma(query, codes) };
        }
    }
    #[cfg(target_arch = "aarch64")]
    {
        // SAFETY: NEON is mandatory on AArch64 and `codes.len() == query.len()`.
        return unsafe { sq8_dot_one_neon(query, codes) };
    }
    #[allow(unreachable_code)]
    sq8_dot_one_scalar(query, codes)
}

#[inline]
fn sq8_dot_tile4_scalar(query: &[f32], codes: [&[u8]; 4]) -> [f32; 4] {
    let mut acc = [0.0f32; 4];
    let c0 = codes[0];
    let c1 = codes[1];
    let c2 = codes[2];
    let c3 = codes[3];
    for (i, &q) in query.iter().enumerate() {
        acc[0] += q * (c0[i] as f32);
        acc[1] += q * (c1[i] as f32);
        acc[2] += q * (c2[i] as f32);
        acc[3] += q * (c3[i] as f32);
    }
    acc
}

#[inline]
fn sq8_dot_one_scalar(query: &[f32], codes: &[u8]) -> f32 {
    let mut acc = 0.0f32;
    for (&q, &c) in query.iter().zip(codes) {
        acc += q * (c as f32);
    }
    acc
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2,fma")]
#[inline]
unsafe fn hsum256_ps(v: std::arch::x86_64::__m256) -> f32 {
    use std::arch::x86_64::*;
    let hi = _mm256_extractf128_ps(v, 1);
    let lo = _mm256_castps256_ps128(v);
    let sum128 = _mm_add_ps(hi, lo);
    let shuf = _mm_movehdup_ps(sum128);
    let sums = _mm_add_ps(sum128, shuf);
    let shuf2 = _mm_movehl_ps(sums, sums);
    _mm_cvtss_f32(_mm_add_ss(sums, shuf2))
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2,fma")]
unsafe fn sq8_dot_tile4_avx2_fma(query: &[f32], codes: [&[u8]; 4]) -> [f32; 4] {
    use std::arch::x86_64::*;

    let len = query.len();
    let chunks = len / 8;
    let mut acc0 = _mm256_setzero_ps();
    let mut acc1 = _mm256_setzero_ps();
    let mut acc2 = _mm256_setzero_ps();
    let mut acc3 = _mm256_setzero_ps();

    let qp = query.as_ptr();
    let p0 = codes[0].as_ptr();
    let p1 = codes[1].as_ptr();
    let p2 = codes[2].as_ptr();
    let p3 = codes[3].as_ptr();

    for i in 0..chunks {
        let idx = i * 8;
        let vq = _mm256_loadu_ps(qp.add(idx));

        let b0 = _mm_loadl_epi64(p0.add(idx) as *const __m128i);
        let b1 = _mm_loadl_epi64(p1.add(idx) as *const __m128i);
        let b2 = _mm_loadl_epi64(p2.add(idx) as *const __m128i);
        let b3 = _mm_loadl_epi64(p3.add(idx) as *const __m128i);

        let f0 = _mm256_cvtepi32_ps(_mm256_cvtepu8_epi32(b0));
        let f1 = _mm256_cvtepi32_ps(_mm256_cvtepu8_epi32(b1));
        let f2 = _mm256_cvtepi32_ps(_mm256_cvtepu8_epi32(b2));
        let f3 = _mm256_cvtepi32_ps(_mm256_cvtepu8_epi32(b3));

        acc0 = _mm256_fmadd_ps(vq, f0, acc0);
        acc1 = _mm256_fmadd_ps(vq, f1, acc1);
        acc2 = _mm256_fmadd_ps(vq, f2, acc2);
        acc3 = _mm256_fmadd_ps(vq, f3, acc3);
    }

    let mut out = [
        hsum256_ps(acc0),
        hsum256_ps(acc1),
        hsum256_ps(acc2),
        hsum256_ps(acc3),
    ];
    for i in (chunks * 8)..len {
        let q = query[i];
        out[0] += q * (codes[0][i] as f32);
        out[1] += q * (codes[1][i] as f32);
        out[2] += q * (codes[2][i] as f32);
        out[3] += q * (codes[3][i] as f32);
    }
    out
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2,fma")]
unsafe fn sq8_dot_one_avx2_fma(query: &[f32], codes: &[u8]) -> f32 {
    use std::arch::x86_64::*;

    let len = query.len();
    let chunks = len / 8;
    let mut acc = _mm256_setzero_ps();
    let qp = query.as_ptr();
    let cp = codes.as_ptr();
    for i in 0..chunks {
        let idx = i * 8;
        let vq = _mm256_loadu_ps(qp.add(idx));
        let b = _mm_loadl_epi64(cp.add(idx) as *const __m128i);
        let f = _mm256_cvtepi32_ps(_mm256_cvtepu8_epi32(b));
        acc = _mm256_fmadd_ps(vq, f, acc);
    }
    let mut out = hsum256_ps(acc);
    for i in (chunks * 8)..len {
        out += query[i] * (codes[i] as f32);
    }
    out
}

#[cfg(target_arch = "aarch64")]
unsafe fn sq8_dot_tile4_neon(query: &[f32], codes: [&[u8]; 4]) -> [f32; 4] {
    use std::arch::aarch64::*;

    let len = query.len();
    let chunks = len / 8;
    let mut acc0 = vdupq_n_f32(0.0);
    let mut acc1 = vdupq_n_f32(0.0);
    let mut acc2 = vdupq_n_f32(0.0);
    let mut acc3 = vdupq_n_f32(0.0);

    let qp = query.as_ptr();
    let p0 = codes[0].as_ptr();
    let p1 = codes[1].as_ptr();
    let p2 = codes[2].as_ptr();
    let p3 = codes[3].as_ptr();

    for i in 0..chunks {
        let idx = i * 8;
        let vq_lo = vld1q_f32(qp.add(idx));
        let vq_hi = vld1q_f32(qp.add(idx + 4));

        let u0 = vmovl_u8(vld1_u8(p0.add(idx)));
        let u1 = vmovl_u8(vld1_u8(p1.add(idx)));
        let u2 = vmovl_u8(vld1_u8(p2.add(idx)));
        let u3 = vmovl_u8(vld1_u8(p3.add(idx)));

        acc0 = vfmaq_f32(acc0, vq_lo, vcvtq_f32_u32(vmovl_u16(vget_low_u16(u0))));
        acc0 = vfmaq_f32(acc0, vq_hi, vcvtq_f32_u32(vmovl_u16(vget_high_u16(u0))));
        acc1 = vfmaq_f32(acc1, vq_lo, vcvtq_f32_u32(vmovl_u16(vget_low_u16(u1))));
        acc1 = vfmaq_f32(acc1, vq_hi, vcvtq_f32_u32(vmovl_u16(vget_high_u16(u1))));
        acc2 = vfmaq_f32(acc2, vq_lo, vcvtq_f32_u32(vmovl_u16(vget_low_u16(u2))));
        acc2 = vfmaq_f32(acc2, vq_hi, vcvtq_f32_u32(vmovl_u16(vget_high_u16(u2))));
        acc3 = vfmaq_f32(acc3, vq_lo, vcvtq_f32_u32(vmovl_u16(vget_low_u16(u3))));
        acc3 = vfmaq_f32(acc3, vq_hi, vcvtq_f32_u32(vmovl_u16(vget_high_u16(u3))));
    }

    let mut out = [
        vaddvq_f32(acc0),
        vaddvq_f32(acc1),
        vaddvq_f32(acc2),
        vaddvq_f32(acc3),
    ];
    for i in (chunks * 8)..len {
        let q = query[i];
        out[0] += q * (codes[0][i] as f32);
        out[1] += q * (codes[1][i] as f32);
        out[2] += q * (codes[2][i] as f32);
        out[3] += q * (codes[3][i] as f32);
    }
    out
}

#[cfg(target_arch = "aarch64")]
unsafe fn sq8_dot_one_neon(query: &[f32], codes: &[u8]) -> f32 {
    use std::arch::aarch64::*;

    let len = query.len();
    let chunks = len / 8;
    let mut acc = vdupq_n_f32(0.0);
    let qp = query.as_ptr();
    let cp = codes.as_ptr();
    for i in 0..chunks {
        let idx = i * 8;
        let vq_lo = vld1q_f32(qp.add(idx));
        let vq_hi = vld1q_f32(qp.add(idx + 4));
        let u = vmovl_u8(vld1_u8(cp.add(idx)));
        acc = vfmaq_f32(acc, vq_lo, vcvtq_f32_u32(vmovl_u16(vget_low_u16(u))));
        acc = vfmaq_f32(acc, vq_hi, vcvtq_f32_u32(vmovl_u16(vget_high_u16(u))));
    }
    let mut out = vaddvq_f32(acc);
    for i in (chunks * 8)..len {
        out += query[i] * (codes[i] as f32);
    }
    out
}

// ============================================================================
// Process-Local `VectorSq8Cache` Governed by `MemoryPool::IndexMemory`
// ============================================================================

struct CacheEntry {
    index: Arc<Sq8Index>,
    last_used_tick: u64,
}

struct VectorSq8CacheInner {
    entries: HashMap<String, CacheEntry>,
    clock: u64,
    pressure_quarters: u8,
}

impl Default for VectorSq8CacheInner {
    fn default() -> Self {
        Self {
            entries: HashMap::new(),
            clock: 0,
            pressure_quarters: 4,
        }
    }
}

/// Process-local registry of `SQ8` vector indexes attached lazily to [`RedDB`].
pub struct VectorSq8Cache {
    inner: Mutex<VectorSq8CacheInner>,
    bytes_in_use: AtomicU64,
    entries_count: AtomicU64,
    vectors_count: AtomicU64,
}

impl Default for VectorSq8Cache {
    fn default() -> Self {
        Self::new()
    }
}

impl std::fmt::Debug for VectorSq8Cache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("VectorSq8Cache")
            .field("bytes_in_use", &self.bytes_in_use())
            .field("entries_count", &self.entries_count())
            .field("vectors_count", &self.vectors_count())
            .finish()
    }
}

impl VectorSq8Cache {
    pub fn new() -> Self {
        Self {
            inner: Mutex::new(VectorSq8CacheInner::default()),
            bytes_in_use: AtomicU64::new(0),
            entries_count: AtomicU64::new(0),
            vectors_count: AtomicU64::new(0),
        }
    }

    #[inline]
    pub fn bytes_in_use(&self) -> u64 {
        self.bytes_in_use.load(AtomicOrdering::Relaxed)
    }

    #[inline]
    pub fn entries_count(&self) -> u64 {
        self.entries_count.load(AtomicOrdering::Relaxed)
    }

    #[inline]
    pub fn vectors_count(&self) -> u64 {
        self.vectors_count.load(AtomicOrdering::Relaxed)
    }

    fn recompute_counters_locked(&self, inner: &VectorSq8CacheInner) {
        let mut bytes = 0u64;
        let mut vectors = 0u64;
        for entry in inner.entries.values() {
            bytes = bytes.saturating_add(entry.index.payload_bytes() as u64);
            vectors = vectors.saturating_add(entry.index.len() as u64);
        }
        self.bytes_in_use.store(bytes, AtomicOrdering::Relaxed);
        self.entries_count
            .store(inner.entries.len() as u64, AtomicOrdering::Relaxed);
        self.vectors_count.store(vectors, AtomicOrdering::Relaxed);
    }

    /// The cached copy of a collection and the rows changed since it was built,
    /// in ID order. The copy is out of date for those rows: the search has to
    /// read them itself. `None` when the search should build a new copy.
    pub fn get_usable(
        &self,
        collection: &str,
        generation: &VectorCollectionGeneration,
        manager: &SegmentManager,
        backing: impl Fn() -> Option<(u64, u64)>,
    ) -> Option<(Arc<Sq8Index>, Vec<EntityId>)> {
        if !vector_sq8_enabled() {
            return None;
        }
        let index = {
            let mut guard = self.inner.lock();
            guard.clock = guard.clock.wrapping_add(1);
            let tick = guard.clock;
            let entry = guard.entries.get_mut(collection)?;
            entry.last_used_tick = tick;
            Arc::clone(&entry.index)
        };
        if index.generation() == generation {
            return Some((index, Vec::new()));
        }
        let changed = index
            .generation()
            .changed_rows(generation, manager, backing);
        if let Some(changed) = changed {
            // Keep the copy also when this search builds the next one: other
            // searches use it in the meantime.
            return index.worth_using(changed.len()).then_some((index, changed));
        }
        let mut guard = self.inner.lock();
        let same = |entry: &CacheEntry| Arc::ptr_eq(&entry.index, &index);
        if guard.entries.get(collection).is_some_and(same) {
            guard.entries.remove(collection);
            self.recompute_counters_locked(&guard);
            VECTOR_SQ8_EVICTIONS_TOTAL.fetch_add(1, AtomicOrdering::Relaxed);
        }
        None
    }

    /// Compute the maximum bytes available for building a new `SQ8` index for
    /// `collection` under the current `MemoryPool::IndexMemory` budget and
    /// allocator pressure state. Returns `0` when admission is paused.
    pub fn allowed_build_budget(&self, collection: &str, global_budget: usize) -> usize {
        if !vector_sq8_enabled() || global_budget == 0 {
            return 0;
        }
        let guard = self.inner.lock();
        if guard.pressure_quarters <= 1 {
            return 0;
        }
        let scaled = match guard.pressure_quarters {
            3 => global_budget / 2,
            2 => global_budget / 4,
            _ => global_budget,
        };
        let existing_bytes = guard
            .entries
            .get(collection)
            .map_or(0, |e| e.index.payload_bytes());
        let other_bytes = (self.bytes_in_use() as usize).saturating_sub(existing_bytes);
        let remaining = scaled.saturating_sub(other_bytes);
        if remaining < MIN_COLLECTION_BUDGET_BYTES && global_budget >= MIN_COLLECTION_BUDGET_BYTES {
            0
        } else {
            remaining
        }
    }

    /// Publish a freshly built [`Sq8Index`], evicting least-recently-used entries
    /// if needed to stay strictly within `global_budget`.
    pub fn publish(&self, collection: &str, index: Sq8Index, global_budget: usize) {
        if !vector_sq8_enabled() || global_budget == 0 || index.is_empty() {
            return;
        }
        let mut guard = self.inner.lock();
        if guard.pressure_quarters <= 1 {
            return;
        }
        let scaled = match guard.pressure_quarters {
            3 => global_budget / 2,
            2 => global_budget / 4,
            _ => global_budget,
        };
        let new_bytes = index.payload_bytes();
        if new_bytes > scaled {
            return;
        }

        // Remove any prior version of this collection before checking LRU room.
        if guard.entries.remove(collection).is_some() {
            VECTOR_SQ8_EVICTIONS_TOTAL.fetch_add(1, AtomicOrdering::Relaxed);
        }

        let mut used: usize = guard
            .entries
            .values()
            .map(|e| e.index.payload_bytes())
            .sum();
        while used.saturating_add(new_bytes) > scaled {
            let Some(victim_key) = guard
                .entries
                .iter()
                .min_by_key(|(_, e)| e.last_used_tick)
                .map(|(k, _)| k.clone())
            else {
                break;
            };
            if let Some(removed) = guard.entries.remove(&victim_key) {
                used = used.saturating_sub(removed.index.payload_bytes());
                VECTOR_SQ8_EVICTIONS_TOTAL.fetch_add(1, AtomicOrdering::Relaxed);
            }
        }
        if used.saturating_add(new_bytes) > scaled {
            self.recompute_counters_locked(&guard);
            return;
        }

        guard.clock = guard.clock.wrapping_add(1);
        let tick = guard.clock;
        guard.entries.insert(
            collection.to_owned(),
            CacheEntry {
                index: Arc::new(index),
                last_used_tick: tick,
            },
        );
        self.recompute_counters_locked(&guard);
        VECTOR_SQ8_BUILDS_TOTAL.fetch_add(1, AtomicOrdering::Relaxed);
    }

    /// Gracefully shed cached `SQ8` vector indexes under allocator memory pressure.
    ///
    /// - `quarters >= 4`: normal operation (no shedding)
    /// - `quarters == 3`: shed LRU entries down to 50% of current footprint
    /// - `quarters == 2`: shed LRU entries down to 25% of current footprint
    /// - `quarters <= 1`: evict all cached `SQ8` indexes to `0 B`
    ///
    /// Returns bytes freed.
    pub fn shed_under_pressure(&self, quarters: u64) -> usize {
        let q = quarters.min(4) as u8;
        let mut guard = self.inner.lock();
        guard.pressure_quarters = q;
        if q >= 4 || guard.entries.is_empty() {
            return 0;
        }
        let before = self.bytes_in_use() as usize;
        if q <= 1 {
            let evicted = guard.entries.len() as u64;
            guard.entries.clear();
            self.recompute_counters_locked(&guard);
            if evicted > 0 {
                VECTOR_SQ8_EVICTIONS_TOTAL.fetch_add(evicted, AtomicOrdering::Relaxed);
            }
            return before;
        }
        let target = match q {
            3 => before / 2,
            2 => before / 4,
            _ => 0,
        };
        let mut used = before;
        let mut evicted = 0u64;
        while used > target {
            let Some(victim_key) = guard
                .entries
                .iter()
                .min_by_key(|(_, e)| e.last_used_tick)
                .map(|(k, _)| k.clone())
            else {
                break;
            };
            if let Some(removed) = guard.entries.remove(&victim_key) {
                used = used.saturating_sub(removed.index.payload_bytes());
                evicted += 1;
            }
        }
        self.recompute_counters_locked(&guard);
        if evicted > 0 {
            VECTOR_SQ8_EVICTIONS_TOTAL.fetch_add(evicted, AtomicOrdering::Relaxed);
        }
        before.saturating_sub(used)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::RedDBOptions;
    use crate::runtime::RedDBRuntime;
    use crate::storage::engine::simd_distance::PreparedQuery;
    use crate::storage::memory_pools::MemoryPool;

    fn make_synthetic_vectors(n: usize, dim: usize, seed: u64) -> Vec<(EntityId, Vec<f32>)> {
        let mut s = seed;
        let mut next_f32 = || -> f32 {
            s ^= s << 13;
            s ^= s >> 7;
            s ^= s << 17;
            ((s & 0xFFFF) as f32) / 32768.0 - 1.0
        };
        (0..n)
            .map(|i| {
                let mut v = Vec::with_capacity(dim);
                // Mix clustered, wide-range, zero, and constant edge-case vectors.
                if i == 0 {
                    v.resize(dim, 0.0);
                } else if i == 1 {
                    v.resize(dim, 3.25);
                } else {
                    let scale = if i % 29 == 0 { 50.0 } else { 1.0 };
                    for _ in 0..dim {
                        v.push(next_f32() * scale);
                    }
                }
                (EntityId::new(i as u64 + 1), v)
            })
            .collect()
    }

    #[test]
    fn sq8_exact_bound_matches_fp32_oracle_100_percent_and_cuts_memory_by_nearly_4x() {
        for dim in [16, 63, 128, 384, 768] {
            let n = 256;
            let dataset = make_synthetic_vectors(n, dim, 0x9E37_79B9 ^ dim as u64);
            let gen = VectorCollectionGeneration {
                source: Weak::new(),
                dim,
                count: n,
                backing: None,
                segment_revisions: vec![(1, n as u64)],
            };
            let idx = Sq8Index::build_from_iter(
                dim,
                gen,
                8 << 20,
                dataset.iter().map(|(id, v)| (*id, v.as_slice())),
            )
            .expect("sq8 index");

            // Memory reduction proof for high-dimensional embeddings.
            if dim >= 128 {
                let raw_fp32_bytes = n * dim * std::mem::size_of::<f32>();
                assert!(
                    idx.payload_bytes() * 3 < raw_fp32_bytes,
                    "dim={dim}: SQ8 bytes ({}) should be well below 1/3 of raw FP32 ({raw_fp32_bytes})",
                    idx.payload_bytes()
                );
            }

            let queries = [
                dataset[7].1.clone(),
                dataset[0].1.clone(),
                (0..dim)
                    .map(|j| ((j * 13 % 31) as f32) / 15.0 - 1.0)
                    .collect::<Vec<f32>>(),
            ];

            for metric in [
                DistanceMetric::Cosine,
                DistanceMetric::L2,
                DistanceMetric::InnerProduct,
            ] {
                for query in &queries {
                    let prepared = PreparedQuery::new(query, metric);
                    let mut oracle: Vec<(EntityId, f32)> = dataset
                        .iter()
                        .map(|(id, v)| (*id, prepared.distance(v)))
                        .collect();
                    oracle.sort_by(|a, b| {
                        a.1.total_cmp(&b.1).then_with(|| a.0.raw().cmp(&b.0.raw()))
                    });

                    let sq8_query = idx.prepare(query, metric).expect("prepare");
                    let mut candidates = Vec::new();
                    // Uneven blocks: the 4-row tiles must not depend on them.
                    for rows in [0..1, 1..7, 7..n] {
                        idx.score_rows(&sq8_query, rows, &mut candidates);
                    }
                    assert_eq!(candidates.len(), n);
                    // Every single vector MUST satisfy exact_dist >= lower_bound!
                    for cand in &candidates {
                        let exact =
                            prepared.distance(&dataset[(cand.entity_id.raw() - 1) as usize].1);
                        assert!(
                            exact + 1e-6 >= cand.lower_bound,
                            "lower bound violation dim={dim} metric={metric:?} id={:?}: exact={exact} < lb={}",
                            cand.entity_id,
                            cand.lower_bound
                        );
                    }

                    // Run exact-bound pruned Top-K (k=10) and verify 100% recall vs oracle!
                    let k = 10usize;
                    candidates.sort_by(cmp_sq8_candidate);
                    let mut top: Vec<(EntityId, f32)> = Vec::new();
                    let mut pruned = 0usize;
                    for cand in &candidates {
                        if top.len() == k && cand.lower_bound > top[k - 1].1 {
                            pruned += 1;
                            continue;
                        }
                        let exact =
                            prepared.distance(&dataset[(cand.entity_id.raw() - 1) as usize].1);
                        top.push((cand.entity_id, exact));
                        top.sort_by(|a, b| {
                            a.1.total_cmp(&b.1).then_with(|| a.0.raw().cmp(&b.0.raw()))
                        });
                        if top.len() > k {
                            top.truncate(k);
                        }
                    }
                    assert_eq!(
                        top.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
                        oracle[..k].iter().map(|(id, _)| *id).collect::<Vec<_>>(),
                        "exact-bound top-{k} mismatch dim={dim} metric={metric:?}"
                    );
                    if dim >= 128 && query != &dataset[0].1 {
                        assert!(
                            pruned > n / 2,
                            "expected >50% exact-bound pruning at dim={dim} metric={metric:?}, got pruned={pruned}/{n}"
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn sq8_nearest_matches_a_full_sort_over_several_blocks() {
        let (n, dim) = (SQ8_SCORE_BLOCK * 2 + 777, 8);
        let mut dataset = make_synthetic_vectors(n, dim, 0x5EED);
        // Equal distances across blocks are decided by entity id.
        for row in (0..n).step_by(5) {
            dataset[row].1 = dataset[2].1.clone();
        }
        let generation = VectorCollectionGeneration {
            source: Weak::new(),
            dim,
            count: n,
            backing: None,
            segment_revisions: vec![(1, n as u64)],
        };
        let rows = dataset.iter().map(|(id, v)| (*id, v.as_slice()));
        let idx = Sq8Index::build_from_iter(dim, generation, 8 << 20, rows).expect("sq8 index");
        let order = |candidates: &[Sq8Candidate]| -> Vec<u64> {
            candidates.iter().map(|c| c.entity_id.raw()).collect()
        };
        for metric in [
            DistanceMetric::Cosine,
            DistanceMetric::L2,
            DistanceMetric::InnerProduct,
        ] {
            // The last query is the vector that repeats.
            for row in [SQ8_SCORE_BLOCK + 1, n - 1, 2] {
                let query = idx.prepare(&dataset[row].1, metric).expect("prepare");
                let mut all = Vec::new();
                idx.score_rows(&query, 0..n, &mut all);
                all.sort_by(cmp_sq8_candidate);
                for count in [
                    1,
                    16,
                    160,
                    SQ8_SCORE_BLOCK,
                    SQ8_SCORE_BLOCK + 9,
                    n - 1,
                    n,
                    n + 5,
                ] {
                    for start in [0, 1, 1000, n - 3, n] {
                        let after = start.checked_sub(1).map(|last| &all[last]);
                        let mut nearest = idx.nearest_after(&query, after, count);
                        nearest.sort_by(cmp_sq8_candidate);
                        assert_eq!(
                            order(&nearest),
                            order(&all[start..(start + count).min(n)]),
                            "{metric:?}, row {row}, start {start}, count {count}"
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn b288_one_search_replaces_a_copy_with_many_changes() {
        let generation = VectorCollectionGeneration {
            source: Weak::new(),
            dim: 1,
            count: 6400,
            backing: None,
            segment_revisions: vec![(1, 6400)],
        };
        let row = [1.0f32];
        let ids = (1..=6400).map(|id| (EntityId::new(id), row.as_slice()));
        let copy = Sq8Index::build_from_iter(1, generation, 8 << 20, ids).expect("sq8 index");
        assert!(copy.worth_using(100));
        assert!(!copy.worth_using(101), "the first search makes a new copy");
        assert!(copy.worth_using(101), "the others don't wait for it");
        assert!(copy.worth_using(800));
        assert!(
            !copy.worth_using(801),
            "too many rows to compare one by one"
        );
    }

    #[test]
    fn sq8_tiled_dot_matches_scalar_reference() {
        for dim in [0, 1, 3, 7, 8, 9, 15, 16, 17, 63, 128, 384] {
            let query: Vec<f32> = (0..dim).map(|i| ((i % 19) as f32) * 0.25 - 2.0).collect();
            let codes: Vec<Vec<u8>> = (0..4)
                .map(|r| (0..dim).map(|i| ((i * 11 + r * 37) % 256) as u8).collect())
                .collect();
            let refs = [
                codes[0].as_slice(),
                codes[1].as_slice(),
                codes[2].as_slice(),
                codes[3].as_slice(),
            ];
            let tiled = sq8_dot_tile4(&query, refs);
            let scalar = sq8_dot_tile4_scalar(&query, refs);
            for lane in 0..4 {
                let one = sq8_dot_one(&query, refs[lane]);
                assert!(
                    (tiled[lane] - scalar[lane]).abs() < 1e-2,
                    "dim={dim} lane={lane}: tiled={} scalar={}",
                    tiled[lane],
                    scalar[lane]
                );
                assert!(
                    (one - scalar[lane]).abs() < 1e-2,
                    "dim={dim} lane={lane}: one={} scalar={}",
                    one,
                    scalar[lane]
                );
            }
        }
    }

    #[test]
    fn live_sql_vector_sq8_exact_approx_invalidation_pressure_and_rollback() {
        let _lock = vector_sq8_override_lock();
        let rt = RedDBRuntime::with_options(
            RedDBOptions::in_memory().with_memory_budget(64 * 1024 * 1024),
        )
        .expect("runtime");
        rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
            .expect("disable result cache");
        rt.execute_query("CREATE VECTOR embeddings DIM 64 METRIC cosine")
            .expect("create vector collection");

        const N: usize = 96;
        const DIM: usize = 64;
        let vecs = make_synthetic_vectors(N, DIM, 0xCAFE_BABE);
        for (idx, (_, vec)) in vecs.iter().enumerate() {
            let lit = vec
                .iter()
                .map(|x| format!("{x:.5}"))
                .collect::<Vec<_>>()
                .join(", ");
            rt.execute_query(&format!(
                "INSERT INTO embeddings VECTOR (embedding, content) VALUES ([{lit}], 'doc_{idx}')"
            ))
            .expect("insert vector");
        }

        let query_lit = vecs[11]
            .1
            .iter()
            .map(|x| format!("{x:.5}"))
            .collect::<Vec<_>>()
            .join(", ");
        let exact_sql = format!("VECTOR SEARCH embeddings SIMILAR TO [{query_lit}] LIMIT 5");
        let approx_sql =
            format!("VECTOR SEARCH embeddings SIMILAR TO [{query_lit}] MODE APPROXIMATE LIMIT 5");

        // Baseline exact results with SQ8 disabled (ground truth).
        let baseline_ids: Vec<String> = {
            let _off = ScopedVectorSq8Override::force(false);
            let res = rt.execute_query(&exact_sql).expect("baseline exact");
            res.result
                .records
                .iter()
                .map(|r| format!("{:?}", r.get("entity_id")))
                .collect()
        };
        assert_eq!(baseline_ids.len(), 5);

        let before = vector_sq8_stats_snapshot();
        // 1st query builds SQ8 index inline during the exact scan with zero extra I/O!
        let r1 = rt.execute_query(&exact_sql).expect("1st exact builds sq8");
        let ids1: Vec<String> = r1
            .result
            .records
            .iter()
            .map(|r| format!("{:?}", r.get("entity_id")))
            .collect();
        assert_eq!(ids1, baseline_ids);
        let after_build = vector_sq8_stats_snapshot();
        assert!(after_build.builds_total > before.builds_total);
        assert!(rt.db().vector_sq8_cache_bytes_in_use() > 0);
        assert_eq!(rt.db().vector_sq8_cache_entries(), 1);
        assert_eq!(rt.db().vector_sq8_cache_vectors(), N as u64);

        // MemoryPool::IndexMemory accounting reflects SQ8 footprint.
        rt.refresh_memory_accounting();
        assert!(
            rt.memory_accounting().used_bytes(MemoryPool::IndexMemory)
                >= rt.db().vector_sq8_cache_bytes_in_use()
        );

        // 2nd exact query hits SQ8 cache, mathematically prunes candidates, and
        // produces 100% identical top-5 EntityIds!
        let pre_hit = vector_sq8_stats_snapshot();
        let r2 = rt.execute_query(&exact_sql).expect("2nd exact hits sq8");
        let ids2: Vec<String> = r2
            .result
            .records
            .iter()
            .map(|r| format!("{:?}", r.get("entity_id")))
            .collect();
        assert_eq!(ids2, baseline_ids);
        let post_hit = vector_sq8_stats_snapshot();
        assert!(post_hit.hits_total > pre_hit.hits_total);
        assert!(post_hit.candidates_pruned_total > pre_hit.candidates_pruned_total);
        assert!(post_hit.exact_reranks_total > pre_hit.exact_reranks_total);

        // Approximate mode also hits SQ8 + exact FP32 rerank cleanly!
        let r_approx = rt.execute_query(&approx_sql).expect("approx sq8 rerank");
        assert_eq!(r_approx.result.records.len(), 5);
        assert_eq!(
            format!("{:?}", r_approx.result.records[0].get("entity_id")),
            baseline_ids[0]
        );

        // Mutation invalidates stale generation immediately and reflects new exact match!
        let pre_evict = vector_sq8_stats_snapshot().evictions_total;
        rt.execute_query(&format!(
            "INSERT INTO embeddings VECTOR (embedding, content) VALUES ([{query_lit}], 'exact_twin')"
        ))
        .expect("insert exact twin");
        let r3 = rt.execute_query(&exact_sql).expect("post-insert exact");
        assert!(
            vector_sq8_stats_snapshot().evictions_total > pre_evict,
            "insert must invalidate stale SQ8 cache entry"
        );
        assert_eq!(rt.db().vector_sq8_cache_vectors(), (N + 1) as u64);
        assert_eq!(r3.result.records.len(), 5);

        // Pressure shedding (quarters <= 1) drops SQ8 memory to 0 B cleanly.
        let freed = rt.db().shed_vector_sq8_cache_under_pressure(1);
        assert!(freed > 0);
        assert_eq!(rt.db().vector_sq8_cache_bytes_in_use(), 0);
        assert_eq!(rt.db().vector_sq8_cache_entries(), 0);

        // Restore normal pressure & verify rollback switch bypasses cache completely.
        rt.db().shed_vector_sq8_cache_under_pressure(4);
        {
            let _off = ScopedVectorSq8Override::force(false);
            let snap_pre = vector_sq8_stats_snapshot();
            assert!(!snap_pre.enabled);
            let r_off = rt.execute_query(&exact_sql).expect("rollback exact");
            assert_eq!(r_off.result.records.len(), 5);
            let snap_post = vector_sq8_stats_snapshot();
            assert_eq!(snap_post.builds_total, snap_pre.builds_total);
            assert_eq!(snap_post.hits_total, snap_pre.hits_total);
        }
    }
}
