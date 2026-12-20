//! SIMD-Optimized Distance Functions
//!
//! Provides hardware-accelerated distance computations using x86_64 (SSE/AVX/FMA)
//! and AArch64 (NEON) SIMD intrinsics, plus 4-way cache-tiled batched kernels
//! that share query loads across four candidates while preserving bit-exact
//! per-candidate reduction order. Falls back to scalar implementation when SIMD
//! is not available.
//!
//! # Supported Instructions
//!
//! - **SSE**: 128-bit vectors, 4 f32 operations in parallel (x86_64)
//! - **AVX**: 256-bit vectors, 8 f32 operations in parallel (x86_64)
//! - **FMA**: Fused multiply-add for better precision and performance (x86_64)
//! - **NEON**: 128-bit vectors, 4 f32 FMA operations in parallel (aarch64)
//!
//! # Runtime Detection
//!
//! Uses `is_x86_feature_detected!` on x86_64 and base-ISA NEON on aarch64 to
//! select the best available implementation at runtime.

use super::distance::DistanceMetric;

/// SIMD capability level detected at runtime
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SimdLevel {
    /// No SIMD available, use scalar
    Scalar,
    /// SSE 128-bit SIMD (4 x f32)
    Sse,
    /// AVX 256-bit SIMD (8 x f32)
    Avx,
    /// AVX with FMA (fused multiply-add)
    AvxFma,
    /// AArch64 NEON 128-bit SIMD (4 x f32 FMA)
    Neon,
}

impl SimdLevel {
    /// Detect the best available SIMD level at runtime
    #[inline]
    pub fn detect() -> Self {
        #[cfg(target_arch = "x86_64")]
        {
            if is_x86_feature_detected!("avx") && is_x86_feature_detected!("fma") {
                SimdLevel::AvxFma
            } else if is_x86_feature_detected!("avx") {
                SimdLevel::Avx
            } else if is_x86_feature_detected!("sse") {
                SimdLevel::Sse
            } else {
                SimdLevel::Scalar
            }
        }
        #[cfg(target_arch = "aarch64")]
        {
            SimdLevel::Neon
        }
        #[cfg(not(any(target_arch = "x86_64", target_arch = "aarch64")))]
        {
            SimdLevel::Scalar
        }
    }

    /// Stable lowercase identifier for capabilities & Prometheus `/metrics`.
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            SimdLevel::Scalar => "scalar",
            SimdLevel::Sse => "sse",
            SimdLevel::Avx => "avx",
            SimdLevel::AvxFma => "avx_fma",
            SimdLevel::Neon => "neon",
        }
    }
}

/// Global SIMD level (detected once at first use)
static SIMD_LEVEL: std::sync::OnceLock<SimdLevel> = std::sync::OnceLock::new();

/// Get the detected SIMD level
#[inline]
pub fn simd_level() -> SimdLevel {
    *SIMD_LEVEL.get_or_init(SimdLevel::detect)
}

// ============================================================================
// L2 Squared Distance
// ============================================================================

/// Compute L2 squared distance using the best available SIMD
#[inline]
pub fn l2_squared_simd(a: &[f32], b: &[f32]) -> f32 {
    assert_eq!(a.len(), b.len(), "Vector dimensions must match");

    match simd_level() {
        #[cfg(target_arch = "x86_64")]
        SimdLevel::AvxFma => unsafe { l2_squared_avx_fma(a, b) },
        #[cfg(target_arch = "x86_64")]
        SimdLevel::Avx => unsafe { l2_squared_avx(a, b) },
        #[cfg(target_arch = "x86_64")]
        SimdLevel::Sse => unsafe { l2_squared_sse(a, b) },
        #[cfg(target_arch = "aarch64")]
        SimdLevel::Neon => unsafe { l2_squared_neon(a, b) },
        _ => l2_squared_scalar(a, b),
    }
}

/// Scalar fallback for L2 squared distance
#[inline]
fn l2_squared_scalar(a: &[f32], b: &[f32]) -> f32 {
    let mut sum = 0.0f32;
    for i in 0..a.len() {
        let d = a[i] - b[i];
        sum += d * d;
    }
    sum
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "sse")]
unsafe fn l2_squared_sse(a: &[f32], b: &[f32]) -> f32 {
    use std::arch::x86_64::*;

    let len = a.len();
    let mut sum = _mm_setzero_ps(); // 4 x f32 = 0.0

    // Process 4 elements at a time
    let chunks = len / 4;
    for i in 0..chunks {
        let idx = i * 4;
        let va = _mm_loadu_ps(a.as_ptr().add(idx));
        let vb = _mm_loadu_ps(b.as_ptr().add(idx));
        let diff = _mm_sub_ps(va, vb);
        let sq = _mm_mul_ps(diff, diff);
        sum = _mm_add_ps(sum, sq);
    }

    // Horizontal sum of the 4 lanes
    let mut result = horizontal_sum_sse(sum);

    // Handle remaining elements
    for i in (chunks * 4)..len {
        let d = a[i] - b[i];
        result += d * d;
    }

    result
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "sse")]
#[inline]
unsafe fn horizontal_sum_sse(v: std::arch::x86_64::__m128) -> f32 {
    use std::arch::x86_64::*;

    // v = [a, b, c, d]
    // Duplicate odd lanes using SSE. MOVSHDUP would require SSE3.
    let shuf = _mm_shuffle_ps::<0b11_11_01_01>(v, v); // [b, b, d, d]
    let sums = _mm_add_ps(v, shuf); // [a+b, b+b, c+d, d+d]
    let shuf2 = _mm_movehl_ps(sums, sums); // [c+d, d+d, c+d, d+d]
    let sums2 = _mm_add_ss(sums, shuf2); // [a+b+c+d, ...]
    _mm_cvtss_f32(sums2)
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx")]
unsafe fn l2_squared_avx(a: &[f32], b: &[f32]) -> f32 {
    use std::arch::x86_64::*;

    let len = a.len();
    let mut sum = _mm256_setzero_ps(); // 8 x f32 = 0.0

    // Process 8 elements at a time
    let chunks = len / 8;
    for i in 0..chunks {
        let idx = i * 8;
        let va = _mm256_loadu_ps(a.as_ptr().add(idx));
        let vb = _mm256_loadu_ps(b.as_ptr().add(idx));
        let diff = _mm256_sub_ps(va, vb);
        let sq = _mm256_mul_ps(diff, diff);
        sum = _mm256_add_ps(sum, sq);
    }

    // Horizontal sum of the 8 lanes
    let mut result = horizontal_sum_avx(sum);

    // Handle remaining elements (up to 7)
    for i in (chunks * 8)..len {
        let d = a[i] - b[i];
        result += d * d;
    }

    result
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx")]
#[inline]
unsafe fn horizontal_sum_avx(v: std::arch::x86_64::__m256) -> f32 {
    use std::arch::x86_64::*;

    // Extract high and low 128-bit halves and add them
    let high = _mm256_extractf128_ps(v, 1);
    let low = _mm256_castps256_ps128(v);
    let sum128 = _mm_add_ps(high, low);

    // Now do SSE horizontal sum
    horizontal_sum_sse(sum128)
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx", enable = "fma")]
unsafe fn l2_squared_avx_fma(a: &[f32], b: &[f32]) -> f32 {
    use std::arch::x86_64::*;

    let len = a.len();
    let mut sum = _mm256_setzero_ps();

    // Process 8 elements at a time using FMA
    let chunks = len / 8;
    for i in 0..chunks {
        let idx = i * 8;
        let va = _mm256_loadu_ps(a.as_ptr().add(idx));
        let vb = _mm256_loadu_ps(b.as_ptr().add(idx));
        let diff = _mm256_sub_ps(va, vb);
        // FMA: sum = diff * diff + sum (fused, more accurate)
        sum = _mm256_fmadd_ps(diff, diff, sum);
    }

    let mut result = horizontal_sum_avx(sum);

    // Handle remaining elements
    for i in (chunks * 8)..len {
        let d = a[i] - b[i];
        result += d * d;
    }

    result
}

#[cfg(target_arch = "aarch64")]
unsafe fn l2_squared_neon(a: &[f32], b: &[f32]) -> f32 {
    use std::arch::aarch64::*;

    let len = a.len();
    let mut sum = vdupq_n_f32(0.0);
    let chunks = len / 4;
    for i in 0..chunks {
        let idx = i * 4;
        let va = vld1q_f32(a.as_ptr().add(idx));
        let vb = vld1q_f32(b.as_ptr().add(idx));
        let diff = vsubq_f32(va, vb);
        sum = vfmaq_f32(sum, diff, diff);
    }

    let mut result = vaddvq_f32(sum);
    for i in (chunks * 4)..len {
        let d = a[i] - b[i];
        result += d * d;
    }
    result
}

// ============================================================================
// Dot Product
// ============================================================================

/// Compute dot product using the best available SIMD
#[inline]
pub fn dot_product_simd(a: &[f32], b: &[f32]) -> f32 {
    assert_eq!(a.len(), b.len(), "Vector dimensions must match");

    match simd_level() {
        #[cfg(target_arch = "x86_64")]
        SimdLevel::AvxFma => unsafe { dot_product_avx_fma(a, b) },
        #[cfg(target_arch = "x86_64")]
        SimdLevel::Avx => unsafe { dot_product_avx(a, b) },
        #[cfg(target_arch = "x86_64")]
        SimdLevel::Sse => unsafe { dot_product_sse(a, b) },
        #[cfg(target_arch = "aarch64")]
        SimdLevel::Neon => unsafe { dot_product_neon(a, b) },
        _ => dot_product_scalar(a, b),
    }
}

#[inline]
fn dot_product_scalar(a: &[f32], b: &[f32]) -> f32 {
    let mut sum = 0.0f32;
    for i in 0..a.len() {
        sum += a[i] * b[i];
    }
    sum
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "sse")]
unsafe fn dot_product_sse(a: &[f32], b: &[f32]) -> f32 {
    use std::arch::x86_64::*;

    let len = a.len();
    let mut sum = _mm_setzero_ps();

    let chunks = len / 4;
    for i in 0..chunks {
        let idx = i * 4;
        let va = _mm_loadu_ps(a.as_ptr().add(idx));
        let vb = _mm_loadu_ps(b.as_ptr().add(idx));
        let prod = _mm_mul_ps(va, vb);
        sum = _mm_add_ps(sum, prod);
    }

    let mut result = horizontal_sum_sse(sum);

    for i in (chunks * 4)..len {
        result += a[i] * b[i];
    }

    result
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx")]
unsafe fn dot_product_avx(a: &[f32], b: &[f32]) -> f32 {
    use std::arch::x86_64::*;

    let len = a.len();
    let mut sum = _mm256_setzero_ps();

    let chunks = len / 8;
    for i in 0..chunks {
        let idx = i * 8;
        let va = _mm256_loadu_ps(a.as_ptr().add(idx));
        let vb = _mm256_loadu_ps(b.as_ptr().add(idx));
        let prod = _mm256_mul_ps(va, vb);
        sum = _mm256_add_ps(sum, prod);
    }

    let mut result = horizontal_sum_avx(sum);

    for i in (chunks * 8)..len {
        result += a[i] * b[i];
    }

    result
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx", enable = "fma")]
unsafe fn dot_product_avx_fma(a: &[f32], b: &[f32]) -> f32 {
    use std::arch::x86_64::*;

    let len = a.len();
    let mut sum = _mm256_setzero_ps();

    let chunks = len / 8;
    for i in 0..chunks {
        let idx = i * 8;
        let va = _mm256_loadu_ps(a.as_ptr().add(idx));
        let vb = _mm256_loadu_ps(b.as_ptr().add(idx));
        // FMA: sum = va * vb + sum
        sum = _mm256_fmadd_ps(va, vb, sum);
    }

    let mut result = horizontal_sum_avx(sum);

    for i in (chunks * 8)..len {
        result += a[i] * b[i];
    }

    result
}

#[cfg(target_arch = "aarch64")]
unsafe fn dot_product_neon(a: &[f32], b: &[f32]) -> f32 {
    use std::arch::aarch64::*;

    let len = a.len();
    let mut sum = vdupq_n_f32(0.0);
    let chunks = len / 4;
    for i in 0..chunks {
        let idx = i * 4;
        let va = vld1q_f32(a.as_ptr().add(idx));
        let vb = vld1q_f32(b.as_ptr().add(idx));
        sum = vfmaq_f32(sum, va, vb);
    }

    let mut result = vaddvq_f32(sum);
    for i in (chunks * 4)..len {
        result += a[i] * b[i];
    }
    result
}

// ============================================================================
// L2 Norm (magnitude)
// ============================================================================

/// Compute L2 norm using the best available SIMD
#[inline]
pub fn l2_norm_simd(v: &[f32]) -> f32 {
    dot_product_simd(v, v).sqrt()
}

// ============================================================================
// Cosine Distance
// ============================================================================

/// Compute cosine distance using SIMD
#[inline]
pub fn cosine_distance_simd(a: &[f32], b: &[f32]) -> f32 {
    let dot = dot_product_simd(a, b);
    cosine_from_parts(dot, l2_norm_simd(a), l2_norm_simd(b))
}

#[inline]
fn cosine_from_parts(dot: f32, norm_a: f32, norm_b: f32) -> f32 {
    if norm_a == 0.0 || norm_b == 0.0 {
        return 1.0;
    }

    let similarity = (dot / (norm_a * norm_b)).clamp(-1.0, 1.0);
    1.0 - similarity
}

/// A single query reused across a scan or all layers of an HNSW traversal.
pub(crate) struct PreparedQuery<'a> {
    vector: &'a [f32],
    metric: DistanceMetric,
    norm: f32,
}

impl<'a> PreparedQuery<'a> {
    pub(crate) fn new(vector: &'a [f32], metric: DistanceMetric) -> Self {
        let norm = match metric {
            DistanceMetric::Cosine => l2_norm_simd(vector),
            _ => 0.0,
        };
        Self {
            vector,
            metric,
            norm,
        }
    }

    #[inline]
    pub(crate) fn distance(&self, target: &[f32]) -> f32 {
        match self.metric {
            DistanceMetric::L2 => l2_squared_simd(self.vector, target),
            DistanceMetric::InnerProduct => inner_product_distance_simd(self.vector, target),
            DistanceMetric::Cosine => {
                assert_eq!(
                    self.vector.len(),
                    target.len(),
                    "Vector dimensions must match"
                );
                let (dot, squared) = dot_and_squared_norm(self.vector, target);
                cosine_from_parts(dot, self.norm, squared.sqrt())
            }
        }
    }

    /// Cache-tiled 4-way batched distance evaluation.
    ///
    /// Loads each query vector chunk once and computes 4 independent candidate
    /// accumulators in lockstep, eliminating 4-cycle FMA dependency stalls and
    /// cutting query L1 loads by 4× while keeping each candidate's exact SIMD
    /// lane reduction order bit-identical to [`Self::distance`].
    #[inline]
    pub(crate) fn score_tile4(&self, targets: [&[f32]; 4]) -> [f32; 4] {
        for target in targets {
            assert_eq!(
                self.vector.len(),
                target.len(),
                "Vector dimensions must match"
            );
        }
        #[cfg(target_arch = "x86_64")]
        if simd_level() == SimdLevel::AvxFma {
            // SAFETY: runtime dispatch checked both AVX and FMA, and all 4
            // target lengths were asserted equal to `self.vector.len()`.
            return unsafe {
                match self.metric {
                    DistanceMetric::L2 => tile4_l2_squared_avx_fma(self.vector, targets),
                    DistanceMetric::InnerProduct => {
                        let dots = tile4_dot_avx_fma(self.vector, targets);
                        [-dots[0], -dots[1], -dots[2], -dots[3]]
                    }
                    DistanceMetric::Cosine => {
                        let (dots, norms_sq) = tile4_dot_and_norm_sq_avx_fma(self.vector, targets);
                        std::array::from_fn(|i| {
                            cosine_from_parts(dots[i], self.norm, norms_sq[i].sqrt())
                        })
                    }
                }
            };
        }
        #[cfg(target_arch = "aarch64")]
        {
            // SAFETY: NEON is mandatory on AArch64 and target lengths matched above.
            return unsafe {
                match self.metric {
                    DistanceMetric::L2 => tile4_l2_squared_neon(self.vector, targets),
                    DistanceMetric::InnerProduct => {
                        let dots = tile4_dot_neon(self.vector, targets);
                        [-dots[0], -dots[1], -dots[2], -dots[3]]
                    }
                    DistanceMetric::Cosine => {
                        let (dots, norms_sq) = tile4_dot_and_norm_sq_neon(self.vector, targets);
                        std::array::from_fn(|i| {
                            cosine_from_parts(dots[i], self.norm, norms_sq[i].sqrt())
                        })
                    }
                }
            };
        }
        #[cfg(all(target_arch = "wasm32", target_feature = "simd128"))]
        if self.metric == DistanceMetric::Cosine {
            return self.cosine_four(targets);
        }
        #[allow(unreachable_code)]
        [
            self.distance(targets[0]),
            self.distance(targets[1]),
            self.distance(targets[2]),
            self.distance(targets[3]),
        ]
    }

    pub(crate) fn score_candidates<'b, Id: Copy>(
        &self,
        targets: impl Iterator<Item = (Id, &'b [f32])>,
    ) -> Vec<(Id, f32)> {
        let use_tile4 = {
            #[cfg(target_arch = "x86_64")]
            {
                simd_level() == SimdLevel::AvxFma
            }
            #[cfg(target_arch = "aarch64")]
            {
                true
            }
            #[cfg(all(target_arch = "wasm32", target_feature = "simd128"))]
            {
                self.metric == DistanceMetric::Cosine
            }
            #[cfg(not(any(
                target_arch = "x86_64",
                target_arch = "aarch64",
                all(target_arch = "wasm32", target_feature = "simd128")
            )))]
            {
                false
            }
        };
        if use_tile4 {
            let mut scores = Vec::with_capacity(targets.size_hint().0);
            let mut targets = targets.fuse();
            loop {
                let group = std::array::from_fn(|_| targets.next());
                let [Some(a), Some(b), Some(c), Some(d)] = group else {
                    scores.extend(
                        group
                            .into_iter()
                            .flatten()
                            .map(|(id, v)| (id, self.distance(v))),
                    );
                    return scores;
                };
                let distances = self.score_tile4([a.1, b.1, c.1, d.1]);
                scores.extend([a.0, b.0, c.0, d.0].into_iter().zip(distances));
            }
        }
        targets.map(|(id, v)| (id, self.distance(v))).collect()
    }

    // Each lane owns one candidate. Splitting a single dot product across lanes
    // would reorder the additions and can change the ranking of near ties.
    #[cfg(all(target_arch = "wasm32", target_feature = "simd128"))]
    fn cosine_four(&self, targets: [&[f32]; 4]) -> [f32; 4] {
        use std::arch::wasm32::*;

        for target in targets {
            assert_eq!(
                self.vector.len(),
                target.len(),
                "Vector dimensions must match"
            );
        }
        let [a, b, c, d] = targets;
        let mut dot = f32x4_splat(0.0);
        let mut squared = f32x4_splat(0.0);
        for (i, &q) in self.vector.iter().enumerate() {
            let values = f32x4(a[i], b[i], c[i], d[i]);
            dot = f32x4_add(dot, f32x4_mul(f32x4_splat(q), values));
            squared = f32x4_add(squared, f32x4_mul(values, values));
        }
        let lanes = |v| {
            [
                f32x4_extract_lane::<0>(v),
                f32x4_extract_lane::<1>(v),
                f32x4_extract_lane::<2>(v),
                f32x4_extract_lane::<3>(v),
            ]
        };
        let dots = lanes(dot);
        let norms = lanes(f32x4_sqrt(squared));
        std::array::from_fn(|i| cosine_from_parts(dots[i], self.norm, norms[i]))
    }
}

#[inline]
fn dot_and_squared_norm(a: &[f32], b: &[f32]) -> (f32, f32) {
    #[cfg(target_arch = "x86_64")]
    match simd_level() {
        // SAFETY: the runtime dispatch checks both AVX and FMA.
        SimdLevel::AvxFma => return unsafe { dot_and_squared_norm_avx_fma(a, b) },
        // Preserve the existing reduction order on older CPUs.
        SimdLevel::Sse | SimdLevel::Avx => return (dot_product_simd(a, b), dot_product_simd(b, b)),
        SimdLevel::Scalar | SimdLevel::Neon => {}
    }
    #[cfg(target_arch = "aarch64")]
    {
        // SAFETY: NEON is mandatory on AArch64.
        return unsafe { dot_and_squared_norm_neon(a, b) };
    }

    #[allow(unreachable_code)]
    {
        let (mut dot, mut squared) = (0.0, 0.0);
        for (&x, &y) in a.iter().zip(b) {
            dot += x * y;
            squared += y * y;
        }
        (dot, squared)
    }
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx,fma")]
unsafe fn dot_and_squared_norm_avx_fma(a: &[f32], b: &[f32]) -> (f32, f32) {
    use std::arch::x86_64::*;

    // Keep the lane order, FMA and scalar tail of each original dot product.
    let (a_blocks, a_tail) = a.as_chunks::<8>();
    let (b_blocks, b_tail) = b.as_chunks::<8>();
    let mut ab = _mm256_setzero_ps();
    let mut bb = _mm256_setzero_ps();
    for (x, y) in a_blocks.iter().zip(b_blocks) {
        // SAFETY: each block contains exactly eight f32 values. Loads are unaligned.
        let x = _mm256_loadu_ps(x.as_ptr());
        let y = _mm256_loadu_ps(y.as_ptr());
        ab = _mm256_fmadd_ps(x, y, ab);
        bb = _mm256_fmadd_ps(y, y, bb);
    }
    let (mut dot, mut squared) = (horizontal_sum_avx(ab), horizontal_sum_avx(bb));
    for (&x, &y) in a_tail.iter().zip(b_tail) {
        dot += x * y;
        squared += y * y;
    }
    (dot, squared)
}

#[cfg(target_arch = "aarch64")]
unsafe fn dot_and_squared_norm_neon(a: &[f32], b: &[f32]) -> (f32, f32) {
    use std::arch::aarch64::*;

    let len = a.len();
    let chunks = len / 4;
    let mut ab = vdupq_n_f32(0.0);
    let mut bb = vdupq_n_f32(0.0);
    for i in 0..chunks {
        let idx = i * 4;
        let x = vld1q_f32(a.as_ptr().add(idx));
        let y = vld1q_f32(b.as_ptr().add(idx));
        ab = vfmaq_f32(ab, x, y);
        bb = vfmaq_f32(bb, y, y);
    }
    let (mut dot, mut squared) = (vaddvq_f32(ab), vaddvq_f32(bb));
    for i in (chunks * 4)..len {
        let x = a[i];
        let y = b[i];
        dot += x * y;
        squared += y * y;
    }
    (dot, squared)
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx,fma")]
unsafe fn tile4_l2_squared_avx_fma(q: &[f32], t: [&[f32]; 4]) -> [f32; 4] {
    use std::arch::x86_64::*;

    let len = q.len();
    let chunks = len / 8;
    let mut s0 = _mm256_setzero_ps();
    let mut s1 = _mm256_setzero_ps();
    let mut s2 = _mm256_setzero_ps();
    let mut s3 = _mm256_setzero_ps();

    let qp = q.as_ptr();
    let p0 = t[0].as_ptr();
    let p1 = t[1].as_ptr();
    let p2 = t[2].as_ptr();
    let p3 = t[3].as_ptr();

    for i in 0..chunks {
        let idx = i * 8;
        let vq = _mm256_loadu_ps(qp.add(idx));
        let d0 = _mm256_sub_ps(vq, _mm256_loadu_ps(p0.add(idx)));
        let d1 = _mm256_sub_ps(vq, _mm256_loadu_ps(p1.add(idx)));
        let d2 = _mm256_sub_ps(vq, _mm256_loadu_ps(p2.add(idx)));
        let d3 = _mm256_sub_ps(vq, _mm256_loadu_ps(p3.add(idx)));
        s0 = _mm256_fmadd_ps(d0, d0, s0);
        s1 = _mm256_fmadd_ps(d1, d1, s1);
        s2 = _mm256_fmadd_ps(d2, d2, s2);
        s3 = _mm256_fmadd_ps(d3, d3, s3);
    }

    let mut out = [
        horizontal_sum_avx(s0),
        horizontal_sum_avx(s1),
        horizontal_sum_avx(s2),
        horizontal_sum_avx(s3),
    ];
    for i in (chunks * 8)..len {
        let qv = q[i];
        let d0 = qv - t[0][i];
        let d1 = qv - t[1][i];
        let d2 = qv - t[2][i];
        let d3 = qv - t[3][i];
        out[0] += d0 * d0;
        out[1] += d1 * d1;
        out[2] += d2 * d2;
        out[3] += d3 * d3;
    }
    out
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx,fma")]
unsafe fn tile4_dot_avx_fma(q: &[f32], t: [&[f32]; 4]) -> [f32; 4] {
    use std::arch::x86_64::*;

    let len = q.len();
    let chunks = len / 8;
    let mut s0 = _mm256_setzero_ps();
    let mut s1 = _mm256_setzero_ps();
    let mut s2 = _mm256_setzero_ps();
    let mut s3 = _mm256_setzero_ps();

    let qp = q.as_ptr();
    let p0 = t[0].as_ptr();
    let p1 = t[1].as_ptr();
    let p2 = t[2].as_ptr();
    let p3 = t[3].as_ptr();

    for i in 0..chunks {
        let idx = i * 8;
        let vq = _mm256_loadu_ps(qp.add(idx));
        s0 = _mm256_fmadd_ps(vq, _mm256_loadu_ps(p0.add(idx)), s0);
        s1 = _mm256_fmadd_ps(vq, _mm256_loadu_ps(p1.add(idx)), s1);
        s2 = _mm256_fmadd_ps(vq, _mm256_loadu_ps(p2.add(idx)), s2);
        s3 = _mm256_fmadd_ps(vq, _mm256_loadu_ps(p3.add(idx)), s3);
    }

    let mut out = [
        horizontal_sum_avx(s0),
        horizontal_sum_avx(s1),
        horizontal_sum_avx(s2),
        horizontal_sum_avx(s3),
    ];
    for i in (chunks * 8)..len {
        let qv = q[i];
        out[0] += qv * t[0][i];
        out[1] += qv * t[1][i];
        out[2] += qv * t[2][i];
        out[3] += qv * t[3][i];
    }
    out
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx,fma")]
unsafe fn tile4_dot_and_norm_sq_avx_fma(q: &[f32], t: [&[f32]; 4]) -> ([f32; 4], [f32; 4]) {
    use std::arch::x86_64::*;

    let len = q.len();
    let chunks = len / 8;
    let mut ab0 = _mm256_setzero_ps();
    let mut ab1 = _mm256_setzero_ps();
    let mut ab2 = _mm256_setzero_ps();
    let mut ab3 = _mm256_setzero_ps();
    let mut bb0 = _mm256_setzero_ps();
    let mut bb1 = _mm256_setzero_ps();
    let mut bb2 = _mm256_setzero_ps();
    let mut bb3 = _mm256_setzero_ps();

    let qp = q.as_ptr();
    let p0 = t[0].as_ptr();
    let p1 = t[1].as_ptr();
    let p2 = t[2].as_ptr();
    let p3 = t[3].as_ptr();

    for i in 0..chunks {
        let idx = i * 8;
        let vq = _mm256_loadu_ps(qp.add(idx));
        let v0 = _mm256_loadu_ps(p0.add(idx));
        let v1 = _mm256_loadu_ps(p1.add(idx));
        let v2 = _mm256_loadu_ps(p2.add(idx));
        let v3 = _mm256_loadu_ps(p3.add(idx));
        ab0 = _mm256_fmadd_ps(vq, v0, ab0);
        bb0 = _mm256_fmadd_ps(v0, v0, bb0);
        ab1 = _mm256_fmadd_ps(vq, v1, ab1);
        bb1 = _mm256_fmadd_ps(v1, v1, bb1);
        ab2 = _mm256_fmadd_ps(vq, v2, ab2);
        bb2 = _mm256_fmadd_ps(v2, v2, bb2);
        ab3 = _mm256_fmadd_ps(vq, v3, ab3);
        bb3 = _mm256_fmadd_ps(v3, v3, bb3);
    }

    let mut dots = [
        horizontal_sum_avx(ab0),
        horizontal_sum_avx(ab1),
        horizontal_sum_avx(ab2),
        horizontal_sum_avx(ab3),
    ];
    let mut norms_sq = [
        horizontal_sum_avx(bb0),
        horizontal_sum_avx(bb1),
        horizontal_sum_avx(bb2),
        horizontal_sum_avx(bb3),
    ];
    for i in (chunks * 8)..len {
        let qv = q[i];
        for j in 0..4 {
            let tv = t[j][i];
            dots[j] += qv * tv;
            norms_sq[j] += tv * tv;
        }
    }
    (dots, norms_sq)
}

#[cfg(target_arch = "aarch64")]
unsafe fn tile4_l2_squared_neon(q: &[f32], t: [&[f32]; 4]) -> [f32; 4] {
    use std::arch::aarch64::*;

    let len = q.len();
    let chunks = len / 4;
    let mut s0 = vdupq_n_f32(0.0);
    let mut s1 = vdupq_n_f32(0.0);
    let mut s2 = vdupq_n_f32(0.0);
    let mut s3 = vdupq_n_f32(0.0);

    let qp = q.as_ptr();
    let p0 = t[0].as_ptr();
    let p1 = t[1].as_ptr();
    let p2 = t[2].as_ptr();
    let p3 = t[3].as_ptr();

    for i in 0..chunks {
        let idx = i * 4;
        let vq = vld1q_f32(qp.add(idx));
        let d0 = vsubq_f32(vq, vld1q_f32(p0.add(idx)));
        let d1 = vsubq_f32(vq, vld1q_f32(p1.add(idx)));
        let d2 = vsubq_f32(vq, vld1q_f32(p2.add(idx)));
        let d3 = vsubq_f32(vq, vld1q_f32(p3.add(idx)));
        s0 = vfmaq_f32(s0, d0, d0);
        s1 = vfmaq_f32(s1, d1, d1);
        s2 = vfmaq_f32(s2, d2, d2);
        s3 = vfmaq_f32(s3, d3, d3);
    }

    let mut out = [
        vaddvq_f32(s0),
        vaddvq_f32(s1),
        vaddvq_f32(s2),
        vaddvq_f32(s3),
    ];
    for i in (chunks * 4)..len {
        let qv = q[i];
        for j in 0..4 {
            let d = qv - t[j][i];
            out[j] += d * d;
        }
    }
    out
}

#[cfg(target_arch = "aarch64")]
unsafe fn tile4_dot_neon(q: &[f32], t: [&[f32]; 4]) -> [f32; 4] {
    use std::arch::aarch64::*;

    let len = q.len();
    let chunks = len / 4;
    let mut s0 = vdupq_n_f32(0.0);
    let mut s1 = vdupq_n_f32(0.0);
    let mut s2 = vdupq_n_f32(0.0);
    let mut s3 = vdupq_n_f32(0.0);

    let qp = q.as_ptr();
    let p0 = t[0].as_ptr();
    let p1 = t[1].as_ptr();
    let p2 = t[2].as_ptr();
    let p3 = t[3].as_ptr();

    for i in 0..chunks {
        let idx = i * 4;
        let vq = vld1q_f32(qp.add(idx));
        s0 = vfmaq_f32(s0, vq, vld1q_f32(p0.add(idx)));
        s1 = vfmaq_f32(s1, vq, vld1q_f32(p1.add(idx)));
        s2 = vfmaq_f32(s2, vq, vld1q_f32(p2.add(idx)));
        s3 = vfmaq_f32(s3, vq, vld1q_f32(p3.add(idx)));
    }

    let mut out = [
        vaddvq_f32(s0),
        vaddvq_f32(s1),
        vaddvq_f32(s2),
        vaddvq_f32(s3),
    ];
    for i in (chunks * 4)..len {
        let qv = q[i];
        for j in 0..4 {
            out[j] += qv * t[j][i];
        }
    }
    out
}

#[cfg(target_arch = "aarch64")]
unsafe fn tile4_dot_and_norm_sq_neon(q: &[f32], t: [&[f32]; 4]) -> ([f32; 4], [f32; 4]) {
    use std::arch::aarch64::*;

    let len = q.len();
    let chunks = len / 4;
    let mut ab0 = vdupq_n_f32(0.0);
    let mut ab1 = vdupq_n_f32(0.0);
    let mut ab2 = vdupq_n_f32(0.0);
    let mut ab3 = vdupq_n_f32(0.0);
    let mut bb0 = vdupq_n_f32(0.0);
    let mut bb1 = vdupq_n_f32(0.0);
    let mut bb2 = vdupq_n_f32(0.0);
    let mut bb3 = vdupq_n_f32(0.0);

    let qp = q.as_ptr();
    let p0 = t[0].as_ptr();
    let p1 = t[1].as_ptr();
    let p2 = t[2].as_ptr();
    let p3 = t[3].as_ptr();

    for i in 0..chunks {
        let idx = i * 4;
        let vq = vld1q_f32(qp.add(idx));
        let v0 = vld1q_f32(p0.add(idx));
        let v1 = vld1q_f32(p1.add(idx));
        let v2 = vld1q_f32(p2.add(idx));
        let v3 = vld1q_f32(p3.add(idx));
        ab0 = vfmaq_f32(ab0, vq, v0);
        bb0 = vfmaq_f32(bb0, v0, v0);
        ab1 = vfmaq_f32(ab1, vq, v1);
        bb1 = vfmaq_f32(bb1, v1, v1);
        ab2 = vfmaq_f32(ab2, vq, v2);
        bb2 = vfmaq_f32(bb2, v2, v2);
        ab3 = vfmaq_f32(ab3, vq, v3);
        bb3 = vfmaq_f32(bb3, v3, v3);
    }

    let mut dots = [
        vaddvq_f32(ab0),
        vaddvq_f32(ab1),
        vaddvq_f32(ab2),
        vaddvq_f32(ab3),
    ];
    let mut norms_sq = [
        vaddvq_f32(bb0),
        vaddvq_f32(bb1),
        vaddvq_f32(bb2),
        vaddvq_f32(bb3),
    ];
    for i in (chunks * 4)..len {
        let qv = q[i];
        for j in 0..4 {
            let tv = t[j][i];
            dots[j] += qv * tv;
            norms_sq[j] += tv * tv;
        }
    }
    (dots, norms_sq)
}

/// Compute inner product distance using SIMD
#[inline]
pub fn inner_product_distance_simd(a: &[f32], b: &[f32]) -> f32 {
    -dot_product_simd(a, b)
}

// ============================================================================
// Unified Distance Function
// ============================================================================

/// Compute distance using SIMD with the specified metric
#[inline]
pub fn distance_simd(a: &[f32], b: &[f32], metric: DistanceMetric) -> f32 {
    match metric {
        DistanceMetric::L2 => l2_squared_simd(a, b),
        DistanceMetric::Cosine => cosine_distance_simd(a, b),
        DistanceMetric::InnerProduct => inner_product_distance_simd(a, b),
    }
}

// ============================================================================
// Batch Operations (for processing multiple vectors efficiently)
// ============================================================================

/// Compute distances from a query vector to multiple target vectors
/// Returns (index, distance) pairs sorted by distance
pub fn batch_distances(
    query: &[f32],
    targets: &[Vec<f32>],
    metric: DistanceMetric,
    top_k: usize,
) -> Vec<(usize, f32)> {
    let query = PreparedQuery::new(query, metric);
    let mut results = query.score_candidates(targets.iter().map(Vec::as_slice).enumerate());

    // Partial sort for top-k (more efficient than full sort)
    if top_k < results.len() {
        results.select_nth_unstable_by(top_k, |a, b| {
            a.1.partial_cmp(&b.1)
                .unwrap_or(std::cmp::Ordering::Equal)
                .then_with(|| a.0.cmp(&b.0))
        });
        results.truncate(top_k);
    }

    results.sort_by(|a, b| {
        a.1.partial_cmp(&b.1)
            .unwrap_or(std::cmp::Ordering::Equal)
            .then_with(|| a.0.cmp(&b.0))
    });
    results
}

// ============================================================================
// Tests
// ============================================================================

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_simd_level_detection() {
        let level = simd_level();
        println!("Detected SIMD level: {:?}", level);
        // Should detect at least scalar on any platform
        assert!(matches!(
            level,
            SimdLevel::Scalar
                | SimdLevel::Sse
                | SimdLevel::Avx
                | SimdLevel::AvxFma
                | SimdLevel::Neon
        ));
    }

    #[test]
    fn tiled_four_way_kernel_matches_single_simd_bit_exactly_across_metrics_and_dims() {
        for metric in [
            DistanceMetric::L2,
            DistanceMetric::Cosine,
            DistanceMetric::InnerProduct,
        ] {
            for dim in [0, 1, 3, 4, 7, 8, 9, 15, 16, 17, 63, 128, 384, 768, 1536] {
                let query: Vec<f32> = (0..dim).map(|i| ((i % 23) as f32) * 0.13 - 1.4).collect();
                let targets: Vec<Vec<f32>> = (0..11)
                    .map(|row| {
                        if row == 0 {
                            vec![0.0; dim]
                        } else {
                            (0..dim)
                                .map(|i| (((i * 7 + row * 19) % 29) as f32) * 0.09 - 1.1)
                                .collect()
                        }
                    })
                    .collect();
                let prepared = PreparedQuery::new(&query, metric);
                let batched = prepared
                    .score_candidates(targets.iter().enumerate().map(|(i, v)| (i, v.as_slice())));
                assert_eq!(batched.len(), targets.len());
                for (idx, got) in batched {
                    let want = distance_simd(&query, &targets[idx], metric);
                    assert_eq!(
                        got.to_bits(),
                        want.to_bits(),
                        "tile4 bit mismatch metric={metric:?} dim={dim} idx={idx}: got={got} want={want}"
                    );
                }
            }
        }
    }

    #[test]
    fn test_l2_squared_simd_identical() {
        let a = vec![1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0];
        let b = vec![1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0];
        assert!((l2_squared_simd(&a, &b) - 0.0).abs() < 1e-6);
    }

    #[test]
    fn test_l2_squared_simd_simple() {
        let a = vec![0.0, 0.0, 0.0, 0.0];
        let b = vec![1.0, 0.0, 0.0, 0.0];
        assert!((l2_squared_simd(&a, &b) - 1.0).abs() < 1e-6);
    }

    #[test]
    fn test_l2_squared_simd_vs_scalar() {
        let a: Vec<f32> = (0..256).map(|i| i as f32 * 0.1).collect();
        let b: Vec<f32> = (0..256).map(|i| (i + 1) as f32 * 0.1).collect();

        let simd_result = l2_squared_simd(&a, &b);
        let scalar_result = l2_squared_scalar(&a, &b);

        assert!(
            (simd_result - scalar_result).abs() < 1e-3,
            "SIMD: {}, Scalar: {}",
            simd_result,
            scalar_result
        );
    }

    #[test]
    fn test_dot_product_simd() {
        let a = vec![1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0];
        let b = vec![1.0, 1.0, 1.0, 1.0, 1.0, 1.0, 1.0, 1.0];
        let result = dot_product_simd(&a, &b);
        assert!((result - 36.0).abs() < 1e-6); // 1+2+3+4+5+6+7+8 = 36
    }

    #[test]
    fn test_dot_product_simd_vs_scalar() {
        let a: Vec<f32> = (0..256).map(|i| i as f32 * 0.1).collect();
        let b: Vec<f32> = (0..256).map(|i| (i + 1) as f32 * 0.1).collect();

        let simd_result = dot_product_simd(&a, &b);
        let scalar_result = dot_product_scalar(&a, &b);

        assert!(
            (simd_result - scalar_result).abs() < 1.0, // Larger tolerance for accumulated FP
            "SIMD: {}, Scalar: {}",
            simd_result,
            scalar_result
        );
    }

    #[test]
    fn test_l2_norm_simd() {
        let v = vec![3.0, 4.0, 0.0, 0.0];
        assert!((l2_norm_simd(&v) - 5.0).abs() < 1e-6);
    }

    #[test]
    fn test_cosine_distance_simd_identical() {
        let a = vec![1.0, 0.0, 0.0, 0.0];
        let b = vec![1.0, 0.0, 0.0, 0.0];
        assert!((cosine_distance_simd(&a, &b) - 0.0).abs() < 1e-6);
    }

    #[test]
    fn test_cosine_distance_simd_orthogonal() {
        let a = vec![1.0, 0.0, 0.0, 0.0];
        let b = vec![0.0, 1.0, 0.0, 0.0];
        assert!((cosine_distance_simd(&a, &b) - 1.0).abs() < 1e-6);
    }

    #[test]
    fn prepared_cosine_preserves_distance_bits_and_near_tie_order() {
        for dim in [0, 1, 3, 7, 8, 9, 15, 16, 17, 63, 384, 767, 768, 769, 1536] {
            let query: Vec<_> = (0..dim).map(|i| (i % 19) as f32 / 9.0 - 1.0).collect();
            let mut targets = vec![vec![0.0; dim], query.clone(), query.clone()];
            for offset in 0..8 {
                targets.push(
                    query
                        .iter()
                        .enumerate()
                        .map(|(i, x)| x + ((i + offset) % 13) as f32 * 0.00005)
                        .collect(),
                );
            }
            for count in 0..=targets.len() {
                let mut expected: Vec<_> = targets[..count]
                    .iter()
                    .enumerate()
                    .map(|(i, v)| (i, cosine_distance_simd(&query, v)))
                    .collect();
                expected.sort_by(|a, b| a.1.total_cmp(&b.1).then(a.0.cmp(&b.0)));
                for k in [0, 3, count] {
                    let actual =
                        batch_distances(&query, &targets[..count], DistanceMetric::Cosine, k);
                    assert_eq!(actual.len(), count.min(k));
                    for ((id, distance), &(want_id, want_distance)) in
                        actual.into_iter().zip(&expected)
                    {
                        assert_eq!((id, distance.to_bits()), (want_id, want_distance.to_bits()));
                    }
                }
            }
        }
    }

    #[test]
    #[should_panic(expected = "Vector dimensions must match")]
    fn prepared_cosine_rejects_a_mismatched_candidate() {
        let mut targets = vec![vec![1.0; 8]; 4];
        targets[2].pop();
        batch_distances(&[1.0; 8], &targets, DistanceMetric::Cosine, 1);
    }

    #[test]
    fn test_batch_distances() {
        let query = vec![0.0, 0.0, 0.0, 0.0];
        let targets = vec![
            vec![1.0, 0.0, 0.0, 0.0], // distance = 1.0
            vec![2.0, 0.0, 0.0, 0.0], // distance = 4.0
            vec![0.5, 0.0, 0.0, 0.0], // distance = 0.25
        ];

        let results = batch_distances(&query, &targets, DistanceMetric::L2, 2);
        assert_eq!(results.len(), 2);
        assert_eq!(results[0].0, 2); // Closest is index 2 (distance 0.25)
        assert_eq!(results[1].0, 0); // Second is index 0 (distance 1.0)
    }

    #[test]
    fn test_odd_length_vectors() {
        // Test vectors that don't align to SIMD width
        let a = vec![1.0, 2.0, 3.0, 4.0, 5.0]; // 5 elements
        let b = vec![5.0, 4.0, 3.0, 2.0, 1.0];

        let simd_result = l2_squared_simd(&a, &b);
        let expected = 16.0 + 4.0 + 0.0 + 4.0 + 16.0; // = 40.0
        assert!((simd_result - expected).abs() < 1e-6);
    }

    #[test]
    fn test_large_vectors() {
        // Test with large vectors (1536 dimensions like text-embedding-3-large)
        let a: Vec<f32> = (0..1536).map(|i| (i as f32).sin()).collect();
        let b: Vec<f32> = (0..1536).map(|i| (i as f32).cos()).collect();

        let simd_result = l2_squared_simd(&a, &b);
        let scalar_result = l2_squared_scalar(&a, &b);

        assert!(
            (simd_result - scalar_result).abs() / scalar_result.abs() < 1e-5,
            "Relative error too large: SIMD={}, Scalar={}",
            simd_result,
            scalar_result
        );
    }
}
