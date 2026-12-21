//! HyperLogLog — Probabilistic Cardinality Estimation
//!
//! Estimates the number of distinct elements in a set using 16,384 default
//! registers (~16 KiB) with ~0.81% standard error. Based on the HyperLogLog
//! algorithm by Flajolet et al. with bias correction.
//!
//! # Example
//! ```rust
//! use reddb_server::storage::primitives::HyperLogLog;
//! let mut hll = HyperLogLog::new();
//! hll.add(b"user1");
//! hll.add(b"user2");
//! hll.add(b"user1"); // duplicate
//! assert!(hll.count() >= 2); // approximately 2
//! ```

const DEFAULT_PRECISION: u8 = 14;
const MIN_PRECISION: u8 = 4;
const MAX_PRECISION: u8 = 18;

/// HyperLogLog cardinality estimator
#[derive(Debug, Clone)]
pub struct HyperLogLog {
    precision: u8,
    /// Registers storing max leading zeros + 1
    registers: Vec<u8>,
}

impl HyperLogLog {
    /// Create a new HLL with 16,384 registers (~16 KiB memory)
    pub fn new() -> Self {
        Self::with_precision(DEFAULT_PRECISION).expect("default HLL precision is valid")
    }

    pub fn with_precision(precision: u8) -> Option<Self> {
        if !(MIN_PRECISION..=MAX_PRECISION).contains(&precision) {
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

    /// Add an element to the HLL
    pub fn add(&mut self, data: &[u8]) {
        let hash = Self::hash(data);
        let precision = self.precision as u32;
        let index = (hash >> (64 - precision)) as usize;
        let remaining = (hash << precision) | (1 << (precision - 1)); // ensure non-zero
        let rho = remaining.leading_zeros() as u8 + 1;
        if rho > self.registers[index] {
            self.registers[index] = rho;
        }
    }

    /// Add an unsigned 64-bit integer encoded as canonical unsigned decimal
    /// ASCII without heap allocation (`B-78b`).
    pub fn add_u64_decimal(&mut self, mut value: u64) {
        let mut buf = [0u8; 20];
        let mut idx = buf.len();
        if value == 0 {
            idx -= 1;
            buf[idx] = b'0';
        } else {
            while value > 0 {
                idx -= 1;
                buf[idx] = b'0' + (value % 10) as u8;
                value /= 10;
            }
        }
        self.add(&buf[idx..]);
    }

    /// Estimate the cardinality (number of distinct elements)
    pub fn count(&self) -> u64 {
        let m = self.registers.len() as f64;
        let alpha = 0.7213 / (1.0 + 1.079 / m);

        // Harmonic mean of 2^(-register[i]).
        // For every u8 register value r in 0..=255, 2^(-r) is an exact normal
        // IEEE-754 f64 with biased exponent (1023 - r) and zero mantissa
        // (`B-78b`), bit-for-bit identical to `2.0f64.powi(-(r as i32))`.
        let mut sum = 0.0f64;
        let mut zeros = 0u32;
        for &reg in &self.registers {
            sum += f64::from_bits((1023u64 - u64::from(reg)) << 52);
            zeros += u32::from(reg == 0);
        }

        let raw_estimate = alpha * m * m / sum;

        // Small range correction (linear counting)
        if raw_estimate <= 2.5 * m && zeros > 0 {
            let lc = m * (m / zeros as f64).ln();
            return lc as u64;
        }

        // Large range correction (for 64-bit hashes this is rarely needed)
        let two_pow_64 = 2.0f64.powi(64);
        if raw_estimate > two_pow_64 / 30.0 {
            let corrected = -two_pow_64 * (1.0 - raw_estimate / two_pow_64).ln();
            return corrected as u64;
        }

        raw_estimate as u64
    }

    /// Merge another HLL into this one (union) using branchless byte-wise max
    /// over equal-precision, equal-length register slices (`B-78b`).
    pub fn merge(&mut self, other: &HyperLogLog) {
        if self.precision != other.precision || self.registers.len() != other.registers.len() {
            return;
        }
        for (dst, &src) in self.registers.iter_mut().zip(other.registers.iter()) {
            *dst = (*dst).max(src);
        }
    }

    /// Merge a raw register slice into this HLL when lengths match (`B-78b`).
    pub fn merge_registers(&mut self, other_registers: &[u8]) -> bool {
        if self.registers.len() != other_registers.len() {
            return false;
        }
        for (dst, &src) in self.registers.iter_mut().zip(other_registers.iter()) {
            *dst = (*dst).max(src);
        }
        true
    }

    /// Create a merged HLL from two HLLs without modifying either
    pub fn merged(a: &HyperLogLog, b: &HyperLogLog) -> HyperLogLog {
        let mut result = HyperLogLog::with_precision(a.precision).unwrap_or_default();
        if a.precision != b.precision || a.registers.len() != b.registers.len() {
            return result;
        }
        for ((dst, &lhs), &rhs) in result
            .registers
            .iter_mut()
            .zip(a.registers.iter())
            .zip(b.registers.iter())
        {
            *dst = lhs.max(rhs);
        }
        result
    }

    /// Deterministic BLAKE3 hex digest of the raw register array (`B-78b`).
    pub fn register_digest_hex(&self) -> String {
        blake3::hash(&self.registers).to_hex().to_string()
    }

    /// Clear the HLL
    pub fn clear(&mut self) {
        for reg in &mut self.registers {
            *reg = 0;
        }
    }

    /// Memory usage in bytes
    pub fn memory_bytes(&self) -> usize {
        std::mem::size_of::<Self>() + self.registers.len()
    }

    /// Serialize to bytes
    pub fn as_bytes(&self) -> &[u8] {
        &self.registers
    }

    /// Deserialize from bytes
    pub fn from_bytes(bytes: Vec<u8>) -> Option<Self> {
        let precision = bytes.len().checked_ilog2()? as u8;
        if 1usize << precision != bytes.len()
            || !(MIN_PRECISION..=MAX_PRECISION).contains(&precision)
        {
            return None;
        }
        Some(Self {
            precision,
            registers: bytes,
        })
    }

    /// FNV-1a hash producing a 64-bit value
    fn hash(data: &[u8]) -> u64 {
        let mut hash = 0xcbf29ce484222325u64;
        for &byte in data {
            hash ^= byte as u64;
            hash = hash.wrapping_mul(0x100000001b3);
        }
        // Finalizer: mix bits for better distribution
        hash ^= hash >> 33;
        hash = hash.wrapping_mul(0xff51afd7ed558ccd);
        hash ^= hash >> 33;
        hash = hash.wrapping_mul(0xc4ceb9fe1a85ec53);
        hash ^= hash >> 33;
        hash
    }
}

impl Default for HyperLogLog {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_hll_empty() {
        let hll = HyperLogLog::new();
        assert_eq!(hll.count(), 0);
    }

    #[test]
    fn test_hll_single() {
        let mut hll = HyperLogLog::new();
        hll.add(b"hello");
        assert!(hll.count() >= 1);
        assert!(hll.count() <= 3); // some margin for probabilistic nature
    }

    #[test]
    fn test_hll_duplicates() {
        let mut hll = HyperLogLog::new();
        for _ in 0..1000 {
            hll.add(b"same_value");
        }
        // Should still be ~1
        assert!(hll.count() <= 3);
    }

    #[test]
    fn test_hll_accuracy_1k() {
        let mut hll = HyperLogLog::new();
        let n = 1000;
        for i in 0..n {
            let key = format!("element_{}", i);
            hll.add(key.as_bytes());
        }
        let estimate = hll.count();
        let error = (estimate as f64 - n as f64).abs() / n as f64;
        println!(
            "HLL 1K: actual={n}, estimate={estimate}, error={:.2}%",
            error * 100.0
        );
        assert!(error < 0.10, "Error {error:.4} exceeds 10% for 1K elements");
    }

    #[test]
    fn test_hll_accuracy_100k() {
        let mut hll = HyperLogLog::new();
        let n = 100_000;
        for i in 0..n {
            let key = format!("user_{}", i);
            hll.add(key.as_bytes());
        }
        let estimate = hll.count();
        let error = (estimate as f64 - n as f64).abs() / n as f64;
        println!(
            "HLL 100K: actual={n}, estimate={estimate}, error={:.2}%",
            error * 100.0
        );
        assert!(
            error < 0.05,
            "Error {error:.4} exceeds 5% for 100K elements"
        );
    }

    #[test]
    fn test_hll_merge() {
        let mut hll1 = HyperLogLog::new();
        let mut hll2 = HyperLogLog::new();

        for i in 0..500 {
            hll1.add(format!("a_{}", i).as_bytes());
        }
        for i in 0..500 {
            hll2.add(format!("b_{}", i).as_bytes());
        }

        let count1 = hll1.count();
        let count2 = hll2.count();

        hll1.merge(&hll2);
        let merged_count = hll1.count();

        // Merged count should be roughly count1 + count2 (no overlap)
        assert!(merged_count > count1);
        assert!(merged_count > count2);
        let error = (merged_count as f64 - 1000.0).abs() / 1000.0;
        assert!(error < 0.10);
    }

    #[test]
    fn test_hll_serialization() {
        let mut hll = HyperLogLog::new();
        hll.add(b"test1");
        hll.add(b"test2");

        let bytes = hll.as_bytes().to_vec();
        let restored = HyperLogLog::from_bytes(bytes).unwrap();
        assert_eq!(hll.count(), restored.count());
    }

    #[test]
    fn test_hll_memory() {
        let hll = HyperLogLog::new();
        let mem = hll.memory_bytes();
        // Should be around 16KB + struct overhead
        assert!(mem >= 16384);
        assert!(mem < 20000);
    }

    fn reference_hll_count(registers: &[u8]) -> u64 {
        let m = registers.len() as f64;
        let alpha = 0.7213 / (1.0 + 1.079 / m);
        let mut sum = 0.0f64;
        let mut zeros = 0u32;
        for &reg in registers {
            sum += 2.0f64.powi(-(reg as i32));
            if reg == 0 {
                zeros += 1;
            }
        }
        let raw_estimate = alpha * m * m / sum;
        if raw_estimate <= 2.5 * m && zeros > 0 {
            return (m * (m / zeros as f64).ln()) as u64;
        }
        let two_pow_64 = 2.0f64.powi(64);
        if raw_estimate > two_pow_64 / 30.0 {
            return (-two_pow_64 * (1.0 - raw_estimate / two_pow_64).ln()) as u64;
        }
        raw_estimate as u64
    }

    #[test]
    fn b78_hll_bit_trick_exact_all_256_register_values() {
        for r in 0u8..=255u8 {
            let bit_trick = f64::from_bits((1023u64 - u64::from(r)) << 52);
            let reference = 2.0f64.powi(-(r as i32));
            assert_eq!(
                bit_trick.to_bits(),
                reference.to_bits(),
                "bit-trick mismatch for register value {r}"
            );
        }
    }

    #[test]
    fn b78_hll_register_and_estimate_parity_all_precisions_p4_to_p18() {
        for p in MIN_PRECISION..=MAX_PRECISION {
            // 1. Overlapping dense streams + multi-way merge parity against single-pass raw HLL.
            let mut raw = HyperLogLog::with_precision(p).expect("raw");
            let mut a = HyperLogLog::with_precision(p).expect("a");
            let mut b = HyperLogLog::with_precision(p).expect("b");
            let mut c = HyperLogLog::with_precision(p).expect("c");

            for id in 0u64..1_200 {
                a.add_u64_decimal(id);
                raw.add(id.to_string().as_bytes());
            }
            for id in 600u64..2_000 {
                b.add_u64_decimal(id);
                raw.add(id.to_string().as_bytes());
            }
            for id in 1_800u64..2_400 {
                c.add_u64_decimal(id);
                raw.add(id.to_string().as_bytes());
            }

            let merged_ab = HyperLogLog::merged(&a, &b);
            let mut merged_abc = merged_ab.clone();
            merged_abc.merge(&c);
            assert_eq!(merged_abc.as_bytes(), raw.as_bytes(), "precision {p}");
            assert_eq!(
                merged_abc.register_digest_hex(),
                raw.register_digest_hex(),
                "digest precision {p}"
            );
            assert_eq!(merged_abc.count(), reference_hll_count(raw.as_bytes()));

            let mut via_slice = a.clone();
            assert!(via_slice.merge_registers(b.as_bytes()));
            assert!(via_slice.merge_registers(c.as_bytes()));
            assert_eq!(via_slice.as_bytes(), raw.as_bytes());
            assert_eq!(via_slice.count(), raw.count());

            // 2. Sparse control (small linear-counting regime).
            let mut sparse_raw = HyperLogLog::with_precision(p).expect("sparse raw");
            let mut sparse_a = HyperLogLog::with_precision(p).expect("sparse a");
            let mut sparse_b = HyperLogLog::with_precision(p).expect("sparse b");
            for id in [0u64, 7, 42, 999_999] {
                sparse_a.add_u64_decimal(id);
                sparse_raw.add(id.to_string().as_bytes());
            }
            for id in [42u64, 123_456, u64::MAX] {
                sparse_b.add_u64_decimal(id);
                sparse_raw.add(id.to_string().as_bytes());
            }
            sparse_a.merge(&sparse_b);
            assert_eq!(sparse_a.as_bytes(), sparse_raw.as_bytes());
            assert_eq!(
                sparse_a.count(),
                reference_hll_count(sparse_raw.as_bytes()),
                "sparse precision {p}"
            );
        }

        // 3. Mismatched precision guard must leave receiver unchanged.
        let mut p10 = HyperLogLog::with_precision(10).expect("p10");
        p10.add_u64_decimal(12345);
        let before = p10.as_bytes().to_vec();
        let mut p12 = HyperLogLog::with_precision(12).expect("p12");
        p12.add_u64_decimal(99999);
        p10.merge(&p12);
        assert_eq!(p10.as_bytes(), before.as_slice());
        assert!(!p10.merge_registers(p12.as_bytes()));
    }
}
