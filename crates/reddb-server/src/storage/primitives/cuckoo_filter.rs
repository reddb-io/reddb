const BUCKET_SIZE: usize = 4;
const MAX_KICKS: usize = 500;

pub struct CuckooFilter {
    buckets: Vec<[u8; BUCKET_SIZE]>,
    num_buckets: usize,
    count: usize,
}

impl CuckooFilter {
    pub fn new(capacity: usize) -> Self {
        let num_buckets = ((capacity / BUCKET_SIZE) + 1).next_power_of_two();
        Self {
            buckets: vec![[0u8; BUCKET_SIZE]; num_buckets],
            num_buckets,
            count: 0,
        }
    }

    pub fn insert(&mut self, key: &[u8]) -> bool {
        let fp = Self::fingerprint(key);
        let i1 = self.index1(key);
        let i2 = self.index2(i1, fp);

        if self.bucket_insert(i1, fp) {
            self.count += 1;
            return true;
        }
        if self.bucket_insert(i2, fp) {
            self.count += 1;
            return true;
        }

        let mut idx = if Self::simple_hash(key) & 1 == 0 {
            i1
        } else {
            i2
        };
        let mut evicted_fp = fp;
        let mut moves = Vec::new();

        for _ in 0..MAX_KICKS {
            let slot = (evicted_fp as usize) % BUCKET_SIZE;
            std::mem::swap(&mut self.buckets[idx][slot], &mut evicted_fp);
            moves.push((idx, slot));

            idx = self.index2(idx, evicted_fp);

            if self.bucket_insert(idx, evicted_fp) {
                self.count += 1;
                return true;
            }
        }

        for (idx, slot) in moves.into_iter().rev() {
            std::mem::swap(&mut self.buckets[idx][slot], &mut evicted_fp);
        }
        false
    }

    pub fn contains(&self, key: &[u8]) -> bool {
        let fp = Self::fingerprint(key);
        let i1 = self.index1(key);
        let i2 = self.index2(i1, fp);

        self.bucket_contains(i1, fp) || self.bucket_contains(i2, fp)
    }

    pub fn delete(&mut self, key: &[u8]) -> bool {
        let fp = Self::fingerprint(key);
        let i1 = self.index1(key);
        let i2 = self.index2(i1, fp);

        if self.bucket_remove(i1, fp) {
            self.count -= 1;
            return true;
        }
        if self.bucket_remove(i2, fp) {
            self.count -= 1;
            return true;
        }
        false
    }

    pub fn count(&self) -> usize {
        self.count
    }

    pub fn capacity(&self) -> usize {
        self.num_buckets * BUCKET_SIZE
    }

    pub fn is_empty(&self) -> bool {
        self.count == 0
    }

    pub fn load_factor(&self) -> f64 {
        self.count as f64 / (self.num_buckets * BUCKET_SIZE) as f64
    }

    pub fn memory_bytes(&self) -> usize {
        std::mem::size_of::<Self>() + self.num_buckets * BUCKET_SIZE
    }

    pub fn clear(&mut self) {
        for bucket in &mut self.buckets {
            *bucket = [0u8; BUCKET_SIZE];
        }
        self.count = 0;
    }

    pub fn as_bytes(&self) -> Vec<u8> {
        let mut buf = Vec::with_capacity(16 + self.num_buckets * BUCKET_SIZE);
        buf.extend_from_slice(&(self.num_buckets as u64).to_le_bytes());
        buf.extend_from_slice(&(self.count as u64).to_le_bytes());
        for bucket in &self.buckets {
            buf.extend_from_slice(bucket);
        }
        buf
    }

    pub fn from_bytes(bytes: &[u8]) -> Option<Self> {
        if bytes.len() < 16 {
            return None;
        }
        let num_buckets = u64::from_le_bytes(bytes[0..8].try_into().ok()?) as usize;
        let count = u64::from_le_bytes(bytes[8..16].try_into().ok()?) as usize;
        if num_buckets == 0 || !num_buckets.is_power_of_two() {
            return None;
        }
        let expected_len = 16 + num_buckets.checked_mul(BUCKET_SIZE)?;
        if bytes.len() != expected_len || count > num_buckets * BUCKET_SIZE {
            return None;
        }
        let mut buckets = vec![[0u8; BUCKET_SIZE]; num_buckets];
        let mut offset = 16;
        let mut occupied = 0usize;
        for bucket in &mut buckets {
            bucket.copy_from_slice(&bytes[offset..offset + BUCKET_SIZE]);
            occupied += bucket
                .iter()
                .filter(|fingerprint| **fingerprint != 0)
                .count();
            offset += BUCKET_SIZE;
        }
        if occupied != count {
            return None;
        }
        Some(Self {
            buckets,
            num_buckets,
            count,
        })
    }

    fn fingerprint(key: &[u8]) -> u8 {
        let mut h = 0x811c9dc5u32;
        for &byte in key {
            h ^= byte as u32;
            h = h.wrapping_mul(0x01000193);
        }
        (h % 255) as u8 + 1
    }

    fn index1(&self, key: &[u8]) -> usize {
        let h = Self::simple_hash(key) as usize;
        h & (self.num_buckets - 1)
    }

    fn index2(&self, i1: usize, fp: u8) -> usize {
        let fp_hash = (fp as usize).wrapping_mul(0x5bd1e995);
        (i1 ^ fp_hash) & (self.num_buckets - 1)
    }

    fn simple_hash(key: &[u8]) -> u64 {
        let mut h = 0xcbf29ce484222325u64;
        for &byte in key {
            h ^= byte as u64;
            h = h.wrapping_mul(0x100000001b3);
        }
        h
    }

    fn bucket_insert(&mut self, idx: usize, fp: u8) -> bool {
        for slot in &mut self.buckets[idx] {
            if *slot == 0 {
                *slot = fp;
                return true;
            }
        }
        false
    }

    fn bucket_contains(&self, idx: usize, fp: u8) -> bool {
        self.buckets[idx].contains(&fp)
    }

    fn bucket_remove(&mut self, idx: usize, fp: u8) -> bool {
        for slot in &mut self.buckets[idx] {
            if *slot == fp {
                *slot = 0;
                return true;
            }
        }
        false
    }
}

impl Default for CuckooFilter {
    fn default() -> Self {
        Self::new(100_000)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_cuckoo_basic() {
        let mut cf = CuckooFilter::new(1000);
        assert!(cf.insert(b"hello"));
        assert!(cf.insert(b"world"));

        assert!(cf.contains(b"hello"));
        assert!(cf.contains(b"world"));
        assert!(!cf.contains(b"missing"));
        assert_eq!(cf.count(), 2);
    }

    #[test]
    fn test_cuckoo_delete() {
        let mut cf = CuckooFilter::new(1000);
        cf.insert(b"key1");
        cf.insert(b"key2");

        assert!(cf.delete(b"key1"));
        assert!(!cf.contains(b"key1"));
        assert!(cf.contains(b"key2"));
        assert_eq!(cf.count(), 1);
    }

    #[test]
    fn test_cuckoo_delete_missing() {
        let mut cf = CuckooFilter::new(1000);
        assert!(!cf.delete(b"nonexistent"));
    }

    #[test]
    fn test_cuckoo_many_inserts() {
        let mut cf = CuckooFilter::new(10_000);
        let n = 5000;
        let mut inserted = 0;

        for i in 0..n {
            let key = format!("item_{}", i);
            if cf.insert(key.as_bytes()) {
                inserted += 1;
            }
        }

        assert!(inserted > n * 9 / 10, "Only inserted {inserted}/{n}");

        let mut found = 0;
        for i in 0..n {
            let key = format!("item_{}", i);
            if cf.contains(key.as_bytes()) {
                found += 1;
            }
        }
        assert!(found >= inserted, "found={found}, inserted={inserted}");
    }

    #[test]
    fn a_full_filter_keeps_what_it_has() {
        let mut filter = CuckooFilter::new(64);
        let mut added = Vec::new();
        let mut refused = 0;
        for number in 0..400 {
            let element = format!("element {number}");
            let before = filter.as_bytes();
            if filter.insert(element.as_bytes()) {
                added.push(element);
            } else {
                refused += 1;
                assert_eq!(filter.as_bytes(), before, "{element}");
            }
        }
        assert!(refused > 0);
        for element in &added {
            assert!(filter.contains(element.as_bytes()), "{element}");
        }
    }

    #[test]
    fn test_cuckoo_false_positive_rate() {
        let mut cf = CuckooFilter::new(10_000);

        for i in 0..5000 {
            cf.insert(format!("in_{}", i).as_bytes());
        }

        let mut fps = 0;
        for i in 0..5000 {
            if cf.contains(format!("out_{}", i).as_bytes()) {
                fps += 1;
            }
        }

        let fp_rate = fps as f64 / 5000.0;
        assert!(fp_rate < 0.05, "FP rate too high: {fp_rate:.4}");
    }

    #[test]
    fn test_cuckoo_load_factor() {
        let mut cf = CuckooFilter::new(1000);
        assert_eq!(cf.load_factor(), 0.0);

        for i in 0..100 {
            cf.insert(format!("k{}", i).as_bytes());
        }

        let lf = cf.load_factor();
        assert!(lf > 0.0);
        assert!(lf < 1.0);
    }

    #[test]
    fn test_cuckoo_clear() {
        let mut cf = CuckooFilter::new(1000);
        cf.insert(b"a");
        cf.insert(b"b");

        cf.clear();
        assert_eq!(cf.count(), 0);
        assert!(!cf.contains(b"a"));
        assert!(!cf.contains(b"b"));
    }

    #[test]
    fn test_cuckoo_memory() {
        let cf = CuckooFilter::new(100_000);
        let mem = cf.memory_bytes();
        assert!(mem > 0);
    }
}
