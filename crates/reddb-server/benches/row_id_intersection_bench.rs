use criterion::{criterion_group, criterion_main, BenchmarkId, Criterion, Throughput};
use std::collections::HashSet;
use std::hash::{BuildHasher, Hasher};
use std::hint::black_box;

struct IdentityHasher(u64);

impl Hasher for IdentityHasher {
    #[inline]
    fn write_u64(&mut self, n: u64) {
        self.0 = n;
    }
    #[inline]
    fn write(&mut self, bytes: &[u8]) {
        let mut v = 0u64;
        for (i, &b) in bytes.iter().take(8).enumerate() {
            v |= (b as u64) << (i * 8);
        }
        self.0 = v;
    }
    #[inline]
    fn finish(&self) -> u64 {
        self.0
    }
}

#[derive(Clone, Default)]
struct BuildIdentity;

impl BuildHasher for BuildIdentity {
    type Hasher = IdentityHasher;
    #[inline]
    fn build_hasher(&self) -> Self::Hasher {
        IdentityHasher(0)
    }
}

type IdentitySet = HashSet<u64, BuildIdentity>;

fn intersect_hashset_siphash(a: &[u64], b: &[u64], limit: usize) -> Vec<u64> {
    if a.is_empty() || b.is_empty() {
        return Vec::new();
    }
    let (larger, smaller) = if a.len() >= b.len() { (a, b) } else { (b, a) };
    let set: HashSet<u64> = smaller.iter().copied().collect();
    let mut out = Vec::with_capacity(limit.min(set.len()));
    for &id in larger {
        if set.contains(&id) {
            out.push(id);
            if out.len() >= limit {
                break;
            }
        }
    }
    out
}

fn intersect_hashset_identity(a: &[u64], b: &[u64], limit: usize) -> Vec<u64> {
    if a.is_empty() || b.is_empty() {
        return Vec::new();
    }
    let (larger, smaller) = if a.len() >= b.len() { (a, b) } else { (b, a) };
    let set: IdentitySet = smaller.iter().copied().collect();
    let mut out = Vec::with_capacity(limit.min(set.len()));
    for &id in larger {
        if set.contains(&id) {
            out.push(id);
            if out.len() >= limit {
                break;
            }
        }
    }
    out
}

fn intersect_sorted_merge(a: &[u64], b: &[u64], limit: usize) -> Vec<u64> {
    let mut out = Vec::new();
    let mut i = 0;
    let mut j = 0;
    while i < a.len() && j < b.len() && out.len() < limit {
        match a[i].cmp(&b[j]) {
            std::cmp::Ordering::Equal => {
                out.push(a[i]);
                i += 1;
                j += 1;
            }
            std::cmp::Ordering::Less => i += 1,
            std::cmp::Ordering::Greater => j += 1,
        }
    }
    out
}

fn intersect_gallop(a: &[u64], b: &[u64], limit: usize) -> Vec<u64> {
    let (smaller, larger) = if a.len() <= b.len() { (a, b) } else { (b, a) };
    let mut out = Vec::new();
    let mut offset = 0;
    for &key in smaller {
        if out.len() >= limit || offset >= larger.len() {
            break;
        }
        match larger[offset..].binary_search(&key) {
            Ok(pos) => {
                out.push(key);
                offset += pos + 1;
            }
            Err(pos) => {
                offset += pos;
            }
        }
    }
    out
}

fn dense(n: usize) -> (Vec<u64>, Vec<u64>) {
    let a: Vec<u64> = (0..n as u64).collect();
    let b: Vec<u64> = (0..n as u64).map(|i| i * 2).collect();
    (a, b)
}

fn sparse(n: usize) -> (Vec<u64>, Vec<u64>) {
    let a: Vec<u64> = (0..n as u64).collect();
    let b: Vec<u64> = (0..n as u64).map(|i| i * 10).collect();
    (a, b)
}

fn no_overlap(n: usize) -> (Vec<u64>, Vec<u64>) {
    let a: Vec<u64> = (0..n as u64).map(|i| i * 2).collect();
    let b: Vec<u64> = (0..n as u64).map(|i| i * 2 + 1).collect();
    (a, b)
}

fn skewed(n: usize) -> (Vec<u64>, Vec<u64>) {
    let small_n = (n / 10).max(1);
    let small: Vec<u64> = (0..small_n as u64).collect();
    let large: Vec<u64> = (0..n as u64).collect();
    (small, large)
}

const SIZES: &[usize] = &[100, 10_000, 100_000];
const SAMPLE: usize = 20;

macro_rules! bench_strategies {
    ($group:expr, $a:expr, $b:expr, $n:expr) => {{
        let a: &[u64] = &$a;
        let b: &[u64] = &$b;
        $group.bench_with_input(
            BenchmarkId::new("hashset_siphash", $n),
            &(a, b),
            |bench, &(a, b)| {
                bench.iter(|| {
                    black_box(intersect_hashset_siphash(
                        black_box(a),
                        black_box(b),
                        usize::MAX,
                    ))
                })
            },
        );
        $group.bench_with_input(
            BenchmarkId::new("hashset_identity", $n),
            &(a, b),
            |bench, &(a, b)| {
                bench.iter(|| {
                    black_box(intersect_hashset_identity(
                        black_box(a),
                        black_box(b),
                        usize::MAX,
                    ))
                })
            },
        );
        $group.bench_with_input(
            BenchmarkId::new("sorted_merge", $n),
            &(a, b),
            |bench, &(a, b)| {
                bench.iter(|| {
                    black_box(intersect_sorted_merge(
                        black_box(a),
                        black_box(b),
                        usize::MAX,
                    ))
                })
            },
        );
        $group.bench_with_input(BenchmarkId::new("gallop", $n), &(a, b), |bench, &(a, b)| {
            bench.iter(|| black_box(intersect_gallop(black_box(a), black_box(b), usize::MAX)))
        });
    }};
}

fn bench_dense(c: &mut Criterion) {
    let mut group = c.benchmark_group("row-id-intersection/dense-50pct");
    group.sample_size(SAMPLE);
    for &n in SIZES {
        group.throughput(Throughput::Elements(n as u64));
        let (a, b) = dense(n);
        bench_strategies!(group, a, b, n);
    }
    group.finish();
}

fn bench_sparse(c: &mut Criterion) {
    let mut group = c.benchmark_group("row-id-intersection/sparse-10pct");
    group.sample_size(SAMPLE);
    for &n in SIZES {
        group.throughput(Throughput::Elements(n as u64));
        let (a, b) = sparse(n);
        bench_strategies!(group, a, b, n);
    }
    group.finish();
}

fn bench_no_overlap(c: &mut Criterion) {
    let mut group = c.benchmark_group("row-id-intersection/no-overlap");
    group.sample_size(SAMPLE);
    for &n in SIZES {
        group.throughput(Throughput::Elements(n as u64));
        let (a, b) = no_overlap(n);
        bench_strategies!(group, a, b, n);
    }
    group.finish();
}

fn bench_skewed(c: &mut Criterion) {
    let mut group = c.benchmark_group("row-id-intersection/skewed-10x");
    group.sample_size(SAMPLE);
    for &n in SIZES {
        let small_n = (n / 10).max(1);
        group.throughput(Throughput::Elements((small_n + n) as u64));
        let (a, b) = skewed(n);
        bench_strategies!(group, a, b, n);
    }
    group.finish();
}

criterion_group!(
    benches,
    bench_dense,
    bench_sparse,
    bench_no_overlap,
    bench_skewed,
);
criterion_main!(benches);
