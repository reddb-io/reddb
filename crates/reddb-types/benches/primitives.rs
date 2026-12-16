//! Run with cargo bench -p reddb-io-types --bench primitives.
use criterion::{criterion_group, criterion_main, BenchmarkId, Criterion, Throughput};
use reddb_types::encoding::{base64::Base64, hex};
use reddb_types::{numeric, text};
use std::hint::black_box;

fn codecs(c: &mut Criterion) {
    let mut group = c.benchmark_group("encoding");
    for size in [32, 4096, 65536] {
        let bytes: Vec<_> = (0..=255).cycle().take(size).collect();
        let hex_text = hex::encode(&bytes);
        let b64_text = Base64::Standard.encode(&bytes);
        group.throughput(Throughput::Bytes(size as u64));
        group.bench_function(BenchmarkId::new("hex_encode", size), |b| {
            b.iter(|| hex::encode(black_box(&bytes)));
        });
        group.bench_function(BenchmarkId::new("hex_decode", size), |b| {
            b.iter(|| hex::decode(black_box(&hex_text)).expect("valid hex"));
        });
        group.bench_function(BenchmarkId::new("base64_encode", size), |b| {
            b.iter(|| Base64::Standard.encode(black_box(&bytes)));
        });
        group.bench_function(BenchmarkId::new("base64_url_encode", size), |b| {
            b.iter(|| Base64::UrlSafeNoPad.encode(black_box(&bytes)));
        });
        group.bench_function(BenchmarkId::new("base64_append", size), |b| {
            let mut out = String::with_capacity(b64_text.len());
            b.iter(|| {
                out.clear();
                Base64::Standard.append(black_box(&bytes), &mut out);
                black_box(&out);
            });
        });
        group.bench_function(BenchmarkId::new("base64_decode", size), |b| {
            b.iter(|| {
                Base64::Standard
                    .decode(black_box(&b64_text))
                    .expect("valid base64")
            });
        });
    }
    group.finish();
}

fn numbers_and_suggestions(c: &mut Criterion) {
    for value in [42, 1_712_345_678_123, u64::MAX] {
        c.bench_function(&format!("decimal/{value}"), |b| {
            let mut buf = [0; 20];
            b.iter(|| {
                black_box(numeric::format_u64(&mut buf, black_box(value)));
            });
        });
    }
    // Mix digit counts, signs and table indices in the JSON/wire append path.
    let mut values: Vec<_> = (0..1024u64)
        .map(|i| i.wrapping_mul(0x9e37_79b9_7f4a_7c15))
        .collect();
    values.extend([i64::MIN as u64, i64::MAX as u64, u64::MAX, 0]);
    let mut out = Vec::with_capacity(values.len() * 20);
    c.bench_function("decimal/unsigned_batch", |b| {
        b.iter(|| {
            out.clear();
            for &n in black_box(&values) {
                out.extend_from_slice(numeric::format_u64(&mut [0; 20], n));
            }
            black_box(&out);
        });
    });
    c.bench_function("decimal/signed_batch", |b| {
        b.iter(|| {
            out.clear();
            for &n in black_box(&values) {
                out.extend_from_slice(numeric::format_i64(&mut [0; 20], n as i64));
            }
            black_box(&out);
        });
    });
    c.bench_function("suggestion/ascii", |b| {
        b.iter(|| text::levenshtein(black_box("generic_webhock"), black_box("generic_webhook")));
    });
    c.bench_function("suggestion/unicode", |b| {
        b.iter(|| text::levenshtein(black_box("configuração"), black_box("configuracao")));
    });
}

criterion_group!(benches, codecs, numbers_and_suggestions);
criterion_main!(benches);
