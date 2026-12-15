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
    c.bench_function("suggestion/ascii", |b| {
        b.iter(|| text::levenshtein(black_box("generic_webhock"), black_box("generic_webhook")));
    });
    c.bench_function("suggestion/unicode", |b| {
        b.iter(|| text::levenshtein(black_box("configuração"), black_box("configuracao")));
    });
}

criterion_group!(benches, codecs, numbers_and_suggestions);
criterion_main!(benches);
