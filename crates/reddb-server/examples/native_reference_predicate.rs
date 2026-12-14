//! Isolate scalar decoding and equality for the large-ID VECTORREF filter fixture.
use reddb_engine::query::runtime::values::runtime_values_equal;
use reddb_file::native_value::{NativeReader, StorageValueWriter};
use reddb_types::Value;
use std::{hint::black_box, time::Instant};

fn main() {
    let values: Vec<_> = (0..4096)
        .map(|i| Value::VectorRef(format!("collection_{:016x}", i % 32).into(), u64::MAX - i))
        .collect();
    let encoded: Vec<_> = values
        .iter()
        .map(|v| {
            let mut writer = StorageValueWriter::default();
            let mut bytes = Vec::new();
            writer.write(&mut bytes, v);
            (bytes, writer.names().to_vec())
        })
        .collect();
    for (value, (bytes, names)) in values.iter().zip(&encoded) {
        assert_eq!(
            NativeReader::new(bytes, &mut 0)
                .with_reference_names(names)
                .value()
                .unwrap(),
            *value
        );
    }
    for round in 0..10 {
        let needle = black_box(&values[round * 439 % values.len()]);
        let start = Instant::now();
        let mut matches = 0;
        for _ in 0..64 {
            for candidate in &values {
                matches += usize::from(runtime_values_equal(black_box(candidate), needle));
            }
        }
        let cmp = start.elapsed();
        assert_eq!(matches, 64);
        let start = Instant::now();
        for _ in 0..64 {
            for (bytes, names) in &encoded {
                black_box(
                    NativeReader::new(black_box(bytes), &mut 0)
                        .with_reference_names(names)
                        .value()
                        .unwrap(),
                );
            }
        }
        let decode = start.elapsed();
        if round > 0 {
            let calls = (values.len() * 64) as f64;
            println!(
                "{} {}",
                cmp.as_nanos() as f64 / calls,
                decode.as_nanos() as f64 / calls
            );
        }
    }
}
