//! Run the production distance code in isolation with and without WASM SIMD.
#![allow(dead_code)]

#[path = "../../../crates/reddb-types/src/distance.rs"]
mod distance;
#[path = "../../../crates/reddb-server/src/storage/engine/simd_distance.rs"]
mod simd_distance;

use distance::DistanceMetric;
use simd_distance::{batch_distances, cosine_distance_simd};

#[no_mangle]
pub extern "C" fn check_cosine(dim: usize, count: usize) {
    let query: Vec<_> = (0..dim).map(|i| (i % 23) as f32 / 11.0 - 1.0).collect();
    let targets: Vec<Vec<f32>> = (0..count)
        .map(|row| {
            query
                .iter()
                .enumerate()
                .map(|(i, &x)| match row {
                    0 => 0.0,
                    1 | 2 => x,
                    3 => -x,
                    _ => x + ((i + row) % 17) as f32 * 0.00003,
                })
                .collect()
        })
        .collect();
    let mut expected: Vec<_> = targets
        .iter()
        .enumerate()
        .map(|(i, v)| (i, cosine_distance_simd(&query, v)))
        .collect();
    expected.sort_by(|a, b| a.1.total_cmp(&b.1).then(a.0.cmp(&b.0)));
    for k in [3, count] {
        let actual = batch_distances(&query, &targets, DistanceMetric::Cosine, k);
        assert_eq!(actual.len(), k.min(count));
        for ((id, distance), (want_id, reference)) in actual.iter().zip(&expected) {
            assert_eq!((id, distance.to_bits()), (want_id, reference.to_bits()));
        }
    }
}
