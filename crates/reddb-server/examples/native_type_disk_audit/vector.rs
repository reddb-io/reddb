use reddb_types::Value;

// Reorder eight distinct coordinates without changing the text length or the
// f32 values. The cardinality experiment changes only repetition across rows.
pub(super) fn vector_inputs(sample: &str, arm: &str, n: usize, cardinality: usize) -> Vec<Value> {
    let coords: Vec<_> = sample.trim_matches(['[', ']']).split(',').collect();
    assert!(coords.len() >= 8 && (1..=40320).contains(&cardinality) && cardinality <= n);
    (0..n)
        .map(|i| {
            let mut perm = coords.clone();
            let mut index = i % cardinality;
            for end in (2..=8).rev() {
                let shift = index % end;
                perm.swap(end - 1, end - 1 - shift);
                index /= end;
            }
            if arm == "text" {
                Value::text(format!("[{}]", perm.join(",")))
            } else {
                Value::Vector(
                    perm.iter()
                        .map(|s| s.parse().expect("float coordinate"))
                        .collect(),
                )
            }
        })
        .collect()
}
