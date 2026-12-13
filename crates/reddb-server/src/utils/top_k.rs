use std::cmp::Ordering;

/// Keep the first k entries of a stable sort, including ties at the cutoff.
pub(crate) fn partial_top_k<T: Clone>(
    items: &mut Vec<T>,
    k: usize,
    cmp: impl Fn(&T, &T) -> Ordering,
) {
    let n = items.len();
    if k == 0 {
        items.clear();
    } else if n <= k.saturating_mul(2) {
        items.sort_by(cmp);
        items.truncate(k);
    } else if k == 1 {
        // Keep the first tie and move only the winner, even for large rows.
        let mut best = 0;
        for i in 1..n {
            if cmp(&items[i], &items[best]).is_lt() {
                best = i;
            }
        }
        *items = vec![items.swap_remove(best)];
    } else {
        let compare = |&a: &usize, &b: &usize| cmp(&items[a], &items[b]).then_with(|| a.cmp(&b));
        let mut indices: Vec<_> = (0..n).collect();
        indices.select_nth_unstable_by(k - 1, compare);
        indices.truncate(k);
        indices.sort_by(compare);
        let orig = std::mem::take(items);
        *items = indices.into_iter().map(|i| orig[i].clone()).collect();
    }
}

#[test]
fn partial_top_k_matches_stable_sort_at_every_cutoff() {
    for n in 0..48 {
        let input: Vec<_> = (0..n).map(|i| ((i * 7) % 5, i)).collect();
        let mut sorted = input.clone();
        sorted.sort_by_key(|row| row.0);
        for k in 0..=n + 1 {
            let mut rows = input.clone();
            partial_top_k(&mut rows, k, |a, b| a.0.cmp(&b.0));
            assert_eq!(rows, sorted[..k.min(n)], "n={n}, k={k}");
        }
    }
}
