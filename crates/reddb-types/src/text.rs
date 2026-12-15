//! Text operations shared by command and configuration suggestions.

/// Edit distance in Unicode scalar values. Keep one row for the shorter input.
pub fn levenshtein(a: &str, b: &str) -> usize {
    if a == b {
        return 0;
    }
    let prefix = a.bytes().zip(b.bytes()).take_while(|(x, y)| x == y).count();
    let prefix = a.floor_char_boundary(prefix);
    let (a, b) = (&a[prefix..], &b[prefix..]);
    let (long, short) = if a.len() >= b.len() { (a, b) } else { (b, a) };
    if short.is_empty() {
        return long.chars().count();
    }
    if long.is_ascii() && short.is_ascii() {
        return distance(long.bytes(), short.as_bytes());
    }
    distance(long.chars(), &short.chars().collect::<Vec<_>>())
}

fn distance<T: Eq>(long: impl Iterator<Item = T>, short: &[T]) -> usize {
    let mut row: Vec<_> = (1..=short.len()).collect();
    for (i, x) in long.enumerate() {
        let mut diagonal = i;
        let mut left = i + 1;
        for (above, y) in row.iter_mut().zip(short) {
            let cost = (diagonal + usize::from(x != *y)).min(left.min(*above) + 1);
            diagonal = *above;
            *above = cost;
            left = cost;
        }
    }
    row[short.len() - 1]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn edit_distance_counts_characters() {
        for (a, b, expected) in [
            ("", "", 0),
            ("", "café", 4),
            ("kitten", "sitting", 3),
            ("ação", "acao", 2),
            ("ab", "ba", 2),
            ("🦀x", "x", 1),
            ("é", "e\u{301}", 2),
            ("stdout", "stdout", 0),
        ] {
            assert_eq!(levenshtein(a, b), expected);
            assert_eq!(levenshtein(b, a), expected);
        }
    }

    #[test]
    fn short_unicode_strings_match_exhaustive_edits() {
        // Try all possible first edits. No prefix optimization, byte indexing
        // or row reuse from the production implementation.
        fn edits(a: &[char], b: &[char]) -> usize {
            match (a, b) {
                ([], _) => b.len(),
                (_, []) => a.len(),
                ([x, xs @ ..], [y, ys @ ..]) => {
                    let replace = usize::from(x != y) + edits(xs, ys);
                    replace.min(1 + edits(xs, b)).min(1 + edits(a, ys))
                }
            }
        }
        let mut words = vec![String::new()];
        // Include characters with shared leading bytes and combining marks.
        let mut start = 0;
        for _ in 0..3 {
            let end = words.len();
            for index in start..end {
                for c in ['a', 'é', 'ê', '🍎', '🍏', '\u{301}'] {
                    words.push(format!("{}{c}", words[index]));
                }
            }
            start = end;
        }
        for a in &words {
            let left = a.chars().collect::<Vec<_>>();
            for b in &words {
                let right = b.chars().collect::<Vec<_>>();
                assert_eq!(levenshtein(a, b), edits(&left, &right), "{a:?}, {b:?}");
            }
        }
    }
}
