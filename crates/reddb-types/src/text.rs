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
}
