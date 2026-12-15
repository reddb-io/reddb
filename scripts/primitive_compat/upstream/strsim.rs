//! strsim 0.11.1, src/lib.rs. The integration test in tests/lib.rs
//! repeats the kitten/sitting case. Only the import changes.
use primitive_compat::text::levenshtein;

#[test]
fn levenshtein_empty() {
    assert_eq!(0, levenshtein("", ""));
}

#[test]
fn levenshtein_same() {
    assert_eq!(0, levenshtein("levenshtein", "levenshtein"));
}

#[test]
fn levenshtein_diff_short() {
    assert_eq!(3, levenshtein("kitten", "sitting"));
}

#[test]
fn levenshtein_diff_with_space() {
    assert_eq!(5, levenshtein("hello, world", "bye, world"));
}

#[test]
fn levenshtein_diff_multibyte() {
    assert_eq!(3, levenshtein("öঙ香", "abc"));
    assert_eq!(3, levenshtein("abc", "öঙ香"));
}

#[test]
fn levenshtein_diff_longer() {
    let a = "The quick brown fox jumped over the angry dog.";
    let b = "Lorem ipsum dolor sit amet, dicta latine an eam.";
    assert_eq!(37, levenshtein(a, b));
}

#[test]
fn levenshtein_first_empty() {
    assert_eq!(7, levenshtein("", "sitting"));
}

#[test]
fn levenshtein_second_empty() {
    assert_eq!(6, levenshtein("kitten", ""));
}
