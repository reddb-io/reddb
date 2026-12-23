use super::has_word;

#[test]
fn a_word_is_a_whole_name() {
    assert!(has_word("USING (Owner = 'x')", "owner"));
    assert!(!has_word("USING (owner_id = 1)", "owner"));
    assert!(has_word("USING (\"my col\" = 1)", "my col"));
}
