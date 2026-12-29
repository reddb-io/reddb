#![no_main]

use libfuzzer_sys::fuzz_target;
use reddb_rql::parser;

const PREFIXES: &[&str] = &[
    "CREATE MIGRATION ",
    "APPLY MIGRATION ",
    "ROLLBACK MIGRATION ",
    "EXPLAIN MIGRATION ",
];

fuzz_target!(|data: &[u8]| {
    let Ok(s) = std::str::from_utf8(data) else {
        return;
    };

    let (prefix_byte, tail) = match s.as_bytes().split_first() {
        Some((b, rest)) => (*b, rest),
        None => return,
    };
    let prefix = PREFIXES[prefix_byte as usize % PREFIXES.len()];
    let Ok(tail_str) = std::str::from_utf8(tail) else {
        return;
    };
    let input = format!("{}{}", prefix, tail_str);

    let _ = parser::parse(&input);

    let _ = parser::parse(s);
});
