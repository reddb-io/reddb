//! The condition of a `VECTOR SEARCH` treats a key that is missing or null as an
//! unknown value.
use reddb_server::runtime::RuntimeQueryResult;
use reddb_server::{RedDBOptions, RedDBRuntime};

fn run(runtime: &RedDBRuntime, sql: &str) -> RuntimeQueryResult {
    let result = runtime.execute_query(sql);
    result.unwrap_or_else(|error| panic!("{sql}: {error}"))
}

fn names(result: RuntimeQueryResult, column: &str) -> Vec<String> {
    let records = result.result.records.iter();
    let mut names: Vec<_> = records
        .map(|row| row.get(column).expect("name").display_string())
        .collect();
    names.sort();
    names
}

/// Name, `kind`, `n`. Each stands twice among the entries: where a value is
/// `None`, one has no such key and the other has null.
const ENTRIES: [(&str, Option<&str>, Option<i64>); 6] = [
    ("a", Some("x"), Some(1)),
    ("b", Some("y"), Some(2)),
    ("c", Some("x"), None),
    ("d", None, Some(3)),
    ("e", None, None),
    ("f", Some("z"), Some(1)),
];

/// Each condition with the names of the entries that it finds.
const CONDITIONS: [(&str, &str); 22] = [
    ("kind = 'x'", "ac"),
    ("kind <> 'x'", "bf"),
    ("kind <> 'none'", "abcf"),
    ("n <> 1", "bd"),
    ("n > 1", "bd"),
    ("n <= 2", "abf"),
    ("kind IN ('x', 'y')", "abc"),
    ("kind NOT IN ('x', 'y')", "f"),
    ("n NOT IN (1, 7)", "bd"),
    ("kind IS NULL", "de"),
    ("kind IS NOT NULL", "abcf"),
    ("n IS NULL", "ce"),
    ("n IS NOT NULL", "abdf"),
    ("kind <> 'x' OR kind IS NULL", "bdef"),
    ("kind <> 'x' OR n = 3", "bdf"),
    ("kind <> 'x' AND n <> 2", "f"),
    ("kind = 'x' AND n IS NULL", "c"),
    ("kind NOT IN ('x') AND n NOT IN (2)", "f"),
    ("(kind <> 'y' OR n <> 3) AND n <> 1", "b"),
    ("kind IS NULL AND n IS NULL", "e"),
    ("kind IS NULL OR n IS NULL", "cde"),
    ("kind IS NOT NULL AND kind <> 'z'", "abc"),
];

fn check(runtime: &RedDBRuntime, when: &str) {
    for (condition, expected) in CONDITIONS {
        let expected: Vec<String> = expected
            .chars()
            .flat_map(|name| [format!("'{name}'"), format!("'{name}'")])
            .collect();
        for mode in ["", " MODE EXACT", " MODE APPROXIMATE"] {
            let sql =
                format!("VECTOR SEARCH v SIMILAR TO [1.0, 0.5] WHERE {condition}{mode} LIMIT 50");
            let found = names(run(runtime, &sql), "content");
            assert_eq!(found, expected, "{when}: {sql}");
        }
    }
}

#[test]
fn a_condition_does_not_find_an_entry_without_the_key() {
    let folder = tempfile::tempdir().expect("folder");
    let open = || {
        let options = RedDBOptions::persistent(folder.path().join("data.rdb"));
        RedDBRuntime::with_options(options).expect("open")
    };
    let runtime = open();
    run(&runtime, "CREATE VECTOR v DIM 2 METRIC cosine");
    for (at, (name, kind, n)) in ENTRIES.iter().enumerate() {
        let kind = kind.map(|kind| format!("\"kind\":\"{kind}\""));
        let n = n.map(|n| format!("\"n\":{n}"));
        let missing: Vec<_> = [&kind, &n].into_iter().flatten().cloned().collect();
        let null = [
            kind.unwrap_or("\"kind\":null".to_string()),
            n.unwrap_or("\"n\":null".to_string()),
        ];
        for metadata in [missing.join(","), null.join(",")] {
            let vector = format!("[1.0, {at}.25]");
            let entry = if metadata.is_empty() {
                format!("(embedding, content) VALUES ({vector}, '{name}')")
            } else {
                format!(
                    "(embedding, content, metadata) VALUES ({vector}, '{name}', '{{{metadata}}}')"
                )
            };
            run(&runtime, &format!("INSERT INTO v VECTOR {entry}"));
        }
    }
    check(&runtime, "in memory");
    runtime.checkpoint().expect("checkpoint");
    check(&runtime, "saved");
    drop(runtime);
    check(&open(), "after a restart");
}
