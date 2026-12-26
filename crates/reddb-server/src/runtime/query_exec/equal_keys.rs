//! The index keys of all values that SQL calls equal to a literal.
//!
//! The comparison finds the number `5` and the text `'5'` equal, but an index
//! has them under two keys. A field of a document can hold both, so a lookup
//! by the key of the literal alone would leave rows out.

use super::helpers::{hash_lookup_key, literal_has_declared_type, HashLookupKey};
use super::*;
use reddb_engine::catalog::CollectionContract;
use reddb_types::catalog::CollectionModel;

/// What a column can hold next to a literal it is compared with.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum ColumnHolds {
    /// Values of the literal's type only: the column is declared with it.
    ItsType,
    /// What JSON has: numbers, texts, booleans, lists.
    WhatADocumentCan,
    /// The same without `5.0`: a document keeps it as the whole number `5`.
    /// This is certain for its own fields, not for those of an inner object.
    WhatAFieldOfADocumentCan,
    /// Not known. A lookup without a row says nothing then.
    Anything,
}

impl ColumnHolds {
    pub(crate) fn beside(
        contract: Option<&CollectionContract>,
        column: &str,
        literal: &Value,
    ) -> Self {
        match contract {
            Some(contract) if contract.declared_model == CollectionModel::Document => {
                Self::in_document(column)
            }
            Some(contract) if literal_has_declared_type(contract, column, literal) => Self::ItsType,
            _ => Self::Anything,
        }
    }

    /// The same for `column IN (values)`. `declared`: every value has the
    /// declared type of the column.
    pub(crate) fn beside_list(
        contract: Option<&CollectionContract>,
        column: &str,
        declared: bool,
    ) -> Self {
        match contract {
            Some(contract) if contract.declared_model == CollectionModel::Document => {
                Self::in_document(column)
            }
            _ if declared => Self::ItsType,
            _ => Self::Anything,
        }
    }

    pub(crate) fn in_document(column: &str) -> Self {
        if column.contains('.') {
            Self::WhatADocumentCan
        } else {
            Self::WhatAFieldOfADocumentCan
        }
    }
}

/// `'0'` has the most: the text, the number, `0.0` and `-0.0`.
const KEYS_MAX: usize = 4;

/// From here on a float is equal to several whole numbers.
const WHOLE_NUMBERS_EXACT: f64 = 9_007_199_254_740_992.0;

/// The keys of one value. On the stack: a list can have many values.
#[derive(Clone, Default)]
pub(crate) struct EqualKeys<'a> {
    keys: [Option<HashLookupKey<'a>>; KEYS_MAX],
    /// The literal is a number: the only text is the one written like it.
    of_number: bool,
    /// A decimal without a fraction is not in the column.
    whole_is_integer: bool,
}

impl<'a> IntoIterator for EqualKeys<'a> {
    type Item = HashLookupKey<'a>;
    type IntoIter = std::iter::Flatten<std::array::IntoIter<Option<HashLookupKey<'a>>, KEYS_MAX>>;

    fn into_iter(self) -> Self::IntoIter {
        self.keys.into_iter().flatten()
    }
}

impl<'a> EqualKeys<'a> {
    /// The keys for `column = literal`. `None` when no index can answer it.
    pub(crate) fn of(holds: ColumnHolds, literal: &'a Value) -> Option<Self> {
        let mut keys = Self {
            of_number: matches!(
                literal,
                Value::Integer(_) | Value::BigInt(_) | Value::UnsignedInteger(_) | Value::Float(_)
            ),
            whole_is_integer: holds == ColumnHolds::WhatAFieldOfADocumentCan,
            ..Self::default()
        };
        match (holds, literal) {
            (ColumnHolds::ItsType, _) => keys.push(hash_lookup_key(literal)?),
            (
                ColumnHolds::WhatADocumentCan | ColumnHolds::WhatAFieldOfADocumentCan,
                Value::Float(n),
            ) if n.abs() < WHOLE_NUMBERS_EXACT => {
                keys.push_float(*n);
            }
            _ => {
                keys.push(hash_lookup_key(literal)?);
                match literal {
                    Value::Integer(n) | Value::BigInt(n) => keys.push_integer(*n),
                    Value::UnsignedInteger(n) => keys.push_unsigned(*n),
                    Value::Text(text) => keys.push_values_of_text(text),
                    _ => {}
                }
            }
        }
        Some(keys)
    }

    /// Leaves out the text beside a number when `absent` says that no row is
    /// filed under it.
    pub(crate) fn without_text(mut self, absent: impl Fn(&[u8]) -> bool) -> Self {
        if self.of_number {
            for place in &mut self.keys {
                if matches!(place, Some(HashLookupKey::Owned(text)) if absent(text)) {
                    *place = None;
                }
            }
        }
        self
    }

    /// Two values can have one key: `5` signed and unsigned.
    fn push(&mut self, key: HashLookupKey<'a>) {
        for place in &mut self.keys {
            match place {
                Some(there) if there.as_ref() == key.as_ref() => return,
                Some(_) => {}
                None => {
                    *place = Some(key);
                    return;
                }
            }
        }
        debug_assert!(false, "more keys than KEYS_MAX");
    }

    /// The values that are no text and compare equal to `text`: those written
    /// exactly like it. `'05'` and `'5.0'` are equal to no number.
    fn push_values_of_text(&mut self, text: &str) {
        match text.as_bytes().first() {
            Some(b'-' | b'0'..=b'9') => {
                if let Some(n) = text.parse().ok().filter(|n: &i64| n.to_string() == text) {
                    self.push_integer(n);
                } else if let Some(n) = text.parse().ok().filter(|n: &u64| n.to_string() == text) {
                    self.push_unsigned(n);
                } else if let Some(n) = text.parse().ok().filter(|n: &f64| n.to_string() == text) {
                    self.push_float(n);
                }
            }
            Some(b't') if text == "true" => self.push_stored(&Value::Boolean(true)),
            Some(b'f') if text == "false" => self.push_stored(&Value::Boolean(false)),
            Some(b'[' | b'{') => self.push_stored(&Value::Json(text.as_bytes().to_vec())),
            _ => {}
        }
    }

    fn push_stored(&mut self, value: &Value) {
        self.push(HashLookupKey::Owned(
            crate::runtime::index_store::value_to_bytes(value),
        ));
    }

    fn push_integer(&mut self, n: i64) {
        self.push(HashLookupKey::Inline(n.to_le_bytes()));
        self.push(HashLookupKey::Owned(n.to_string().into_bytes()));
        // The comparison rounds too: two whole numbers can equal one float.
        self.push_float_bits(n as f64);
    }

    fn push_unsigned(&mut self, n: u64) {
        if let Ok(signed) = i64::try_from(n) {
            return self.push_integer(signed);
        }
        self.push(HashLookupKey::Inline(n.to_le_bytes()));
        self.push(HashLookupKey::Owned(n.to_string().into_bytes()));
        // The comparison rounds too: two whole numbers can equal one float.
        self.push_float_bits(n as f64);
    }

    fn push_float(&mut self, n: f64) {
        self.push_float_bits(n);
        self.push(HashLookupKey::Owned(n.to_string().into_bytes()));
        // Every whole number below fits into the wider type.
        if n.fract() == 0.0 && n.abs() < 1e20 {
            let whole = n as i128;
            if let Ok(whole) = i64::try_from(whole) {
                self.push(HashLookupKey::Inline(whole.to_le_bytes()));
            } else if let Ok(whole) = u64::try_from(whole) {
                self.push(HashLookupKey::Inline(whole.to_le_bytes()));
            }
        }
    }

    /// `0.0` and `-0.0` are equal and have different bits. Those of `0.0` are
    /// the ones of the number `0` too.
    fn push_float_bits(&mut self, n: f64) {
        if self.whole_is_integer && n.fract() == 0.0 && n.abs() < WHOLE_NUMBERS_EXACT {
            return;
        }
        self.push(HashLookupKey::Inline(n.to_le_bytes()));
        if n == 0.0 {
            self.push(HashLookupKey::Inline((-n).to_le_bytes()));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::RedDBOptions;
    use crate::RedDBRuntime;

    /// What a document can hold, each with its partner of another type.
    const VALUES: [&str; 32] = [
        "5",
        "5.0",
        "50e-1",
        "\"5\"",
        "5.5",
        "\"5.5\"",
        "6",
        "\"6\"",
        "7",
        "\"7\"",
        "\"five\"",
        "\"05\"",
        "\" 5\"",
        "\"5.0\"",
        "-3",
        "\"-3\"",
        "0",
        "\"0\"",
        "\"-0\"",
        "null",
        "true",
        "\"true\"",
        "false",
        "\"false\"",
        "\"\"",
        "9007199254740993",
        "\"9007199254740993\"",
        "9223372036854775807",
        "\"9223372036854775807\"",
        "[1,2]",
        "\"[1,2]\"",
        "\"{\"",
    ];

    const CONDITIONS: [&str; 34] = [
        "n = 5",
        "n = '5'",
        "n = 5.0",
        "n = '5.0'",
        "n = 5.5",
        "n = '5.5'",
        "n = -3",
        "n = '-3'",
        "n = 0",
        "n = '0'",
        "n = 9007199254740993",
        "n = 9223372036854775807",
        "n = '9223372036854775807'",
        "n = 'true'",
        "n = true",
        "n = '[1,2]'",
        "n = '{'",
        "n = 'five'",
        "n = 77",
        "n IN (5, 6)",
        "n IN ('5', '6')",
        "n IN (5, '6', 5.5)",
        "n IN ('x', '5')",
        "n = 5 OR n = '6'",
        "n = 5 AND name = 'x'",
        "name = 'x' AND n = '5'",
        "n IN (5, 6) AND name = 'x'",
        "n IN (SELECT w FROM side)",
        "n > 4 AND n < 7",
        "n >= 5",
        "n BETWEEN 5 AND 7",
        "n = 5 AND name = 'x' AND nr < 10",
        "n IN (5, 6) ORDER BY n, nr LIMIT 3",
        "name = 'x' AND n = 5 ORDER BY nr LIMIT 1",
    ];

    /// `on_disk`: saved rows and their indexes leave the memory, as in a server.
    fn open(directory: &tempfile::TempDir, on_disk: bool) -> RedDBRuntime {
        let options = RedDBOptions::persistent(directory.path().join("equal.rdb"))
            .with_memory_budget(256 * 1024 * 1024)
            .with_storage_profile(
                crate::storage::profile::StorageDeployPreset::PrimaryReplicaDev.selection(),
            )
            .expect("profile");
        eprintln!("on disk: {on_disk}");
        let open = || RedDBRuntime::with_options(options);
        if on_disk {
            crate::storage::RedDB::with_disk_residency_for_qualification(open)
        } else {
            open()
        }
        .expect("open")
    }

    fn exec(runtime: &RedDBRuntime, sql: &str) -> crate::runtime::RuntimeQueryResult {
        runtime
            .execute_query(sql)
            .unwrap_or_else(|error| panic!("{sql}: {error}"))
    }

    fn numbers(runtime: &RedDBRuntime, sql: &str) -> Vec<String> {
        let mut numbers: Vec<_> = exec(runtime, sql)
            .result
            .records
            .iter()
            .map(|record| format!("{:?}", record.get("nr")))
            .collect();
        numbers.sort();
        numbers
    }

    fn fill(runtime: &RedDBRuntime, name: &str, indexes: &[(&str, &str)]) {
        exec(runtime, &format!("CREATE DOCUMENT {name}"));
        for (at, (column, method)) in indexes.iter().enumerate() {
            exec(
                runtime,
                &format!("CREATE INDEX {name}_{at} ON {name} ({column}) USING {method}"),
            );
        }
        let rows: Vec<_> = VALUES
            .iter()
            .enumerate()
            .map(|(nr, value)| {
                let name = if nr.is_multiple_of(2) { "x" } else { "y" };
                format!(r#"({{"nr":{nr},"n":{value},"name":"{name}"}})"#)
            })
            .collect();
        exec(
            runtime,
            &format!("INSERT INTO {name} DOCUMENT VALUES {}", rows.join(", ")),
        );
    }

    /// The four kinds of statements, each against the same collection without
    /// an index, with the rows in memory, on disk and after a restart.
    #[test]
    fn an_index_does_not_change_what_equals_a_number_or_a_text() {
        [false, true]
            .into_iter()
            .for_each(an_index_does_not_change_what_equals_a_number_or_a_text_in);
    }

    fn an_index_does_not_change_what_equals_a_number_or_a_text_in(on_disk: bool) {
        let directory = tempfile::tempdir().expect("directory");
        let mut runtime = open(&directory, on_disk);
        let sets: [(&str, &[(&str, &str)]); 8] = [
            ("plain", &[]),
            ("by_hash", &[("n", "HASH")]),
            ("by_btree", &[("n", "BTREE")]),
            ("both", &[("n", "HASH"), ("name", "HASH")]),
            ("one_each", &[("n", "BTREE"), ("name", "HASH")]),
            ("pair", &[("n, name", "HASH")]),
            ("ordered_pair", &[("name, n", "BTREE")]),
            ("other_pair", &[("n, name", "BTREE"), ("name", "HASH")]),
        ];
        for (name, indexes) in sets {
            fill(&runtime, name, indexes);
        }
        exec(&runtime, "CREATE TABLE side (w BIGINT)");
        exec(&runtime, "INSERT INTO side (w) VALUES (5), (6), (8)");
        let mut differ = Vec::new();
        for state in ["new", "saved", "opened again"] {
            match state {
                "saved" => runtime.checkpoint().expect("checkpoint"),
                "opened again" => {
                    drop(runtime);
                    runtime = open(&directory, on_disk);
                }
                _ => {}
            }
            for condition in CONDITIONS {
                let answers = |name: &str| {
                    let rows = numbers(
                        &runtime,
                        &format!("SELECT nr FROM {name} WHERE {condition}"),
                    );
                    if condition.contains("ORDER BY") {
                        return (rows, String::new(), 0, 0);
                    }
                    let counted = exec(
                        &runtime,
                        &format!("SELECT COUNT(*) AS c FROM {name} WHERE {condition}"),
                    );
                    let counted = format!("{:?}", counted.result.records[0].get("c"));
                    let updated = exec(
                        &runtime,
                        &format!("UPDATE {name} SET seen = 1 WHERE {condition}"),
                    );
                    exec(&runtime, "BEGIN");
                    let deleted = exec(&runtime, &format!("DELETE FROM {name} WHERE {condition}"));
                    exec(&runtime, "ROLLBACK");
                    (rows, counted, updated.affected_rows, deleted.affected_rows)
                };
                let right = answers("plain");
                for (name, _) in &sets[1..] {
                    let found = answers(name);
                    if found != right {
                        differ.push(format!(
                            "{state}, {name}, {condition}: {found:?} instead of {right:?}"
                        ));
                    }
                }
            }
        }
        let joined = |name: &str| {
            let sql = format!("SELECT d.nr FROM {name} d JOIN side s ON d.n = s.w");
            exec(&runtime, &sql).result.records.len()
        };
        let right = joined("plain");
        for (name, _) in &sets[1..] {
            let found = joined(name);
            if found != right {
                differ.push(format!(
                    "{name}: a JOIN has {found} rows instead of {right}"
                ));
            }
        }
        assert!(differ.is_empty(), "{}", differ.join("\n"));
    }

    /// A column that is declared as text and asked for a number.
    #[test]
    fn a_text_column_is_asked_for_a_number() {
        [false, true]
            .into_iter()
            .for_each(a_text_column_is_asked_for_a_number_in);
    }

    fn a_text_column_is_asked_for_a_number_in(on_disk: bool) {
        let directory = tempfile::tempdir().expect("directory");
        let runtime = open(&directory, on_disk);
        for (table, method) in [("plain", ""), ("by_hash", "HASH"), ("by_btree", "BTREE")] {
            exec(
                &runtime,
                &format!("CREATE TABLE {table} (nr BIGINT, n TEXT)"),
            );
            if !method.is_empty() {
                exec(
                    &runtime,
                    &format!("CREATE INDEX {table}_n ON {table} (n) USING {method}"),
                );
            }
            exec(
                &runtime,
                &format!(
                    "INSERT INTO {table} (nr, n) VALUES \
                     (1, '5'), (2, '5.0'), (3, '05'), (4, '6'), (5, 'x'), (6, '5'), (7, NULL)"
                ),
            );
        }
        for state in ["new", "saved"] {
            if state == "saved" {
                runtime.checkpoint().expect("checkpoint");
            }
            for condition in [
                "n = 5",
                "n = '5'",
                "n = 5.0",
                "n = '5.0'",
                "n IN (5, 6)",
                "n IN ('5', 6)",
                "n = 5 AND nr > 1",
            ] {
                let rows = |table: &str| {
                    let updated = exec(
                        &runtime,
                        &format!("UPDATE {table} SET nr = nr WHERE {condition}"),
                    );
                    let sql = format!("SELECT nr FROM {table} WHERE {condition}");
                    (numbers(&runtime, &sql), updated.affected_rows)
                };
                let right = rows("plain");
                assert_eq!(rows("by_hash"), right, "{state}, HASH: {condition}");
                assert_eq!(rows("by_btree"), right, "{state}, BTREE: {condition}");
            }
        }
    }

    /// A unique index takes `5` and `"5"` for different keys. Both are found.
    #[test]
    fn a_unique_index_finds_the_number_and_the_text() {
        [false, true]
            .into_iter()
            .for_each(a_unique_index_finds_the_number_and_the_text_in);
    }

    fn a_unique_index_finds_the_number_and_the_text_in(on_disk: bool) {
        let directory = tempfile::tempdir().expect("directory");
        let runtime = open(&directory, on_disk);
        exec(&runtime, "CREATE DOCUMENT d");
        exec(&runtime, "CREATE UNIQUE INDEX d_n ON d (n) USING HASH");
        for body in [r#"{"nr":1,"n":5}"#, r#"{"nr":2,"n":"5"}"#] {
            exec(&runtime, &format!("INSERT INTO d DOCUMENT VALUES ({body})"));
        }
        for state in ["new", "saved"] {
            if state == "saved" {
                runtime.checkpoint().expect("checkpoint");
            }
            for condition in ["n = 5", "n = '5'", "n IN (5, 6)"] {
                let sql = format!("SELECT nr FROM d WHERE {condition}");
                assert_eq!(numbers(&runtime, &sql).len(), 2, "{state}: {sql}");
            }
        }
    }

    /// Asking for the text beside each number costs no read of the index.
    #[test]
    fn an_index_with_numbers_alone_excludes_a_text_without_a_read() {
        [false, true]
            .into_iter()
            .for_each(an_index_with_numbers_alone_excludes_a_text_without_a_read_in);
    }

    fn an_index_with_numbers_alone_excludes_a_text_without_a_read_in(on_disk: bool) {
        let directory = tempfile::tempdir().expect("directory");
        let runtime = open(&directory, on_disk);
        exec(&runtime, "CREATE DOCUMENT d");
        exec(&runtime, "CREATE INDEX d_n ON d (n) USING HASH");
        let known = |key: &[u8]| {
            let indexes = &runtime.index_store_ref().hash;
            indexes.with_index("d", "d_n", |index| {
                index.expect("index").try_contains_key(key)
            })
        };
        let rows = |condition: &str| {
            let sql = format!("SELECT nr FROM d WHERE {condition}");
            numbers(&runtime, &sql).len()
        };
        exec(
            &runtime,
            r#"INSERT INTO d DOCUMENT VALUES ({"nr":1,"n":5}), ({"nr":2,"n":6})"#,
        );
        runtime.checkpoint().expect("checkpoint");
        assert_eq!(known(b"5"), Some(false));
        assert_eq!(known(&5.0f64.to_le_bytes()), Some(false));
        assert_ne!(known(&5i64.to_le_bytes()), Some(false), "a row has it");
        assert_eq!((rows("n = 5"), rows("n = '5'")), (1, 1));

        exec(
            &runtime,
            r#"INSERT INTO d DOCUMENT VALUES ({"nr":3,"n":"5"})"#,
        );
        assert_eq!(known(b"5"), Some(true));
        assert_eq!((rows("n = 5"), rows("n = '5'")), (2, 2));
        runtime.checkpoint().expect("checkpoint");
        assert_ne!(known(b"5"), Some(false), "the text is on disk now");
        assert_eq!((rows("n = 5"), rows("n = '5'")), (2, 2));
        assert_eq!((rows("n IN (5, 6)"), rows("n = 6")), (3, 1));
    }

    /// A `DELETE` on its own, which takes another way than one in `BEGIN`.
    #[test]
    fn a_delete_by_index_leaves_no_equal_document_behind() {
        for method in ["HASH", "BTREE"] {
            for condition in ["n = 5", "n = '5'", "n IN (5, 6)", "name = 'x' AND n = 5"] {
                let runtime = RedDBRuntime::in_memory().expect("runtime");
                fill(&runtime, "plain", &[]);
                fill(&runtime, "indexed", &[("n", method)]);
                let left = |name: &str| {
                    exec(&runtime, &format!("DELETE FROM {name} WHERE {condition}"));
                    numbers(&runtime, &format!("SELECT nr FROM {name}"))
                };
                assert_eq!(left("indexed"), left("plain"), "{method}: {condition}");
            }
        }
    }

    #[test]
    fn the_keys_are_those_of_the_values_that_compare_equal() {
        let values = [
            Value::Integer(5),
            Value::UnsignedInteger(5),
            Value::Float(5.0),
            Value::text("5"),
            Value::text("5.0"),
            Value::text("05"),
            Value::Float(5.5),
            Value::text("5.5"),
            Value::Integer(0),
            Value::Float(0.0),
            Value::Float(-0.0),
            Value::text("0"),
            Value::text("-0"),
            Value::Integer(-3),
            Value::text("-3"),
            Value::Integer(9_007_199_254_740_993),
            Value::Float(9_007_199_254_740_992.0),
            Value::text("9007199254740993"),
            Value::text("9007199254740992"),
            Value::UnsignedInteger(u64::MAX),
            Value::text("18446744073709551615"),
            Value::Integer(i64::MIN),
            Value::Float(i64::MIN as f64),
            Value::Float(1e300),
            Value::Boolean(true),
            Value::text("true"),
            Value::text("five"),
            Value::text(""),
        ];
        let large = |n: &f64| n.abs() >= WHOLE_NUMBERS_EXACT;
        let literals = values.iter().filter(|v| !matches!(v, Value::Boolean(_)));
        for (literal, holds) in literals.flat_map(|literal| {
            [
                (literal, ColumnHolds::WhatADocumentCan),
                (literal, ColumnHolds::WhatAFieldOfADocumentCan),
            ]
        }) {
            let Some(keys) = EqualKeys::of(holds, literal) else {
                assert!(
                    matches!(literal, Value::Float(n) if large(n)),
                    "{literal:?}"
                );
                continue;
            };
            let keys: Vec<_> = keys.into_iter().collect();
            for stored in &values {
                let kept_as_integer =
                    matches!(stored, Value::Float(n) if n.fract() == 0.0 && !large(n));
                if kept_as_integer && holds == ColumnHolds::WhatAFieldOfADocumentCan {
                    continue;
                }
                let equal = crate::runtime::join_filter::compare_runtime_values(
                    stored,
                    literal,
                    CompareOp::Eq,
                );
                let key = crate::runtime::index_store::value_to_bytes(stored);
                let named = keys.iter().any(|one| one.as_ref() == key.as_slice());
                assert!(named || !equal, "{literal:?} misses {stored:?}");
            }
        }
    }

    /// The keys rely on this: whatever writes `5.0`, the document has `5`.
    #[test]
    fn a_document_keeps_a_decimal_without_a_fraction_as_a_whole_number() {
        [false, true]
            .into_iter()
            .for_each(a_document_keeps_a_decimal_without_a_fraction_as_a_whole_number_in);
    }

    fn a_document_keeps_a_decimal_without_a_fraction_as_a_whole_number_in(on_disk: bool) {
        let directory = tempfile::tempdir().expect("directory");
        let runtime = open(&directory, on_disk);
        for table in ["plain", "by_hash", "by_btree"] {
            exec(&runtime, &format!("CREATE DOCUMENT {table}"));
            if let Some(method) = table.strip_prefix("by_") {
                exec(
                    &runtime,
                    &format!("CREATE INDEX i_{table} ON {table} (n) USING {method}"),
                );
            }
            exec(
                &runtime,
                &format!(
                    "INSERT INTO {table} DOCUMENT VALUES \
                     ({{\"nr\":1,\"n\":5.0}}), ({{\"nr\":2,\"n\":0.5e1}}), \
                     ({{\"nr\":3,\"n\":1}}), ({{\"nr\":4,\"n\":2.5}}), ({{\"nr\":5,\"n\":4.5}})"
                ),
            );
            for change in [
                "n = 5.0 WHERE nr = 3",
                "n = n * 2 WHERE nr = 4",
                "n = n + 0.5 WHERE nr = 5",
            ] {
                exec(&runtime, &format!("UPDATE {table} SET {change}"));
            }
        }
        for state in ["new", "saved"] {
            if state == "saved" {
                runtime.checkpoint().expect("checkpoint");
            }
            for condition in ["n = 5", "n = 5.0", "n = '5'", "n IN (5, 6)"] {
                let rows = |table: &str| {
                    let sql = format!("SELECT nr FROM {table} WHERE {condition}");
                    numbers(&runtime, &sql)
                };
                assert_eq!(rows("plain").len(), 5, "{state}: {condition}");
                assert_eq!(rows("by_hash"), rows("plain"), "{state}, HASH: {condition}");
                assert_eq!(
                    rows("by_btree"),
                    rows("plain"),
                    "{state}, BTREE: {condition}"
                );
            }
        }
    }

    /// The trees for joins and for ranges have numbers and texts apart. They
    /// say so after a restart too, when nothing else is known about the keys.
    #[test]
    fn an_index_without_texts_is_not_asked_for_the_text_of_a_number() {
        for (method, name) in [("HASH", "d_n"), ("BTREE", "d_n_hash")] {
            for on_disk in [false, true] {
                an_index_without_texts_is_not_asked_for_the_text_of_a_number_in(
                    on_disk, method, name,
                );
            }
        }
    }

    fn an_index_without_texts_is_not_asked_for_the_text_of_a_number_in(
        on_disk: bool,
        method: &str,
        name: &str,
    ) {
        let directory = tempfile::tempdir().expect("directory");
        let excluded = |runtime: &RedDBRuntime| {
            let indexes = &runtime.index_store_ref().hash;
            indexes.excludes_text("d", name, b"5")
        };
        let both = |runtime: &RedDBRuntime| {
            ["n = 5", "n = '5'", "n IN (5, 6)"].map(|condition| {
                numbers(
                    runtime,
                    &format!("SELECT nr FROM d WHERE {condition} AND nr > 0"),
                )
                .len()
            })
        };
        {
            let runtime = open(&directory, on_disk);
            exec(&runtime, "CREATE DOCUMENT d");
            exec(
                &runtime,
                r#"INSERT INTO d DOCUMENT VALUES ({"nr":1,"n":5}), ({"nr":2,"n":6}), ({"nr":3})"#,
            );
            runtime.checkpoint().expect("checkpoint");
            exec(
                &runtime,
                &format!("CREATE INDEX d_n ON d (n) USING {method}"),
            );
            runtime.checkpoint().expect("checkpoint");
            assert!(excluded(&runtime), "{method}, made on saved rows");
            assert_eq!(both(&runtime), [1, 1, 2]);
        }
        {
            let runtime = open(&directory, on_disk);
            assert!(excluded(&runtime), "after a restart");
            assert_eq!(both(&runtime), [1, 1, 2]);
            exec(
                &runtime,
                r#"INSERT INTO d DOCUMENT VALUES ({"nr":4,"n":"5"})"#,
            );
            assert!(!excluded(&runtime), "a new text");
            assert_eq!(both(&runtime), [2, 2, 3]);
            runtime.checkpoint().expect("checkpoint");
            assert!(!excluded(&runtime), "a saved text");
            assert_eq!(both(&runtime), [2, 2, 3]);
        }
        let runtime = open(&directory, on_disk);
        assert!(!excluded(&runtime), "a saved text after a restart");
        assert_eq!(both(&runtime), [2, 2, 3]);
        exec(&runtime, "UPDATE d SET n = 7 WHERE nr = 4");
        assert_eq!(both(&runtime), [1, 1, 2]);
        runtime.checkpoint().expect("checkpoint");
        assert_eq!(both(&runtime), [1, 1, 2]);
    }
}
