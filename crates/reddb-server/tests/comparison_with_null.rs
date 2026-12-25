//! A comparison with `NULL` is unknown, and `NOT` keeps it unknown (B-383).
//!
//! Every way to test a condition has to agree on that: the common evaluator,
//! the compiled filter, the indexes, the column masks of saved documents and a
//! `JOIN`. The random conditions are judged by a small model in this file.

use std::path::Path;

use reddb_server::storage::doc_bitmap_cache::doc_bitmap_cache_stats_snapshot;
use reddb_server::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;

const ROWS: i64 = 240;
const NUMBERS: [i64; 9] = [-3, 0, 1, 5, 9, 254, 255, 256, 300];
const TEXTS: [&str; 4] = ["a", "ab", "b", "c"];
const COMPARISONS: [&str; 6] = ["=", "<>", "<", "<=", ">", ">="];

struct Random(u64);

impl Random {
    fn below(&mut self, limit: usize) -> usize {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        ((self.0 >> 33) as usize) % limit
    }

    fn pick<T: Copy>(&mut self, values: &[T]) -> T {
        values[self.below(values.len())]
    }

    /// One time in four there is no value.
    fn maybe<T: Copy>(&mut self, values: &[T]) -> Option<T> {
        (self.below(4) > 0).then(|| self.pick(values))
    }
}

#[derive(Clone, Copy)]
struct Row {
    id: i64,
    n: Option<i64>,
    m: Option<i64>,
    s: Option<&'static str>,
}

fn rows() -> Vec<Row> {
    let mut random = Random(7);
    (1..=ROWS)
        .map(|id| Row {
            id,
            n: random.maybe(&NUMBERS),
            m: random.maybe(&NUMBERS),
            s: random.maybe(&TEXTS),
        })
        .collect()
}

#[derive(Debug)]
enum Condition {
    Number(&'static str, &'static str, Option<i64>),
    Text(&'static str, Option<&'static str>),
    Columns(&'static str),
    Sum(&'static str, Option<i64>),
    In(Vec<Option<i64>>, bool),
    Between(Option<i64>, Option<i64>, bool),
    Like(&'static str, bool),
    IsNull(&'static str, bool),
    Not(Box<Condition>),
    And(Box<Condition>, Box<Condition>),
    Or(Box<Condition>, Box<Condition>),
}

fn random_condition(random: &mut Random, depth: usize) -> Condition {
    let mut inner = |random: &mut Random| Box::new(random_condition(random, depth - 1));
    match random.below(if depth == 0 { 8 } else { 14 }) {
        0 => Condition::Number(
            random.pick(&["n", "m"]),
            random.pick(&COMPARISONS),
            random.maybe(&NUMBERS),
        ),
        1 => Condition::Text(random.pick(&COMPARISONS), random.maybe(&TEXTS)),
        2 => Condition::Columns(random.pick(&COMPARISONS)),
        3 => Condition::Sum(random.pick(&COMPARISONS), random.maybe(&NUMBERS)),
        4 => {
            // Long lists are hashed.
            let length = random.pick(&[1, 2, 3, 12]);
            let mut values: Vec<_> = (0..length).map(|_| Some(random.pick(&NUMBERS))).collect();
            if random.below(3) == 0 {
                values.push(None);
            }
            Condition::In(values, random.below(2) == 0)
        }
        5 => Condition::Between(
            random.maybe(&NUMBERS),
            random.maybe(&NUMBERS),
            random.below(2) == 0,
        ),
        6 => Condition::Like(random.pick(&["a", "b"]), random.below(2) == 0),
        7 => Condition::IsNull(random.pick(&["n", "m", "s"]), random.below(2) == 0),
        8 | 9 => Condition::Not(inner(random)),
        10 | 11 => Condition::And(inner(random), inner(random)),
        _ => Condition::Or(inner(random), inner(random)),
    }
}

fn literal(value: Option<impl ToString>) -> String {
    value.map_or("NULL".to_string(), |value| value.to_string())
}

fn quoted(value: Option<&str>) -> String {
    literal(value.map(|value| format!("'{value}'")))
}

fn compare<T: PartialOrd>(left: Option<T>, op: &str, right: Option<T>) -> Option<bool> {
    let (left, right) = (left?, right?);
    Some(match op {
        "=" => left == right,
        "<>" => left != right,
        "<" => left < right,
        "<=" => left <= right,
        ">" => left > right,
        _ => left >= right,
    })
}

fn and(left: Option<bool>, right: Option<bool>) -> Option<bool> {
    match (left, right) {
        (Some(false), _) | (_, Some(false)) => Some(false),
        (Some(true), Some(true)) => Some(true),
        _ => None,
    }
}

fn negate(negated: bool, truth: Option<bool>) -> Option<bool> {
    truth.map(|truth| truth != negated)
}

impl Condition {
    /// `of` goes before each column.
    fn sql(&self, of: &str) -> String {
        let not = |negated: &bool| if *negated { "NOT " } else { "" };
        match self {
            Self::Number(column, op, value) => format!("{of}{column} {op} {}", literal(*value)),
            Self::Text(op, value) => format!("{of}s {op} {}", quoted(*value)),
            Self::Columns(op) => format!("{of}n {op} {of}m"),
            Self::Sum(op, value) => format!("{of}n + 1 {op} {}", literal(*value)),
            Self::In(values, negated) => {
                let values: Vec<_> = values.iter().map(|value| literal(*value)).collect();
                format!("{of}n {}IN ({})", not(negated), values.join(", "))
            }
            Self::Between(low, high, negated) => format!(
                "{of}n {}BETWEEN {} AND {}",
                not(negated),
                literal(*low),
                literal(*high)
            ),
            Self::Like(start, negated) => format!("{of}s {}LIKE '{start}%'", not(negated)),
            Self::IsNull(column, negated) => format!("{of}{column} IS {}NULL", not(negated)),
            Self::Not(inner) => format!("NOT ({})", inner.sql(of)),
            Self::And(left, right) => format!("({} AND {})", left.sql(of), right.sql(of)),
            Self::Or(left, right) => format!("({} OR {})", left.sql(of), right.sql(of)),
        }
    }

    fn truth(&self, row: &Row) -> Option<bool> {
        let number = |column: &str| if column == "n" { row.n } else { row.m };
        match self {
            Self::Number(column, op, value) => compare(number(column), op, *value),
            Self::Text(op, value) => compare(row.s, op, *value),
            Self::Columns(op) => compare(row.n, op, row.m),
            Self::Sum(op, value) => compare(row.n.map(|n| n + 1), op, *value),
            Self::In(values, negated) => {
                let found = row.n?;
                let truth = if values.contains(&Some(found)) {
                    Some(true)
                } else {
                    (!values.contains(&None)).then_some(false)
                };
                negate(*negated, truth)
            }
            Self::Between(low, high, negated) => negate(
                *negated,
                and(compare(row.n, ">=", *low), compare(row.n, "<=", *high)),
            ),
            Self::Like(start, negated) => negate(*negated, row.s.map(|s| s.starts_with(start))),
            Self::IsNull(column, negated) => {
                let is_null = match *column {
                    "s" => row.s.is_none(),
                    column => number(column).is_none(),
                };
                Some(is_null != *negated)
            }
            Self::Not(inner) => negate(true, inner.truth(row)),
            Self::And(left, right) => and(left.truth(row), right.truth(row)),
            Self::Or(left, right) => negate(
                true,
                and(
                    negate(true, left.truth(row)),
                    negate(true, right.truth(row)),
                ),
            ),
        }
    }

    fn matches(&self, rows: &[Row]) -> Vec<i64> {
        rows.iter()
            .filter(|row| self.truth(row) == Some(true))
            .map(|row| row.id)
            .collect()
    }
}

fn run(runtime: &RedDBRuntime, sql: &str) -> u64 {
    runtime
        .execute_query(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"))
        .affected_rows
}

fn numbers(runtime: &RedDBRuntime, sql: &str) -> Vec<i64> {
    let result = runtime
        .execute_query(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
    let mut numbers: Vec<_> = result
        .result
        .records
        .iter()
        .map(|record| match record.get("id") {
            Some(Value::Integer(id) | Value::BigInt(id)) => *id,
            Some(Value::UnsignedInteger(id)) => *id as i64,
            other => panic!("{sql}: {other:?}"),
        })
        .collect();
    numbers.sort_unstable();
    numbers
}

fn open(path: &Path) -> RedDBRuntime {
    RedDBRuntime::with_options(
        RedDBOptions::persistent(path)
            .with_memory_budget(64 * 1024 * 1024)
            .with_bounded_disk_residency(true),
    )
    .expect("open runtime")
}

/// `plain` and `indexed` are tables, `docs` holds documents. An empty column is
/// left out in one half of the rows, and `NULL` in the other.
fn fill(runtime: &RedDBRuntime, rows: &[Row]) {
    for table in ["plain", "indexed"] {
        run(
            runtime,
            &format!(
                "CREATE TABLE {table} (id INT PRIMARY KEY, part INT, n INT, m INT, s TEXT, mark INT)"
            ),
        );
    }
    run(runtime, "CREATE INDEX by_n ON indexed (n) USING BTREE");
    run(runtime, "CREATE INDEX by_m ON indexed (m) USING HASH");
    run(runtime, "CREATE INDEX by_s ON indexed (s) USING BTREE");
    run(runtime, "CREATE DOCUMENT docs");
    run(runtime, "CREATE TABLE one (id INT PRIMARY KEY, part INT)");
    run(runtime, "INSERT INTO one (id, part) VALUES (1, 1)");
    for row in rows {
        let values = [
            ("id", literal(Some(row.id))),
            ("part", "1".to_string()),
            ("n", literal(row.n)),
            ("m", literal(row.m)),
            ("s", quoted(row.s)),
        ];
        let values: Vec<_> = values
            .into_iter()
            .filter(|(_, value)| value != "NULL" || row.id % 2 == 0)
            .collect();
        let list = |part: fn(&(&str, String)) -> String| {
            values.iter().map(part).collect::<Vec<_>>().join(", ")
        };
        let names = list(|(name, _)| name.to_string());
        let literals = list(|(_, value)| value.clone());
        for table in ["plain", "indexed"] {
            run(
                runtime,
                &format!("INSERT INTO {table} ({names}) VALUES ({literals})"),
            );
        }
        let fields = list(|(name, value)| {
            format!(
                "\"{name}\": {}",
                value.replace('\'', "\"").replace("NULL", "null")
            )
        });
        run(
            runtime,
            &format!("INSERT INTO docs DOCUMENT VALUES ({{{fields}}})"),
        );
    }
}

fn check(runtime: &RedDBRuntime, rows: &[Row], condition: &Condition, when: &str) {
    let expected = condition.matches(rows);
    let sql = condition.sql("");
    for table in ["plain", "indexed", "docs"] {
        assert_eq!(
            numbers(runtime, &format!("SELECT id FROM {table} WHERE {sql}")),
            expected,
            "{when}, {table}: {sql}"
        );
        assert_eq!(
            numbers(
                runtime,
                &format!("SELECT COUNT(*) AS id FROM {table} WHERE {sql}")
            ),
            [expected.len() as i64],
            "{when}, count of {table}: {sql}"
        );
    }
    let sql = condition.sql("x.");
    assert_eq!(
        numbers(
            runtime,
            &format!("SELECT x.id AS id FROM plain x JOIN one y ON x.part = y.part WHERE {sql}")
        ),
        expected,
        "{when}, JOIN: {sql}"
    );
}

#[test]
fn random_conditions_agree_with_standard_sql() {
    let directory = tempfile::tempdir().expect("temporary database");
    let path = directory.path().join("data.rdb");
    let rows = rows();
    let mut random = Random(383);
    let mut runtime = open(&path);
    fill(&runtime, &rows);
    for round in 0..150 {
        let condition = random_condition(&mut random, 3);
        check(&runtime, &rows, &condition, &format!("in memory {round}"));
        // A write chooses its rows with the same condition.
        for table in ["plain", "indexed"] {
            let sql = condition.sql("");
            let expected = condition.matches(&rows);
            let changed = run(
                &runtime,
                &format!("UPDATE {table} SET mark = {round} WHERE {sql}"),
            );
            assert_eq!(changed, expected.len() as u64, "UPDATE {table}: {sql}");
            assert_eq!(
                numbers(
                    &runtime,
                    &format!("SELECT id FROM {table} WHERE mark = {round}")
                ),
                expected,
                "UPDATE {table}: {sql}"
            );
        }
    }

    runtime.checkpoint().expect("checkpoint");
    drop(runtime);
    runtime = open(&path);
    // Build the column masks of the documents.
    for n in 0..8 {
        run(
            &runtime,
            &format!("SELECT id FROM docs WHERE n > {n} AND m > {n} AND s = 'a'"),
        );
    }
    let before = doc_bitmap_cache_stats_snapshot().hits_total;
    for round in 0..300 {
        let condition = random_condition(&mut random, 3);
        check(&runtime, &rows, &condition, &format!("saved {round}"));
    }
    assert!(
        doc_bitmap_cache_stats_snapshot().hits_total > before,
        "no condition used the column masks"
    );
}

/// `DELETE … WHERE n <> NULL` removed every row with a value (B-382).
#[test]
fn a_write_that_compares_with_null_finds_no_row() {
    let directory = tempfile::tempdir().expect("temporary database");
    let path = directory.path().join("data.rdb");
    let rows = rows();
    let ids: Vec<_> = rows.iter().map(|row| row.id).collect();
    let mut runtime = open(&path);
    fill(&runtime, &rows);
    for when in ["in memory", "saved"] {
        for table in ["plain", "indexed", "docs"] {
            for condition in [
                "n <> NULL",
                "n = NULL",
                "NULL = NULL",
                "NOT (n = NULL)",
                "NOT (n > NULL)",
                "n + 1 <> NULL",
                "n NOT IN (5, NULL)",
                "NOT (n IN (5, NULL)) AND n <> 5",
                "s <> NULL",
                "s NOT LIKE NULL",
                "NOT (n BETWEEN NULL AND NULL)",
                "n NOT BETWEEN NULL AND NULL",
                "id > 0 AND n <> NULL",
                "NOT (id = 0 OR n = NULL)",
            ] {
                for sql in [
                    format!("DELETE FROM {table} WHERE {condition}"),
                    format!("UPDATE {table} SET part = 2 WHERE {condition}"),
                ] {
                    assert_eq!(run(&runtime, &sql), 0, "{when}: {sql}");
                }
            }
            for condition in ["n <> $1", "NOT (n = $1)", "NOT (n IN (5, $1))", "n = $1"] {
                let sql = format!("DELETE FROM {table} WHERE {condition}");
                let result = runtime
                    .execute_query_with_params(&sql, &[Value::Null])
                    .unwrap_or_else(|error| panic!("{sql}: {error}"));
                assert_eq!(result.affected_rows, 0, "{when}: {sql}");
            }
            assert_eq!(
                numbers(&runtime, &format!("SELECT id FROM {table} WHERE part = 1")),
                ids,
                "{when}: {table}"
            );
        }
        runtime.checkpoint().expect("checkpoint");
        drop(runtime);
        runtime = open(&path);
    }
}

#[test]
fn graphs_and_queues_follow_the_same_rule() {
    let runtime = RedDBRuntime::in_memory().expect("runtime");
    run(&runtime, "CREATE QUEUE jobs");
    for (id, n) in [(1, "5"), (2, "9"), (3, "null")] {
        run(
            &runtime,
            &format!("QUEUE PUSH jobs {{\"id\": {id}, \"n\": {n}}}"),
        );
    }
    run(&runtime, "QUEUE PUSH jobs {\"id\": 4}");
    for sql in [
        "INSERT INTO people NODE (label, id_no, n) VALUES ('a', 1, 5)",
        "INSERT INTO people NODE (label, id_no, n) VALUES ('b', 2, 9)",
        "INSERT INTO people NODE (label, id_no, n) VALUES ('c', 3, NULL)",
        "INSERT INTO people NODE (label, id_no) VALUES ('d', 4)",
    ] {
        run(&runtime, sql);
    }
    for (condition, expected) in [
        ("n = 5", 1),
        ("n <> 5", 1),
        ("NOT (n = 5)", 1),
        ("NOT (n > 5)", 1),
        ("n NOT IN (5)", 1),
        ("n NOT BETWEEN 1 AND 6", 1),
        ("n NOT IN (5, NULL)", 0),
        ("n = NULL", 0),
        ("n <> NULL", 0),
        ("NOT (n = NULL)", 0),
        ("n IS NULL", 2),
        ("n IS NOT NULL", 2),
        ("n = 5 OR n IS NULL", 3),
    ] {
        let count = |sql: String| {
            let result = runtime
                .execute_query(&sql)
                .unwrap_or_else(|error| panic!("{sql}: {error}"));
            assert_eq!(result.result.records.len(), expected, "{sql}");
        };
        count(format!("SELECT payload FROM QUEUE jobs WHERE {condition}"));
        let of_node = condition.replace("n ", "n.n ");
        count(format!("MATCH (n) WHERE {of_node} RETURN n.id_no"));
    }
}

/// `NOT IN` of a subquery without rows accepts every row, `NULL` too.
#[test]
fn an_empty_list_contains_nothing() {
    let runtime = RedDBRuntime::in_memory().expect("runtime");
    let rows = rows();
    fill(&runtime, &rows);
    let ids: Vec<_> = rows.iter().map(|row| row.id).collect();
    for table in ["plain", "indexed", "docs"] {
        for (condition, expected) in [
            ("n NOT IN (SELECT part FROM one WHERE part = 7)", &ids[..]),
            ("NOT (n IN (SELECT part FROM one WHERE part = 7))", &ids[..]),
            ("n IN (SELECT part FROM one WHERE part = 7)", &[]),
        ] {
            let sql = format!("SELECT id FROM {table} WHERE {condition}");
            assert_eq!(numbers(&runtime, &sql), expected, "{sql}");
        }
    }
}

/// A condition can count the rows for which another one is unknown, or ask
/// for them. The expected rows are those of PostgreSQL.
#[test]
fn a_condition_around_an_unknown_one_sees_that_it_is_unknown() {
    let runtime = RedDBRuntime::in_memory().expect("runtime");
    for sql in [
        "CREATE TABLE plain (id INT PRIMARY KEY, n INT)",
        "CREATE TABLE indexed (id INT PRIMARY KEY, n INT)",
        "CREATE INDEX indexed_n ON indexed (n) USING BTREE",
        "CREATE DOCUMENT docs",
        "INSERT INTO docs DOCUMENT VALUES ({id: 1, n: 5}), ({id: 2, n: 9}), ({id: 3, n: null}), ({id: 4})",
        "CREATE TABLE other (id INT PRIMARY KEY, n INT)",
        "INSERT INTO other (id, n) VALUES (1, 5), (2, NULL)",
    ] {
        run(&runtime, sql);
    }
    for table in ["plain", "indexed"] {
        run(
            &runtime,
            &format!("INSERT INTO {table} (id, n) VALUES (1, 5), (2, 9), (3, NULL)"),
        );
        run(&runtime, &format!("INSERT INTO {table} (id) VALUES (4)"));
    }
    for table in ["plain", "indexed", "docs"] {
        for (condition, expected) in [
            ("EXISTS (SELECT 1 FROM other o WHERE o.n = T.n)", &[1][..]),
            (
                "NOT EXISTS (SELECT 1 FROM other o WHERE o.n = T.n)",
                &[2, 3, 4],
            ),
            (
                "NOT EXISTS (SELECT 1 FROM other o WHERE o.n <> T.n)",
                &[1, 3, 4],
            ),
            ("n IN (SELECT n FROM other)", &[1]),
            ("n NOT IN (SELECT n FROM other)", &[]),
            ("n NOT IN (SELECT n FROM other WHERE n <> 9)", &[2]),
            (
                "n NOT IN (SELECT n FROM other WHERE n <> NULL)",
                &[1, 2, 3, 4],
            ),
            ("(n = 5) IS NULL", &[3, 4]),
            ("COALESCE(n = 5, TRUE) = TRUE", &[1, 3, 4]),
            ("(n <> 5) IS NULL", &[3, 4]),
            ("(n <> 5) IS NOT NULL", &[1, 2]),
            ("(n = NULL) IS NULL", &[1, 2, 3, 4]),
            ("COALESCE(n <> 5, TRUE) = TRUE", &[2, 3, 4]),
            ("COALESCE(n <> 5, FALSE) = TRUE", &[2]),
            (
                "CASE WHEN n = NULL THEN FALSE ELSE TRUE END = TRUE",
                &[1, 2, 3, 4],
            ),
            ("CASE WHEN n <> 5 THEN TRUE ELSE FALSE END = TRUE", &[2]),
            ("CASE WHEN NOT (n = 5) THEN 1 ELSE 0 END = 0", &[1, 3, 4]),
        ] {
            let condition = condition.replace("T.", &format!("{table}."));
            let sql = format!("SELECT id FROM {table} WHERE {condition}");
            assert_eq!(numbers(&runtime, &sql), expected, "{sql}");
        }
    }
}

/// A subquery that finds fewer rows makes these conditions true for more rows.
/// The deleted rows are those of PostgreSQL.
#[test]
fn a_delete_around_an_unknown_condition_removes_exactly_these_rows() {
    let runtime = RedDBRuntime::in_memory().expect("runtime");
    run(&runtime, "CREATE TABLE other (id INT PRIMARY KEY, n INT)");
    run(
        &runtime,
        "INSERT INTO other (id, n) VALUES (1, 5), (2, NULL)",
    );
    for (number, (condition, deleted, left)) in [
        (
            "NOT EXISTS (SELECT 1 FROM other o WHERE o.n <> T.n)",
            3,
            &[2][..],
        ),
        ("n NOT IN (SELECT n FROM other WHERE n <> 5)", 4, &[]),
        ("n NOT IN (SELECT n FROM other WHERE n <> 9)", 1, &[1, 3, 4]),
    ]
    .into_iter()
    .enumerate()
    {
        for kind in ["plain", "indexed", "docs"] {
            let name = format!("{kind}{number}");
            if kind == "docs" {
                run(&runtime, &format!("CREATE DOCUMENT {name}"));
                run(
                    &runtime,
                    &format!(
                        "INSERT INTO {name} DOCUMENT VALUES ({{id: 1, n: 5}}), ({{id: 2, n: 9}}), ({{id: 3, n: null}}), ({{id: 4}})"
                    ),
                );
            } else {
                run(
                    &runtime,
                    &format!("CREATE TABLE {name} (id INT PRIMARY KEY, n INT)"),
                );
                if kind == "indexed" {
                    run(
                        &runtime,
                        &format!("CREATE INDEX {name}_n ON {name} (n) USING BTREE"),
                    );
                }
                run(
                    &runtime,
                    &format!("INSERT INTO {name} (id, n) VALUES (1, 5), (2, 9), (3, NULL)"),
                );
                run(&runtime, &format!("INSERT INTO {name} (id) VALUES (4)"));
            }
            let condition = condition.replace("T.", &format!("{name}."));
            let sql = format!("DELETE FROM {name} WHERE {condition}");
            assert_eq!(run(&runtime, &sql), deleted, "{sql}");
            let rest = numbers(&runtime, &format!("SELECT id FROM {name}"));
            assert_eq!(rest, left, "{sql}");
        }
    }
}

/// Two empty keys are no pair.
#[test]
fn a_join_pairs_no_empty_keys() {
    let runtime = RedDBRuntime::in_memory().expect("runtime");
    let rows = rows();
    fill(&runtime, &rows);
    let with_n: Vec<_> = rows
        .iter()
        .filter(|row| row.n.is_some())
        .map(|row| row.id)
        .collect();
    let without_n: Vec<_> = rows
        .iter()
        .filter(|row| row.n.is_none())
        .map(|row| row.id)
        .collect();
    for (join, expected) in [
        ("JOIN indexed y ON x.id = y.id AND x.n = y.n", &with_n),
        ("JOIN indexed y ON x.n = y.n AND x.id = y.id", &with_n),
        (
            "LEFT JOIN indexed y ON x.id = y.id AND x.n = y.n WHERE y.id IS NULL",
            &without_n,
        ),
    ] {
        let sql = format!("SELECT x.id AS id FROM plain x {join}");
        assert_eq!(&numbers(&runtime, &sql), expected, "{sql}");
    }
    // Without the primary key these are 57,600 pairs, which are hashed.
    let partners = |of: &Row, same: fn(&Row, &Row) -> bool| -> usize {
        rows.iter().filter(|row| same(of, row)).count()
    };
    let same_n = |x: &Row, y: &Row| x.n.is_some() && x.n == y.n;
    let same_s = |x: &Row, y: &Row| x.s.is_some() && x.s == y.s;
    for (key, same) in [
        ("n", same_n as fn(&Row, &Row) -> bool),
        ("s", same_s as fn(&Row, &Row) -> bool),
    ] {
        let pairs: usize = rows.iter().map(|row| partners(row, same)).sum();
        let alone = rows.iter().filter(|row| partners(row, same) == 0).count();
        for table in ["plain", "indexed", "docs"] {
            for (join, expected) in [("JOIN", pairs), ("LEFT JOIN", pairs + alone)] {
                let sql =
                    format!("SELECT x.id AS id FROM plain x {join} {table} y ON x.{key} = y.{key}");
                assert_eq!(numbers(&runtime, &sql).len(), expected, "{sql}");
            }
        }
    }
}
