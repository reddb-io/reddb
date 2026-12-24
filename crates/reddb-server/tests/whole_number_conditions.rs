//! A condition that calculates with whole numbers compares exactly (B-764).
//! A `FLOAT` can't tell neighbours apart above 2^53.

use reddb_server::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;

const EDGE: i64 = 1 << 53;
/// Neighbours below and above 2^53, on both sides of zero.
const NUMBERS: &[i64] = &[
    -EDGE - 3,
    -EDGE - 2,
    -EDGE - 1,
    -EDGE,
    -EDGE + 1,
    -7,
    -1,
    0,
    1,
    7,
    EDGE - 1,
    EDGE,
    EDGE + 1,
    EDGE + 2,
    EDGE + 3,
];
/// Neighbours at both ends of `BIGINT`.
const ENDS: &[i64] = &[
    i64::MIN + 1,
    i64::MIN + 2,
    i64::MIN + 3,
    i64::MAX - 3,
    i64::MAX - 2,
    i64::MAX - 1,
];

type Calculation = (&'static str, fn(i64) -> i64);
const CALCULATIONS: &[Calculation] = &[
    ("big + 1", |n| n + 1),
    ("1 + big", |n| n + 1),
    ("big - 1", |n| n - 1),
    ("5 - big", |n| 5 - n),
    ("big * 3", |n| n * 3),
    ("big * -1", |n| -n),
    ("big / 2", |n| n / 2),
    ("big % 5", |n| n % 5),
    ("-big + 1", |n| -n + 1),
    ("(big + 2) * 2 - big", |n| (n + 2) * 2 - n),
];
const AT_THE_ENDS: &[Calculation] = &[
    ("big + 1", |n| n + 1),
    ("big - 1", |n| n - 1),
    ("big * 1", |n| n),
    ("big / 2", |n| n / 2),
    ("big % 5", |n| n % 5),
    ("0 - big", |n| -n),
];

fn change(runtime: &RedDBRuntime, sql: &str) {
    if let Err(error) = runtime.execute_query(sql) {
        panic!("{sql}: {error}");
    }
}

/// The column `v` of the answer.
fn run(runtime: &RedDBRuntime, sql: &str) -> Vec<i64> {
    let result = runtime
        .execute_query(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
    numbers(&result.result.records)
}

fn numbers(records: &[reddb_server::storage::query::UnifiedRecord]) -> Vec<i64> {
    records
        .iter()
        .map(|row| match row.get("v") {
            Some(Value::Integer(n) | Value::BigInt(n)) => *n,
            other => panic!("no whole number: {other:?}"),
        })
        .collect()
}

/// The same numbers in a table, `n`, and as documents, `docs`. The row with the
/// number `numbers[i]` has the id `i`. `same` has the number once more.
fn runtime(numbers: &[i64]) -> RedDBRuntime {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    change(&runtime, "CREATE TABLE n (id INT, big BIGINT, same BIGINT)");
    change(&runtime, "CREATE DOCUMENT docs");
    for (id, n) in numbers.iter().enumerate() {
        for sql in [
            format!("INSERT INTO n (id, big, same) VALUES ({id}, {n}, {n})"),
            format!(
                "INSERT INTO docs DOCUMENT VALUES ({{\"id\": {id}, \"big\": {n}, \"same\": {n}}})"
            ),
        ] {
            change(&runtime, &sql);
        }
    }
    runtime
}

fn check(numbers: &[i64], calculations: &[Calculation]) {
    let runtime = runtime(numbers);
    for (expr, calculate) in calculations {
        let ids = |test: &dyn Fn(i64) -> bool| -> Vec<i64> {
            (0i64..)
                .zip(numbers)
                .filter(|(_, n)| test(calculate(**n)))
                .map(|(id, _)| id)
                .collect()
        };
        for from in ["n", "docs"] {
            let find = |condition: String| {
                let sql = format!("SELECT id AS v FROM {from} WHERE {condition}");
                let mut found = run(&runtime, &sql);
                found.sort_unstable();
                (found, sql)
            };
            for wanted in numbers.iter().map(|n| calculate(*n)) {
                let equal = ids(&|n| n == wanted);
                let sql = format!("SELECT id AS v FROM {from} WHERE {expr} = $1");
                let result = runtime
                    .execute_query_with_params(&sql, &[Value::Integer(wanted)])
                    .unwrap_or_else(|error| panic!("{sql}: {error}"));
                let mut found = self::numbers(&result.result.records);
                found.sort_unstable();
                assert_eq!(found, equal, "{sql} with {wanted}");

                // The lexer reads the magnitude before applying a unary minus.
                // i64::MIN is representable as a parameter but not as a literal.
                if wanted == i64::MIN {
                    continue;
                }
                for condition in [
                    format!("{expr} = {wanted}"),
                    format!("{wanted} = ({expr})"),
                    format!("{expr} BETWEEN {wanted} AND {wanted}"),
                    format!("{expr} IN ({wanted})"),
                    format!("NOT ({expr} <> {wanted})"),
                ] {
                    let (found, sql) = find(condition);
                    assert_eq!(found, equal, "{sql}");
                }
                let (found, sql) = find(format!("{expr} > {wanted}"));
                assert_eq!(found, ids(&|n| n > wanted), "{sql}");
                let (found, sql) = find(format!("{expr} <= {wanted}"));
                assert_eq!(found, ids(&|n| n <= wanted), "{sql}");
            }
        }
    }
    // Against another column.
    for from in ["n", "docs"] {
        let count = |condition: &str| {
            run(
                &runtime,
                &format!("SELECT id AS v FROM {from} WHERE {condition}"),
            )
            .len()
        };
        assert_eq!(count("big + 1 > same"), numbers.len(), "{from}");
        assert_eq!(count("big + 1 = same + 1"), numbers.len(), "{from}");
        assert_eq!(count("big - 1 = same"), 0, "{from}");
    }
}

#[test]
fn a_condition_with_a_calculation_compares_exactly() {
    check(NUMBERS, CALCULATIONS);
}

#[test]
fn a_condition_with_a_calculation_compares_exactly_at_both_ends() {
    check(ENDS, AT_THE_ENDS);
}

#[test]
fn delete_and_update_meet_only_the_right_row() {
    for from in ["n", "docs"] {
        let runtime = runtime(NUMBERS);
        for (id, n) in NUMBERS.iter().enumerate() {
            let mark = 1_000_000 + id;
            let sql = format!("UPDATE {from} SET same = {mark} WHERE big + 1 = {}", n + 1);
            change(&runtime, &sql);
            let sql = format!("SELECT id AS v FROM {from} WHERE same = {mark}");
            assert_eq!(run(&runtime, &sql), [id as i64], "{sql}");
        }
        for (id, n) in NUMBERS.iter().enumerate() {
            let sql = format!("DELETE FROM {from} WHERE big - 1 = {}", n - 1);
            change(&runtime, &sql);
            let mut left = run(&runtime, &format!("SELECT id AS v FROM {from}"));
            left.sort_unstable();
            let expected: Vec<i64> = (id as i64 + 1..NUMBERS.len() as i64).collect();
            assert_eq!(left, expected, "after {sql}");
        }
    }
}

#[test]
fn join_having_and_order_by_calculate_exactly() {
    let runtime = runtime(NUMBERS);
    let all: Vec<i64> = (0..NUMBERS.len() as i64).collect();
    for from in ["n", "docs"] {
        let sql = format!("SELECT a.id AS v FROM {from} a JOIN n b ON a.big + 1 = b.big + 1");
        let mut found = run(&runtime, &sql);
        found.sort_unstable();
        assert_eq!(found, all, "{sql}");
        let sql = format!(
            "SELECT a.id AS v FROM {from} a JOIN n b ON a.id = b.id WHERE a.big + 1 = {}",
            EDGE + 2
        );
        assert_eq!(run(&runtime, &sql), [12], "{sql}");
        let sql = format!("SELECT id AS v FROM {from} ORDER BY big + 1");
        assert_eq!(run(&runtime, &sql), all, "{sql}");
        let sql = format!("SELECT id AS v FROM {from} ORDER BY 0 - big LIMIT 3");
        assert_eq!(run(&runtime, &sql), [14, 13, 12], "{sql}");
        let sql = format!(
            "SELECT id AS v FROM {from} GROUP BY id HAVING MAX(big) + 1 = {}",
            EDGE + 2
        );
        assert_eq!(run(&runtime, &sql), [12], "{sql}");
    }
}

/// A result that doesn't fit is an error. It never finds a row.
#[test]
fn a_condition_that_overflows_is_refused_and_changes_nothing() {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    for sql in [
        "CREATE TABLE n (id INT, big BIGINT, small BIGINT)",
        "INSERT INTO n (id, big, small) VALUES (1, 9223372036854775807, -9223372036854775807)",
        "INSERT INTO n (id, big, small) VALUES (2, 1, 1)",
    ] {
        change(&runtime, sql);
    }
    for condition in [
        "big + 1 > 0",
        "big * 2 > 0",
        "small - 2 < 0",
        "big - small > 0",
    ] {
        for statement in [
            "SELECT id AS v FROM n",
            "UPDATE n SET id = 9",
            "DELETE FROM n",
        ] {
            let sql = format!("{statement} WHERE {condition}");
            let error = runtime.execute_query(&sql).err();
            let error = error.map(|error| error.to_string()).unwrap_or_default();
            assert!(error.contains("overflow"), "{sql}: {error:?}");
        }
        let left = run(&runtime, "SELECT id AS v FROM n ORDER BY id");
        assert_eq!(left, [1, 2], "{condition}");
    }
}

#[test]
fn unsigned_numbers_are_compared_exactly_too() {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    for sql in [
        "CREATE TABLE u (id INT, n UNSIGNED)",
        "INSERT INTO u (id, n) VALUES (1, 9007199254740992), (2, 9007199254740993)",
    ] {
        change(&runtime, sql);
    }
    // Bind the actual unsigned value. Calculating it in UPDATE would also
    // test the independent assignment evaluator and its overflow handling.
    runtime
        .execute_query_with_params(
            "INSERT INTO u (id, n) VALUES (3, $1)",
            &[Value::UnsignedInteger(1 << 63)],
        )
        .expect("insert unsigned boundary");
    assert_eq!(
        run(
            &runtime,
            "SELECT id AS v FROM u WHERE n > 9223372036854775807"
        ),
        [3]
    );
    for (condition, expected) in [
        ("n + 1 = 9007199254740994", 2),
        ("n - 1 = 9007199254740991", 1),
        ("n * 1 = 9007199254740993", 2),
        ("n - 1 = 9223372036854775807", 3),
        ("n - 1 > 9007199254740992", 3),
    ] {
        let sql = format!("SELECT id AS v FROM u WHERE {condition}");
        assert_eq!(run(&runtime, &sql), [expected], "{sql}");
    }
}
