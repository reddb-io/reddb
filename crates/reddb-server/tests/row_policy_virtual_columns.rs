//! A row policy that names a `VIRTUAL` generated column reads its value, as a
//! `WHERE` does.
use reddb_server::auth::Role;
use reddb_server::runtime::mvcc::{clear_current_auth_identity, set_current_auth_identity};
use reddb_server::runtime::RuntimeQueryResult;
use reddb_server::{RedDBOptions, RedDBResult, RedDBRuntime};
use reddb_types::Value;

fn root(runtime: &RedDBRuntime, sql: &str) -> RuntimeQueryResult {
    runtime
        .execute_query(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"))
}

fn as_clerk(runtime: &RedDBRuntime, sql: &str) -> RedDBResult<RuntimeQueryResult> {
    struct Reset;
    impl Drop for Reset {
        fn drop(&mut self) {
            clear_current_auth_identity();
        }
    }
    set_current_auth_identity("clerk".to_string(), Role::Write);
    let _reset = Reset;
    runtime.execute_query(sql)
}

fn ids(result: &RuntimeQueryResult) -> Vec<i64> {
    let rows = result.result.records.iter();
    let mut ids: Vec<_> = rows
        .map(|row| match row.get("id") {
            Some(Value::Integer(id) | Value::BigInt(id)) => *id,
            other => panic!("expected an id, found {other:?}"),
        })
        .collect();
    ids.sort_unstable();
    ids
}

/// `v` with n = 1, 2, 3, NULL and -2, and the policy `using`.
fn protected(using: &str) -> RedDBRuntime {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    for sql in [
        "CREATE TABLE v (id INTEGER PRIMARY KEY, n INTEGER, name TEXT, note TEXT, \
         twice INTEGER GENERATED ALWAYS AS (n * 2) VIRTUAL, \
         four INTEGER GENERATED ALWAYS AS (twice * 2) VIRTUAL, \
         loud TEXT GENERATED ALWAYS AS (UPPER(name)) VIRTUAL)",
        "INSERT INTO v (id, n, name) VALUES (1, 1, 'ann'), (2, 2, 'bob'), (3, 3, 'cid')",
        "INSERT INTO v (id, name) VALUES (4, 'dan')",
        "INSERT INTO v (id, n) VALUES (5, -2)",
        "CREATE TABLE closed (amount INTEGER, half INTEGER, \
         whole INTEGER GENERATED ALWAYS AS (half * 2) VIRTUAL)",
        "INSERT INTO closed (amount, half) VALUES (4, 2)",
        "CREATE TABLE other (oid INTEGER)",
        "INSERT INTO other (oid) VALUES (1), (2), (3), (4), (5)",
        &format!("CREATE POLICY p ON v USING ({using})"),
        "ALTER TABLE v ENABLE ROW LEVEL SECURITY",
    ] {
        root(&runtime, sql);
    }
    runtime
}

/// The rows that a statement without policies finds.
fn stored(runtime: &RedDBRuntime, condition: &str) -> Vec<i64> {
    root(runtime, "ALTER TABLE v DISABLE ROW LEVEL SECURITY");
    let rows = ids(&root(
        runtime,
        &format!("SELECT id FROM v WHERE {condition}"),
    ));
    root(runtime, "ALTER TABLE v ENABLE ROW LEVEL SECURITY");
    rows
}

/// What reads and changes the table admits exactly `visible`.
fn check(using: &str, visible: &[i64]) {
    let runtime = protected(using);
    let read = |sql: &str| ids(&as_clerk(&runtime, sql).unwrap_or_else(|e| panic!("{sql}: {e}")));
    for sql in [
        "SELECT id FROM v",
        "SELECT * FROM v",
        "SELECT id FROM v WHERE id > 0 ORDER BY twice",
    ] {
        assert_eq!(read(sql), visible, "{using}: {sql}");
    }
    let count = as_clerk(&runtime, "SELECT COUNT(*) AS c FROM v").expect("count");
    let counted = count.result.records[0].get("c").cloned();
    let expected = visible.len() as i64;
    assert!(
        matches!(counted, Some(Value::Integer(c) | Value::BigInt(c)) if c == expected)
            || matches!(counted, Some(Value::UnsignedInteger(c)) if c == expected as u64),
        "{using}: {counted:?}"
    );
    let joined = "SELECT v.id AS id FROM v JOIN other ON other.oid = v.id";
    assert_eq!(read(joined), visible, "{using}: {joined}");

    as_clerk(&runtime, "UPDATE v SET note = 'a'").expect(using);
    assert_eq!(stored(&runtime, "note = 'a'"), visible, "{using}: UPDATE");
    as_clerk(
        &runtime,
        "UPDATE v SET note = 'b' FROM other WHERE other.oid = v.id",
    )
    .expect(using);
    assert_eq!(
        stored(&runtime, "note = 'b'"),
        visible,
        "{using}: UPDATE FROM"
    );
    for id in 1..=5 {
        let sql = format!("UPDATE v SET note = 'c' WHERE id = {id} RETURNING id");
        let changed = ids(&as_clerk(&runtime, &sql).expect(using));
        let expected: &[i64] = if visible.contains(&id) { &[id] } else { &[] };
        assert_eq!(changed, expected, "{using}: {sql}");
    }
    as_clerk(&runtime, "DELETE FROM v").expect(using);
    let hidden: Vec<i64> = (1..=5).filter(|id| !visible.contains(id)).collect();
    assert_eq!(stored(&runtime, "id > 0"), hidden, "{using}: DELETE");
}

#[test]
fn a_policy_reads_the_value_of_a_virtual_column() {
    for (using, visible) in [
        ("twice = 4", vec![2]),
        ("TWICE = 4", vec![2]),
        ("twice <> 4", vec![1, 3, 5]),
        ("twice > 2", vec![2, 3]),
        ("NOT (twice = 4)", vec![1, 3, 5]),
        ("NOT (TWICE = 4)", vec![1, 3, 5]),
        ("twice NOT IN (4)", vec![1, 3, 5]),
        ("twice IN (2, 4)", vec![1, 2]),
        ("NOT (twice BETWEEN 3 AND 5)", vec![1, 3, 5]),
        ("twice IS NULL", vec![4]),
        ("twice IS NOT NULL", vec![1, 2, 3, 5]),
        ("four NOT IN (8)", vec![1, 3, 5]),
        ("NOT (four = 8 OR id = 1)", vec![3, 5]),
        ("loud = 'BOB'", vec![2]),
        ("NOT (loud LIKE 'B%')", vec![1, 3, 4]),
        ("twice NOT IN (SELECT amount FROM closed)", vec![1, 3, 5]),
        ("twice = (SELECT MAX(whole) FROM closed)", vec![2]),
        ("id > 1 AND NOT (twice = 6)", vec![2, 5]),
    ] {
        // Whether a missing value satisfies `<>` or `NOT` is a rule of every
        // condition, so row 4 is where a WHERE has it.
        let condition = using.replace("TWICE", "twice");
        let expected = stored(&protected("id > 0"), &condition);
        let known = |ids: &[i64]| {
            ids.iter()
                .copied()
                .filter(|id| *id != 4)
                .collect::<Vec<_>>()
        };
        assert_eq!(known(&expected), known(&visible), "WHERE {condition}");
        check(using, &expected);
    }
}

#[test]
fn exists_reads_the_value_on_both_sides() {
    for (using, visible) in [
        (
            "NOT EXISTS (SELECT 1 FROM closed WHERE closed.amount = v.twice)",
            vec![1, 3, 4, 5],
        ),
        (
            "EXISTS (SELECT 1 FROM closed WHERE closed.amount = v.twice)",
            vec![2],
        ),
        (
            "NOT EXISTS (SELECT 1 FROM closed WHERE closed.whole = v.twice)",
            vec![1, 3, 4, 5],
        ),
        (
            "NOT EXISTS (SELECT 1 FROM closed WHERE closed.whole = v.n * 2)",
            vec![1, 3, 4, 5],
        ),
    ] {
        let runtime = protected("id > 0");
        assert_eq!(stored(&runtime, using), visible, "WHERE {using}");
    }
}

#[test]
fn a_new_or_changed_row_is_tested_with_the_value() {
    let runtime = protected("twice NOT IN (4)");
    let refused = [
        "INSERT INTO v (id, n) VALUES (6, 2)",
        "UPDATE v SET n = 2 WHERE id = 1",
    ];
    for sql in refused {
        let answer = as_clerk(&runtime, sql);
        assert!(answer.is_err(), "{sql} was accepted");
    }
    assert_eq!(stored(&runtime, "twice = 4"), [2]);
    as_clerk(&runtime, "INSERT INTO v (id, n) VALUES (7, 5)").expect("an allowed row");
    as_clerk(&runtime, "UPDATE v SET n = 6 WHERE id = 1").expect("an allowed change");
    assert_eq!(stored(&runtime, "twice IN (10, 12)"), [1, 7]);
}
