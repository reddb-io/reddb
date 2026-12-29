//! Row policies on nested fields of a table. A row without the object of such a
//! field has no value to test, and no statement may reach it.
use reddb_server::auth::Role;
use reddb_server::runtime::mvcc::{clear_current_auth_identity, set_current_auth_identity};
use reddb_server::runtime::RuntimeQueryResult;
use reddb_server::{RedDBOptions, RedDBResult, RedDBRuntime};
use reddb_types::Value;

fn root(runtime: &RedDBRuntime, sql: &str) {
    runtime
        .execute_query(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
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

/// The numbers in the column `id`. A refused statement reaches no row.
fn ids(result: RedDBResult<RuntimeQueryResult>) -> Vec<i64> {
    let records = result.map_or_else(|_| Vec::new(), |answer| answer.result.records);
    let mut ids: Vec<_> = records
        .iter()
        .map(|row| match row.get("id") {
            Some(Value::Integer(id) | Value::BigInt(id)) => *id,
            Some(Value::UnsignedInteger(id)) => i64::try_from(*id).expect("small"),
            other => panic!("expected an id, found {other:?}"),
        })
        .collect();
    ids.sort_unstable();
    ids
}

/// The rows 2 and 4 have no object `deep`, and the row 3 has the number that the
/// policies refuse. No row has an object `body`.
fn table(runtime: &RedDBRuntime, name: &str, deep: &str, using: &str) {
    root(
        runtime,
        &format!("CREATE TABLE {name} (id INT, owner TEXT{deep})"),
    );
    for row in [
        "(id, owner, deep) VALUES (1, 'alice', {\"n\": 5})",
        "(id, owner) VALUES (2, 'bob')",
        "(id, owner, deep) VALUES (3, 'carl', {\"n\": 10})",
        "(id, owner) VALUES (4, 'dora')",
    ] {
        root(runtime, &format!("INSERT INTO {name} {row}"));
    }
    root(
        runtime,
        &format!("CREATE POLICY few ON {name} USING ({using})"),
    );
    root(
        runtime,
        &format!("ALTER TABLE {name} ENABLE ROW LEVEL SECURITY"),
    );
}

#[test]
fn no_statement_reaches_a_row_without_the_object_of_a_policy() {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    let mut wrong = Vec::new();
    let kinds = [", deep JSON", ""];
    for (kind, deep) in kinds.into_iter().enumerate() {
        for (number, (using, allowed)) in [
            ("deep.n NOT IN (10)", vec![1]),
            ("deep.n <> 10", vec![1]),
            ("NOT (deep.n = 10)", vec![1]),
            ("{t}.deep.n <> 10", vec![1]),
            ("deep.n IS NULL", vec![]),
            ("deep.n IS NULL OR deep.n = 5", vec![1]),
            ("id > 0 AND deep.n NOT IN (10)", vec![1]),
            ("deep.a.n NOT IN (10)", vec![]),
            ("body.nothing IS NULL", vec![]),
            ("body.owner NOT IN ('bob')", vec![1, 3, 4]),
            ("NOT (body.owner = 'bob')", vec![1, 3, 4]),
            ("LOWER(body.owner) <> 'bob'", vec![1, 3, 4]),
        ]
        .into_iter()
        .enumerate()
        {
            let name = format!("t{kind}x{number}");
            let using = using.replace("{t}", &name);
            table(&runtime, &name, deep, &using);
            for sql in [
                format!("SELECT id FROM {name}"),
                format!("SELECT * FROM {name} WHERE id > 0"),
                format!("SELECT id FROM {name} GROUP BY id"),
                format!("UPDATE {name} SET owner = owner WHERE id > 0 RETURNING id"),
                format!("DELETE FROM {name} WHERE id > 0 RETURNING id"),
            ] {
                // The count before the statement, because the last one removes rows.
                let count = format!("SELECT COUNT(*) AS id FROM {name}");
                let count = ids(as_clerk(&runtime, &count));
                let reached = ids(as_clerk(&runtime, &sql));
                if !reached.iter().all(|id| allowed.contains(id)) {
                    wrong.push(format!("{using}{deep}: {sql}: {reached:?}"));
                }
                if count.iter().any(|count| *count > allowed.len() as i64) {
                    wrong.push(format!("{using}{deep}: counts {count:?}"));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// The rule takes nothing from a row that has the object, or from a policy that
/// reads only columns.
#[test]
fn a_row_with_the_object_stays_reachable() {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    for (number, (using, expected)) in [
        ("deep.n NOT IN (10)", vec![1]),
        ("NOT (deep.n = 10)", vec![1]),
        ("deep.n IS NULL OR deep.n = 5", vec![1]),
        ("deep.other IS NULL", vec![1, 3]),
        ("owner NOT IN ('bob')", vec![1, 3, 4]),
        ("deep IS NULL", vec![2, 4]),
    ]
    .into_iter()
    .enumerate()
    {
        let name = format!("t{number}");
        table(&runtime, &name, ", deep JSON", using);
        let grouped = format!("SELECT id FROM {name} GROUP BY id");
        assert_eq!(ids(as_clerk(&runtime, &grouped)), expected, "{using}");
        let deleted = format!("DELETE FROM {name} WHERE id > 0 RETURNING id");
        assert_eq!(ids(as_clerk(&runtime, &deleted)), expected, "{using}");
    }
}
