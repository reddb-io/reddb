//! Row policies on columns that hold no text: dates, decimals, UUIDs and ENUMs.
//! A policy compares them by value.
use reddb_server::auth::Role;
use reddb_server::runtime::mvcc::{clear_current_auth_identity, set_current_auth_identity};
use reddb_server::runtime::RuntimeQueryResult;
use reddb_server::{RedDBOptions, RedDBResult, RedDBRuntime};
use reddb_types::Value;

const FIRST: &str = "00000000-0000-4000-8000-00000000000a";
const SECOND: &str = "00000000-0000-4000-8000-00000000000b";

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

fn ids(result: RuntimeQueryResult) -> Vec<i64> {
    let mut ids: Vec<_> = result
        .result
        .records
        .iter()
        .map(|row| match row.get("id") {
            Some(Value::Integer(id) | Value::BigInt(id)) => *id,
            other => panic!("expected an id, found {other:?}"),
        })
        .collect();
    ids.sort_unstable();
    ids
}

fn stored(runtime: &RedDBRuntime, condition: &str) -> Vec<i64> {
    root(runtime, "ALTER TABLE deals DISABLE ROW LEVEL SECURITY");
    let rows = ids(root(
        runtime,
        &format!("SELECT id FROM deals WHERE {condition}"),
    ));
    root(runtime, "ALTER TABLE deals ENABLE ROW LEVEL SECURITY");
    rows
}

fn fill(runtime: &RedDBRuntime) {
    root(
        runtime,
        &format!(
            "INSERT INTO deals (id, val, made, seen, born, price, cost, status, owner) VALUES \
             (1, 0, '1985-01-01 00:00:00', '1985-01-01T00:00:00Z', '1985-01-01', 7, 'USD 7', 'open', '{FIRST}'), \
             (2, 0, '2000-01-01 00:00:00', '2000-01-01T00:00:00Z', '2000-01-01', 50.25, 'USD 50.25', 'secret', '{SECOND}'), \
             (3, 0, '2025-06-01 00:00:00', '2025-06-01T00:00:00Z', '2025-06-01', 100, 'USD 100', 'open', '{FIRST}'), \
             (4, 0, '2031-01-01 00:00:00', '2031-01-01T00:00:00Z', '2031-01-01', 1000, 'USD 1000', 'late', '{SECOND}')"
        ),
    );
}

fn deals(index: &str) -> RedDBRuntime {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    root(
        &runtime,
        "CREATE TABLE deals (id INT PRIMARY KEY, val INT, made TIMESTAMP, seen TIMESTAMPTZ, \
         born DATE, price DECIMAL, cost MONEY, status ENUM('open', 'secret', 'late'), owner UUID)",
    );
    if !index.is_empty() {
        for column in ["made", "seen", "born", "price", "status", "owner"] {
            root(
                &runtime,
                &format!("CREATE INDEX deals_{column} ON deals ({column}) USING {index}"),
            );
        }
    }
    root(
        &runtime,
        "CREATE TABLE blocked (price INT, owner TEXT, status TEXT)",
    );
    root(
        &runtime,
        &format!("INSERT INTO blocked (price, owner, status) VALUES (7, '{FIRST}', 'open')"),
    );
    root(&runtime, "CREATE TABLE notes (id INT, deal INT, price INT)");
    root(
        &runtime,
        "INSERT INTO notes (id, deal, price) VALUES (1, 1, 7), (2, 2, 8), (3, 3, 100), (4, 4, 1000)",
    );
    fill(&runtime);
    runtime
}

#[test]
fn a_policy_on_a_typed_column_shows_only_its_rows() {
    let mine = format!("owner = '{FIRST}'");
    let others = format!("owner NOT IN ('{FIRST}')");
    let policies: &[(&str, &[i64])] = &[
        ("made < '2025-06-01'", &[1, 2]),
        ("NOT (made >= '2025-06-01')", &[1, 2]),
        ("made BETWEEN '2000-01-01' AND '2025-06-01'", &[2, 3]),
        ("made < 1748736000", &[1, 2]),
        ("seen < '2025-06-01'", &[1, 2]),
        ("seen <> '1985-01-01'", &[2, 3, 4]),
        ("seen < 1748736000000", &[1, 2]),
        ("born < '2025-06-01'", &[1, 2]),
        ("born NOT IN ('1985-01-01', '2031-01-01')", &[2, 3]),
        ("price < 60", &[1, 2]),
        ("price <> 7", &[2, 3, 4]),
        ("NOT (price = 7.00)", &[2, 3, 4]),
        ("cost < 'USD 60'", &[1, 2]),
        ("status <> 'secret'", &[1, 3, 4]),
        ("NOT (status = 'secret')", &[1, 3, 4]),
        ("status = 'open'", &[1, 3]),
        ("status NOT IN ('secret', 'late')", &[1, 3]),
        (&mine, &[1, 3]),
        (&others, &[2, 4]),
        ("price NOT IN (SELECT price FROM blocked)", &[2, 3, 4]),
        ("owner NOT IN (SELECT owner FROM blocked)", &[2, 4]),
        ("status NOT IN (SELECT status FROM blocked)", &[2, 4]),
    ];
    for index in ["", "BTREE", "HASH"] {
        let runtime = deals(index);
        for (using, visible) in policies {
            root(
                &runtime,
                &format!("CREATE POLICY p ON deals USING ({using})"),
            );
            root(&runtime, "ALTER TABLE deals ENABLE ROW LEVEL SECURITY");
            let what = format!("{using} {index}");
            for sql in [
                "SELECT id FROM deals",
                "SELECT id FROM deals WHERE id > 0",
                "SELECT id FROM (SELECT * FROM deals) q",
                "SELECT d.id AS id FROM deals d JOIN notes n ON d.id = n.deal",
                "SELECT n.id AS id FROM notes n JOIN deals d ON d.id = n.deal",
                "SELECT id FROM notes WHERE deal IN (SELECT id FROM deals)",
            ] {
                let rows =
                    as_clerk(&runtime, sql).unwrap_or_else(|error| panic!("{what}: {error}"));
                assert_eq!(ids(rows), *visible, "{sql}: {what}");
            }
            // A row without a visible partner is no row with a hidden one.
            let joined = as_clerk(
                &runtime,
                "SELECT d.id AS id FROM deals d JOIN notes n ON d.price = n.price",
            )
            .expect(&what);
            let equal: Vec<i64> = visible.iter().copied().filter(|id| *id != 2).collect();
            assert_eq!(ids(joined), equal, "join of two types: {what}");
            let count = as_clerk(&runtime, "SELECT COUNT(*) AS id FROM deals").expect(&what);
            let count = match count.result.records[0].get("id") {
                Some(Value::Integer(count)) => *count as usize,
                Some(Value::UnsignedInteger(count)) => *count as usize,
                other => panic!("expected a count, found {other:?}"),
            };
            assert_eq!(count, visible.len(), "COUNT: {what}");

            as_clerk(&runtime, "UPDATE deals SET val = 1").expect(&what);
            assert_eq!(stored(&runtime, "val = 1"), *visible, "UPDATE: {what}");
            as_clerk(&runtime, "DELETE FROM deals").expect(&what);
            let hidden: Vec<i64> = (1..=4).filter(|id| !visible.contains(id)).collect();
            assert_eq!(stored(&runtime, "id > 0"), hidden, "DELETE: {what}");

            root(&runtime, "DROP POLICY p ON deals");
            root(&runtime, "ALTER TABLE deals DISABLE ROW LEVEL SECURITY");
            root(&runtime, "DELETE FROM deals");
            fill(&runtime);
        }
    }
}

/// A policy is refused if its text is no value of the type.
#[test]
fn a_policy_that_cannot_be_tested_is_refused() {
    let runtime = deals("");
    for using in [
        "NOT (made >= 'yesterday')",
        "born <> 'soon'",
        "NOT (price = 'cheap')",
        "NOT (cost > 5)",
        "status <> 'hidden'",
        "status NOT LIKE 'sec%'",
    ] {
        let sql = format!("CREATE POLICY p ON deals USING ({using})");
        assert!(runtime.execute_query(&sql).is_err(), "{using}");
    }

    // The column can get its type after the policy. Then the statement is
    // refused.
    for sql in [
        "CREATE TABLE moved (id INT, made TEXT)",
        "CREATE POLICY p ON moved USING (NOT (made >= 'yesterday'))",
        "ALTER TABLE moved DROP COLUMN made",
        "ALTER TABLE moved ADD COLUMN made TIMESTAMP",
        "INSERT INTO moved (id, made) VALUES (1, '2025-01-01 00:00:00')",
        "ALTER TABLE moved ENABLE ROW LEVEL SECURITY",
    ] {
        root(&runtime, sql);
    }
    for sql in [
        "SELECT id FROM moved",
        "SELECT COUNT(*) AS n FROM moved",
        "UPDATE moved SET id = 2",
        "DELETE FROM moved",
    ] {
        let error = as_clerk(&runtime, sql).expect_err(sql).to_string();
        assert!(
            error.contains("row policy 'p' on 'moved'"),
            "{sql}: {error}"
        );
        assert!(!error.contains("yesterday"), "{sql}: {error}");
    }
    root(&runtime, "ALTER TABLE moved DISABLE ROW LEVEL SECURITY");
    assert_eq!(ids(root(&runtime, "SELECT id FROM moved")), [1]);
}
