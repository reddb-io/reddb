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

/// A row of an ENUM column can't be compared with a text that is none of its
/// values. The refusal must not depend on whether a hidden row meets it, or it
/// confirms a guess about that row.
#[test]
fn a_refused_enum_value_tells_nothing_of_a_hidden_row() {
    let runtime = deals("");
    root(
        &runtime,
        &format!("CREATE POLICY p ON deals USING (owner = '{FIRST}')"),
    );
    root(&runtime, "ALTER TABLE deals ENABLE ROW LEVEL SECURITY");
    let mut wrong = Vec::new();
    for test in [
        "status IN (SELECT 'zzz')",
        "status NOT IN (SELECT 'zzz')",
        "status = (SELECT 'zzz')",
        "status <> (SELECT 'zzz')",
        "status < (SELECT 'zzz')",
        "status BETWEEN (SELECT 'zzz') AND 'late'",
        "NOT (status IN (SELECT 'zzz'))",
        "CASE WHEN status = (SELECT 'zzz') THEN 1 ELSE 0 END = 1",
        "CASE WHEN status IN (SELECT 'zzz') THEN 1 ELSE 0 END = 1",
    ] {
        for statement in [
            "UPDATE deals SET val = 1 WHERE {}",
            "UPDATE deals SET val = 1 WHERE {} RETURNING id",
            "DELETE FROM deals WHERE {}",
            "DELETE FROM deals WHERE {} RETURNING id",
            "SELECT id FROM deals WHERE {}",
            "SELECT COUNT(*) AS n FROM deals WHERE {}",
            "INSERT INTO notes (id) SELECT id FROM deals WHERE {}",
            "INSERT INTO deals (id, val) VALUES (2, 1) ON CONFLICT (id) DO UPDATE SET val = 1 WHERE {}",
        ] {
            // Row 2 is hidden and has the first price. No row has the second.
            let answers = ["50.25", "50.75"].map(|price| {
                let sql = statement.replace("{}", &format!("price = {price} AND {test}"));
                as_clerk(&runtime, &sql)
                    .map(|done| (done.affected_rows, done.result.records.len()))
                    .map_err(|error| error.to_string())
            });
            if answers[0] != answers[1] {
                wrong.push(format!("{statement} {test}: {answers:?}"));
            }
        }
    }
    assert!(
        wrong.is_empty(),
        "{}",
        wrong.join(
            "
"
        )
    );
    assert_eq!(stored(&runtime, "val = 0"), [1, 2, 3, 4]);

    // The names of the type still find their rows.
    for (test, found) in [
        ("status IN (SELECT status FROM blocked)", vec![1, 3]),
        ("status = (SELECT 'open') AND id > 1", vec![3]),
    ] {
        let sql = format!("UPDATE deals SET val = 1 WHERE {test} RETURNING id");
        assert_eq!(ids(as_clerk(&runtime, &sql).expect(&sql)), found, "{sql}");
    }
}

/// A policy can calculate, and a stored value can make that fail. The row is
/// then hidden: an error would tell of it, and quote its value.
#[test]
fn a_policy_that_fails_on_a_row_hides_it() {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    root(&runtime, "CREATE TABLE own (id INT)");
    root(&runtime, "INSERT INTO own (id) VALUES (1), (2), (3), (4)");
    let rows = [
        (1, "a", "true", 1),
        (2, "b", "hidden words", 0),
        (3, "b", "true", 1),
        (4, "b", "false", 1),
    ];
    let mut wrong = Vec::new();
    for (number, (policy, shown)) in [
        (
            "CASE WHEN org = 'a' THEN TRUE ELSE CAST(note AS BOOLEAN) END = TRUE",
            vec![1, 3],
        ),
        ("CAST(note AS BOOLEAN) = TRUE", vec![1, 3]),
        ("NOT (CAST(note AS BOOLEAN) = FALSE)", vec![1, 3]),
        ("NOT (CAST(note AS BOOLEAN) = TRUE)", vec![4]),
        ("org = 'b' AND CAST(note AS BOOLEAN) = TRUE", vec![3]),
        ("10 / n > 5", vec![1, 3, 4]),
        // The rest of the policy still counts.
        ("CAST(note AS BOOLEAN) = TRUE OR id = 2", vec![1, 2, 3]),
    ]
    .into_iter()
    .enumerate()
    {
        let table = format!("t{number}");
        let documents = format!("d{number}");
        root(
            &runtime,
            &format!("CREATE TABLE {table} (id INT, org TEXT, note TEXT, n INT, extra INT)"),
        );
        root(&runtime, &format!("CREATE DOCUMENT {documents}"));
        for (id, org, note, n) in rows {
            root(
                &runtime,
                &format!(
                    "INSERT INTO {table} (id, org, note, n) VALUES ({id}, '{org}', '{note}', {n})"
                ),
            );
            root(
                &runtime,
                &format!(
                    r#"INSERT INTO {documents} DOCUMENT VALUES ({{"id": {id}, "org": "{org}", "note": "{note}", "n": {n}}})"#
                ),
            );
        }
        for (name, on) in [
            (&table, table.clone()),
            (&documents, format!("DOCUMENTS OF {documents}")),
        ] {
            root(
                &runtime,
                &format!("CREATE POLICY few ON {on} USING ({policy})"),
            );
            root(
                &runtime,
                &format!("ALTER TABLE {name} ENABLE ROW LEVEL SECURITY"),
            );
        }
        for (name, statement) in [
            (&table, "SELECT id FROM {t}"),
            (&table, "SELECT * FROM {t}"),
            (
                &table,
                "SELECT id FROM {t} WHERE id > 0 ORDER BY id LIMIT 9",
            ),
            (&table, "SELECT id FROM {t} WHERE LOWER(org) <> 'z'"),
            (&table, "SELECT id, COUNT(*) AS n FROM {t} GROUP BY id"),
            (&table, "SELECT DISTINCT id FROM {t}"),
            (&table, "WITH q AS (SELECT * FROM {t}) SELECT id FROM q"),
            (
                &table,
                "SELECT own.id AS id FROM own JOIN {t} ON own.id = {t}.id",
            ),
            (
                &table,
                "SELECT id FROM own WHERE id IN (SELECT id FROM {t})",
            ),
            (
                &table,
                "SELECT id FROM own WHERE EXISTS (SELECT 1 FROM {t} WHERE {t}.id = own.id)",
            ),
            (&documents, "SELECT id FROM {t}"),
            (&documents, "SELECT id FROM {t} WHERE id > 0"),
            (&table, "UPDATE {t} SET extra = 1 WHERE id > 0 RETURNING id"),
            (&table, "DELETE FROM {t} WHERE id > 0 RETURNING id"),
        ] {
            let sql = statement.replace("{t}", name);
            match as_clerk(&runtime, &sql) {
                Ok(answer) => {
                    let seen = ids(answer);
                    if seen != shown {
                        wrong.push(format!("{policy}: {sql}: {seen:?}"));
                    }
                }
                Err(error) => wrong.push(format!("{policy}: {sql}: {error}")),
            }
        }
        // A new row that nobody can judge is not stored.
        let sql = format!("INSERT INTO {table} (id, org, note, n) VALUES (9, 'b', 'other', 0)");
        if as_clerk(&runtime, &sql).is_ok() {
            wrong.push(format!("{policy}: {sql}: stored"));
        }
    }
    assert!(
        wrong.is_empty(),
        "{}",
        wrong.join(
            "
"
        )
    );
}
