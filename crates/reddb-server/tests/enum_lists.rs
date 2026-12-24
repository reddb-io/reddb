//! Two ENUM columns with different lists of values (B-424). A row holds the
//! place in the list, so `a.s = b.s` matched `new` with `paid`.
use reddb_server::{RedDBOptions, RedDBResult, RedDBRuntime};
use reddb_types::Value;

fn ids(runtime: &RedDBRuntime, sql: &str) -> RedDBResult<Vec<i64>> {
    let result = runtime.execute_query(sql)?;
    let mut ids: Vec<_> = result
        .result
        .records
        .iter()
        .map(|record| match record.get("id") {
            Some(Value::Integer(id)) => *id,
            other => panic!("{sql}: {other:?}"),
        })
        .collect();
    ids.sort_unstable();
    Ok(ids)
}

fn runtime() -> RedDBRuntime {
    let runtime = RedDBRuntime::in_memory().expect("runtime");
    for sql in [
        "CREATE TABLE a (id INT, s ENUM('new', 'paid', 'sent'))",
        "CREATE TABLE b (id INT, s ENUM('paid', 'sent', 'new'))",
        "CREATE TABLE same (id INT, s ENUM('new', 'paid', 'sent'))",
        "CREATE TABLE longer (id INT, s ENUM('new', 'paid', 'sent', 'lost'))",
        "CREATE TABLE two (id INT, x ENUM('new', 'paid'), y ENUM('paid', 'new'))",
        "INSERT INTO a (id, s) VALUES (1, 'new'), (2, 'paid'), (3, 'sent')",
        "INSERT INTO b (id, s) VALUES (1, 'new'), (2, 'paid'), (3, 'sent')",
        "INSERT INTO same (id, s) VALUES (1, 'new'), (2, 'paid')",
        "INSERT INTO longer (id, s) VALUES (2, 'paid'), (4, 'lost')",
        "INSERT INTO two (id, x, y) VALUES (1, 'new', 'paid'), (2, 'new', 'new')",
        "CREATE VIEW vb AS SELECT id AS other, s AS state FROM b",
        "CREATE TABLE states (s ENUM('new', 'paid') PRIMARY KEY)",
        "INSERT INTO states (s) VALUES ('new'), ('paid')",
    ] {
        runtime
            .execute_query(sql)
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
    }
    runtime
}

#[test]
fn a_statement_across_two_lists_is_refused_and_changes_nothing() {
    let runtime = runtime();
    let mut faults = Vec::new();
    for sql in [
        "SELECT a.id AS id FROM a JOIN b ON a.s = b.s",
        "SELECT a.id AS id FROM a LEFT JOIN b ON a.s = b.s",
        "SELECT a.id AS id FROM a JOIN b USING (s)",
        "SELECT a.id AS id FROM a JOIN b ON a.id = b.id AND a.s = b.s",
        "SELECT a.id AS id FROM a JOIN b ON a.id = b.id WHERE a.s <> b.s",
        "SELECT a.id AS id FROM a JOIN vb ON a.s = vb.state",
        "SELECT t FROM (SELECT x AS t, y AS u FROM two) q WHERE t = u",
        "WITH q AS (SELECT s FROM b) SELECT a.id AS id FROM a JOIN q ON a.s = q.s",
        "WITH q AS (SELECT * FROM b) SELECT a.id AS id FROM q JOIN a ON q.s = a.s",
        "WITH q AS (SELECT id, s AS t FROM b) SELECT a.id AS id FROM a JOIN q ON a.id = q.id WHERE a.s = q.t",
        "SELECT id FROM a WHERE s IN (SELECT s FROM b)",
        "SELECT id FROM a WHERE s NOT IN (SELECT s FROM b)",
        "SELECT id FROM a WHERE s = (SELECT MAX(s) FROM b)",
        "SELECT id FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.s = a.s)",
        "SELECT id FROM two WHERE x = y",
        "DELETE FROM two WHERE x <> y",
        "DELETE FROM a WHERE s NOT IN (SELECT s FROM b)",
        "DELETE FROM a USING b WHERE a.s = b.s",
        "UPDATE a SET id = 9 WHERE s IN (SELECT s FROM b)",
        "UPDATE a SET s = b.s FROM b WHERE a.id = b.id",
        "UPDATE two SET x = y",
        "INSERT INTO a (id, s) SELECT id, s FROM b",
        "INSERT INTO a SELECT * FROM b",
        "INSERT INTO a (id, s) SELECT other, state FROM vb",
        "INSERT INTO same (id, s) SELECT id, s FROM longer",
        "CREATE POLICY p ON a FOR SELECT USING (s IN (SELECT s FROM b))",
        "SELECT s FROM a UNION SELECT s FROM b",
        "SELECT id, s FROM a UNION ALL SELECT id, s FROM b",
        "SELECT * FROM a EXCEPT SELECT * FROM b",
        "SELECT s FROM a INTERSECT SELECT state FROM vb",
        "SELECT COALESCE(x, y) AS z FROM two",
        "SELECT CASE WHEN id = 1 THEN x ELSE y END AS z FROM two",
        "SELECT id FROM two WHERE CAST(x AS TEXT) = CAST(y AS TEXT)",
        "DELETE FROM a USING b WHERE CAST(a.s AS TEXT) = CAST(b.s AS TEXT)",
        "CREATE TABLE c (x ENUM('new', 'paid'), y ENUM('paid', 'new') CHECK (x <> y))",
        "ALTER TABLE two ADD COLUMN z ENUM('lost', 'new') CHECK (z <> x)",
        "CREATE TABLE child (id INT, s ENUM('paid', 'new'), FOREIGN KEY (s) REFERENCES states (s))",
    ] {
        match runtime
            .execute_query(sql)
            .map_err(|error| error.to_string())
        {
            Ok(_) => faults.push(format!("{sql}: no error")),
            Err(error) if !error.contains("same list") => faults.push(format!("{sql}: {error}")),
            Err(_) => {}
        }
    }
    assert!(faults.is_empty(), "{}", faults.join("\n"));
    for (value, expected) in [("new", 1), ("paid", 2), ("sent", 3)] {
        for table in ["a", "b"] {
            let sql = format!("SELECT id FROM {table} WHERE s = '{value}'");
            assert_eq!(ids(&runtime, &sql).unwrap(), [expected], "{sql}");
        }
    }
    assert_eq!(ids(&runtime, "SELECT id FROM two").unwrap(), [1, 2]);
    assert_eq!(ids(&runtime, "SELECT id FROM same").unwrap(), [1, 2]);
}

#[test]
fn the_same_list_still_works() {
    let runtime = runtime();
    for (sql, expected) in [
        (
            "SELECT a.id AS id FROM a JOIN same ON a.s = same.s",
            vec![1, 2],
        ),
        (
            "SELECT a.id AS id FROM a JOIN longer ON a.s = longer.s",
            vec![2],
        ),
        (
            "SELECT a.id AS id FROM a JOIN b ON a.id = b.id",
            vec![1, 2, 3],
        ),
        (
            "SELECT id FROM a WHERE s NOT IN (SELECT s FROM same)",
            vec![3],
        ),
        (
            "SELECT id FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.id = a.id)",
            vec![1, 2, 3],
        ),
        (
            "SELECT x.id AS id FROM a x JOIN a y ON x.s = y.s",
            vec![1, 2, 3],
        ),
        (
            "WITH q AS (SELECT s FROM same) SELECT a.id AS id FROM a JOIN q ON a.s = q.s",
            vec![1, 2],
        ),
        // What the error advises.
        (
            "SELECT a.id AS id FROM a JOIN b ON a.id = b.id WHERE (a.s = 'new' AND b.s = 'new') \
             OR (a.s = 'sent' AND b.s = 'sent')",
            vec![1, 3],
        ),
        (
            "SELECT id FROM a WHERE s = 'paid' UNION ALL SELECT id FROM b WHERE s = 'new'",
            vec![1, 2],
        ),
        (
            "SELECT id, s FROM same UNION ALL SELECT id, s FROM longer",
            vec![1, 2, 2, 4],
        ),
        (
            "SELECT id FROM two WHERE CAST(x AS TEXT) = CAST(x AS TEXT)",
            vec![1, 2],
        ),
    ] {
        assert_eq!(ids(&runtime, sql).unwrap(), expected, "{sql}");
    }
    for sql in [
        "INSERT INTO longer (id, s) SELECT id, s FROM a WHERE id = 3",
        "UPDATE same SET s = a.s FROM a WHERE same.id = 1 AND a.id = 3",
    ] {
        runtime
            .execute_query(sql)
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
    }
    for sql in [
        "SELECT id FROM longer WHERE s = 'sent'",
        "SELECT id FROM a WHERE s = 'sent'",
    ] {
        assert_eq!(ids(&runtime, sql).unwrap(), [3], "{sql}");
    }
    assert_eq!(
        ids(&runtime, "SELECT id FROM same WHERE s = 'sent'").unwrap(),
        [1]
    );
}

/// Versions before B-424 accepted such a definition. Its table still opens,
/// reads and writes as before.
#[test]
fn a_table_from_before_the_refusal_still_opens() {
    let folder = tempfile::tempdir().expect("folder");
    let options = || RedDBOptions::persistent(folder.path().join("data.rdb"));
    {
        let runtime = RedDBRuntime::with_options(options()).expect("runtime");
        for sql in [
            "CREATE TABLE states (s ENUM('new', 'paid') PRIMARY KEY)",
            "INSERT INTO states (s) VALUES ('new'), ('paid')",
            "CREATE TABLE child (id INT, s ENUM('new', 'paid'), \
             FOREIGN KEY (s) REFERENCES states (s))",
        ] {
            runtime
                .execute_query(sql)
                .unwrap_or_else(|error| panic!("{sql}: {error}"));
        }
        let mut contract = runtime.db().collection_contract("child").expect("contract");
        let other = || vec!["paid".to_string(), "new".to_string()];
        for declared in &mut contract.declared_columns {
            if declared.name == "s" {
                declared.enum_variants = other();
            }
        }
        for defined in &mut contract.table_def.as_mut().expect("definition").columns {
            if defined.name == "s" {
                defined.enum_variants = other();
            }
        }
        runtime
            .db()
            .save_collection_contract(contract)
            .expect("old definition");
        runtime.checkpoint().expect("checkpoint");
    }
    let runtime = RedDBRuntime::with_options(options()).expect("reopen");
    runtime
        .execute_query("INSERT INTO child (id, s) VALUES (1, 'paid')")
        .expect("insert");
    assert_eq!(
        ids(&runtime, "SELECT id FROM child WHERE s = 'paid'").unwrap(),
        [1]
    );
}
