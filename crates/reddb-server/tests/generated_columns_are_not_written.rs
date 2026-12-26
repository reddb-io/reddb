//! A generated column takes its value only from its expression. A statement that
//! names one to write it is refused (B-1172).

use reddb_server::storage::query::UnifiedRecord;
use reddb_server::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;

fn database() -> RedDBRuntime {
    let db = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    for sql in [
        "CREATE TABLE g (id INTEGER PRIMARY KEY, n INTEGER, \
         virt INTEGER GENERATED ALWAYS AS (n * 2) VIRTUAL, \
         stored INTEGER GENERATED ALWAYS AS (n * 3) STORED)",
        "INSERT INTO g (id, n) VALUES (1, 1), (2, 2)",
        "CREATE TABLE s (id INTEGER, n INTEGER)",
        "INSERT INTO s (id, n) VALUES (1, 7), (5, 8)",
    ] {
        db.execute_query(sql).expect(sql);
    }
    db
}

fn rows(db: &RedDBRuntime) -> Vec<String> {
    let sql = "SELECT id, n, virt, stored FROM g ORDER BY id";
    let result = db.execute_query(sql).expect(sql).result;
    let row = |row: &UnifiedRecord| {
        ["id", "n", "virt", "stored"]
            .map(|name| format!("{:?}", row.get(name)))
            .join(" ")
    };
    result.records.iter().map(row).collect()
}

#[test]
fn a_statement_that_names_one_is_refused() {
    let db = database();
    let before = rows(&db);
    for sql in [
        "INSERT INTO g (id, n, COLUMN) VALUES (3, 3, 9)",
        "INSERT INTO g (id, n, COLUMN) VALUES (3, 3, 9), (4, 4, 9)",
        "INSERT INTO g (id, n, COLUMN) VALUES (3, 3, NULL)",
        "INSERT INTO g (id, n, COLUMN) SELECT id, n, n AS m FROM s",
        "INSERT INTO g (id, n) VALUES (1, 4) ON CONFLICT (id) DO UPDATE SET COLUMN = 1",
        "UPDATE g SET COLUMN = 5",
        "UPDATE g SET n = 4, COLUMN = 5 WHERE id = 1",
        "UPDATE g SET COLUMN = 5 WHERE id = 99",
        "UPDATE g SET COLUMN = s.n FROM s WHERE s.id = g.id",
        "MERGE INTO g USING s ON g.id = s.id WHEN MATCHED THEN UPDATE SET n = s.n \
         WHEN NOT MATCHED THEN INSERT (id, COLUMN) VALUES (s.id, s.n)",
    ] {
        for column in ["virt", "stored"] {
            let sql = sql.replace("COLUMN", column);
            let error = db.execute_query(&sql).map(|_| ()).expect_err(&sql);
            assert!(error.to_string().contains(column), "{sql}: {error}");
            assert_eq!(rows(&db), before, "{sql}");
        }
    }
}

fn computed<const N: usize>(rows: [(i64, i64); N]) -> Vec<String> {
    let row = |(id, n): (i64, i64)| {
        [id, n, n * 2, n * 3]
            .map(|value| format!("{:?}", Some(Value::Integer(value))))
            .join(" ")
    };
    rows.map(row).to_vec()
}

/// A dump names every column of the row, and so does an exported file.
#[test]
fn a_dump_and_a_file_with_their_values_still_load() {
    let db = database();
    let sql = "INSERT INTO g (id, n, virt, stored) VALUES (3, 3, NULL, 9)";
    let reddb_rql::ast::QueryExpr::Insert(mut row) =
        reddb_rql::parser::parse(sql).expect("insert").query
    else {
        panic!("not an insert");
    };
    row.value_exprs = Vec::new();
    row.values = vec![vec![
        Value::Integer(3),
        Value::Integer(3),
        Value::Null,
        Value::Integer(9),
    ]];
    db.import_dump_row(row, false).expect("a dumped row");
    let folder = tempfile::tempdir().expect("folder");
    let file = folder.path().join("g.csv");
    std::fs::write(&file, "id,n,virt,stored\n4,4,8,12\n").expect("file");
    let path = file.display();
    let copy = format!("COPY g FROM '{path}' WITH (FORMAT csv, HEADER true)");
    db.execute_query(&copy).expect(&copy);
    assert_eq!(rows(&db), computed([(1, 1), (2, 2), (3, 3), (4, 4)]));
    // Only these two may do this.
    db.execute_query(&sql.replace("(3, 3", "(5, 5"))
        .expect_err("a statement");
}

/// Without a list of columns the statement names none.
#[test]
fn a_select_may_bring_their_values_without_a_column_list() {
    for items in ["id, n, virt, stored", "*"] {
        let db = database();
        for sql in [
            "CREATE TABLE h (id INTEGER PRIMARY KEY, n INTEGER, \
         virt INTEGER GENERATED ALWAYS AS (n * 2) VIRTUAL, \
         stored INTEGER GENERATED ALWAYS AS (n * 3) STORED)",
            "INSERT INTO h (id, n) VALUES (3, 3), (4, 4)",
            &format!("INSERT INTO g SELECT {items} FROM h"),
        ] {
            db.execute_query(sql).expect(sql);
        }
        assert_eq!(
            rows(&db),
            computed([(1, 1), (2, 2), (3, 3), (4, 4)]),
            "{items}"
        );
    }
}

#[test]
fn other_writes_still_compute_them() {
    let db = database();
    for sql in [
        "INSERT INTO g (id, n) VALUES (3, 3)",
        "INSERT INTO g (id, n) VALUES (1, 5) ON CONFLICT (id) DO UPDATE SET n = EXCLUDED.n",
        "UPDATE g SET n = 6 WHERE id = 2",
        "UPDATE g SET n = s.n FROM s WHERE s.id = g.id",
    ] {
        db.execute_query(sql).expect(sql);
    }
    assert_eq!(rows(&db), computed([(1, 7), (2, 6), (3, 3)]));
}
