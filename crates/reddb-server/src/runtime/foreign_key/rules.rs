//! What a foreign key allows and refuses, for the changes where the keys of a
//! statement alone could give another answer than all rows of both tables.

use crate::api::RedDBOptions;
use crate::application::ports::RuntimeEntityPort;
use crate::runtime::RedDBRuntime;
use reddb_types::Value;
use std::sync::Arc;

struct Tables(RedDBRuntime);

impl Tables {
    fn new(definitions: &[&str]) -> Self {
        let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
        let tables = Self(runtime);
        for sql in definitions {
            tables.run(sql);
        }
        tables
    }

    #[track_caller]
    fn run(&self, sql: &str) {
        if let Err(error) = self.0.execute_query(sql) {
            panic!("{sql}: {error}");
        }
    }

    #[track_caller]
    fn refused(&self, sql: &str) {
        match self.0.execute_query(sql) {
            Ok(_) => panic!("not refused: {sql}"),
            Err(error) => assert!(
                error.to_string().contains("foreign key violation"),
                "{sql}: {error}"
            ),
        }
    }

    #[track_caller]
    fn rows(&self, table: &str, expected: usize) {
        let rows = self
            .0
            .execute_query(&format!("SELECT * FROM {table}"))
            .expect("rows");
        assert_eq!(rows.result.records.len(), expected, "{table}");
        self.0.check_imported_references().expect("all rows");
    }
}

#[test]
fn a_row_with_a_null_in_its_key_needs_no_parent() {
    let tables = Tables::new(&[
        "CREATE TABLE parents (a INT, b INT, UNIQUE (a, b))",
        "CREATE TABLE children (num INT, a INT, b INT, FOREIGN KEY (a, b) REFERENCES parents (a, b))",
        "INSERT INTO parents (a, b) VALUES (1, 2)",
        "INSERT INTO children (num, a, b) VALUES (1, 1, NULL), (2, NULL, 9), (3, NULL, NULL), (4, 1, 2)",
    ]);
    tables.refused("INSERT INTO children (num, a, b) VALUES (5, 2, 1)");
    tables.refused("UPDATE children SET b = 3 WHERE num = 1");
    tables.run("UPDATE children SET b = 2 WHERE num = 1");
    tables.refused("DELETE FROM parents WHERE a = 1");
    tables.run("UPDATE children SET a = NULL");
    tables.run("DELETE FROM parents WHERE a = 1");
    tables.rows("children", 4);
}

#[test]
fn rows_of_one_statement_can_refer_to_each_other() {
    let tables = Tables::new(&[
        "CREATE TABLE parts (id INT PRIMARY KEY, whole INT, FOREIGN KEY (whole) REFERENCES parts (id))",
        "INSERT INTO parts (id, whole) VALUES (1, 1)",
        "INSERT INTO parts (id, whole) VALUES (2, 3), (3, 1)",
    ]);
    tables.refused("INSERT INTO parts (id, whole) VALUES (4, 5), (6, 4)");
    tables.refused("DELETE FROM parts WHERE id = 3");
    tables.refused("UPDATE parts SET id = 30 WHERE id = 3");
    tables.run("UPDATE parts SET id = 20 WHERE id = 2");
    tables.run("DELETE FROM parts WHERE id > 1");
    tables.run("DELETE FROM parts WHERE id = 1");
    tables.rows("parts", 0);
}

#[test]
fn keys_can_move_from_one_parent_to_the_next() {
    let tables = Tables::new(&[
        "CREATE TABLE parents (id INT UNIQUE, name TEXT)",
        "CREATE TABLE children (num INT, parent INT, FOREIGN KEY (parent) REFERENCES parents (id))",
        "INSERT INTO parents (id, name) VALUES (1, 'a'), (2, 'b')",
        "INSERT INTO children (num, parent) VALUES (1, 1), (2, 2)",
    ]);
    tables.refused("UPDATE parents SET id = id + 10");
    tables.run("INSERT INTO parents (id, name) VALUES (3, 'c')");
    tables.run("UPDATE children SET parent = parent + 1");
    tables.run("UPDATE parents SET id = 10 WHERE id = 1");
    tables.refused("UPDATE children SET parent = parent + 1");
    tables.refused("UPDATE parents SET id = 11 WHERE id = 3");
    tables.rows("children", 2);
}

#[test]
fn a_transaction_is_checked_with_its_own_changes() {
    let tables = Tables::new(&[
        "CREATE TABLE parents (id INT PRIMARY KEY)",
        "CREATE TABLE children (num INT, parent INT, FOREIGN KEY (parent) REFERENCES parents (id))",
        "INSERT INTO parents (id) VALUES (1), (2)",
        "INSERT INTO children (num, parent) VALUES (1, 1), (2, 2)",
        "BEGIN",
        "INSERT INTO parents (id) VALUES (3)",
        "INSERT INTO children (num, parent) VALUES (3, 3)",
        "SAVEPOINT before",
        "DELETE FROM children WHERE parent = 1",
        "DELETE FROM parents WHERE id = 1",
        "ROLLBACK TO SAVEPOINT before",
        "DELETE FROM children WHERE parent = 2",
        "DELETE FROM parents WHERE id = 2",
        "COMMIT",
    ]);
    tables.rows("parents", 2);
    tables.rows("children", 2);
    tables.run("BEGIN");
    tables.run("DELETE FROM children WHERE parent = 1");
    tables.run("DELETE FROM parents WHERE id = 1");
    tables.refused("INSERT INTO children (num, parent) VALUES (4, 1)");
    tables.run("ROLLBACK");
    tables.rows("parents", 2);
    tables.rows("children", 2);
    // Nothing of that transaction is left for the next one.
    tables.run("BEGIN");
    tables.run("DELETE FROM children WHERE parent = 3");
    tables.run("COMMIT");
    assert!(tables.0.inner.touched_foreign_keys.lock().is_empty());
    tables.rows("children", 1);
}

#[test]
fn a_cascade_reaches_every_table_or_none() {
    let tables = Tables::new(&[
        "CREATE TABLE a (id INT PRIMARY KEY)",
        "CREATE TABLE b (id INT PRIMARY KEY, a INT, FOREIGN KEY (a) REFERENCES a (id) ON DELETE CASCADE)",
        "CREATE TABLE c (id INT PRIMARY KEY, b INT, FOREIGN KEY (b) REFERENCES b (id) ON DELETE CASCADE)",
        "CREATE TABLE d (id INT PRIMARY KEY, c INT, FOREIGN KEY (c) REFERENCES c (id))",
        "INSERT INTO a (id) VALUES (1), (2)",
        "INSERT INTO b (id, a) VALUES (10, 1), (11, 1), (20, 2)",
        "INSERT INTO c (id, b) VALUES (100, 10), (110, 11), (200, 20)",
        "INSERT INTO d (id, c) VALUES (2000, 200)",
    ]);
    tables.refused("DELETE FROM a WHERE id = 2");
    tables.refused("DELETE FROM a");
    tables.run("BEGIN");
    tables.refused("DELETE FROM a WHERE id = 2");
    tables.run("ROLLBACK");
    for (table, rows) in [("a", 2), ("b", 3), ("c", 3), ("d", 1)] {
        tables.rows(table, rows);
    }
    tables.run("BEGIN");
    tables.run("DELETE FROM a WHERE id = 1");
    tables.run("DELETE FROM d");
    tables.run("DELETE FROM a WHERE id = 2");
    tables.run("COMMIT");
    for table in ["a", "b", "c", "d"] {
        tables.rows(table, 0);
    }
}

#[test]
fn an_older_row_without_a_parent_stops_no_other_change() {
    let tables = Tables::new(&[
        "CREATE TABLE parents (id INT PRIMARY KEY)",
        "CREATE TABLE children (num INT, parent INT, note TEXT, FOREIGN KEY (parent) REFERENCES parents (id))",
        "INSERT INTO parents (id) VALUES (1), (2)",
    ]);
    // A restore writes rows before their parents.
    let sql = "INSERT INTO children (num, parent, note) VALUES (1, 77, 'alone')";
    let reddb_rql::ast::QueryExpr::Insert(row) =
        reddb_rql::parser::parse(sql).expect("parse").query
    else {
        panic!("not an INSERT");
    };
    tables.0.import_dump_row(row, false).expect("import");
    let error = tables.0.check_imported_references().unwrap_err();
    assert!(error.to_string().contains("1 row(s)"), "{error}");
    tables.run("INSERT INTO children (num, parent, note) VALUES (2, 1, 'new')");
    tables.run("DELETE FROM parents WHERE id = 2");
    tables.run("UPDATE children SET note = 'still alone' WHERE num = 1");
    tables.refused("INSERT INTO children (num, parent, note) VALUES (3, 77, 'new')");
    let error = tables.0.check_imported_references().unwrap_err();
    assert!(error.to_string().contains("77"), "{error}");
    tables.run("INSERT INTO parents (id) VALUES (77)");
    tables.rows("children", 2);
}

/// The key of a `UNIQUE` gets its index with the first table that refers to it.
#[test]
fn a_referenced_unique_key_gets_an_index() {
    let directory = tempfile::tempdir().expect("directory");
    let options = RedDBOptions::persistent(directory.path().join("unique.rdb"));
    let indexes = |runtime: &RedDBRuntime| {
        let indexes = runtime.index_store_ref().list_indices("parents");
        let mut names: Vec<_> = indexes
            .into_iter()
            .map(|index| (index.columns.join(","), index.unique))
            .collect();
        names.retain(|(columns, _)| columns != "id");
        names.sort();
        names
    };
    {
        let tables = Tables(RedDBRuntime::with_options(options.clone()).expect("runtime"));
        tables.run("CREATE TABLE parents (id INT PRIMARY KEY, a INT, b INT, UNIQUE (a, b))");
        tables.run("INSERT INTO parents (id, a, b) VALUES (1, 1, 1), (2, 1, 2)");
        assert!(indexes(&tables.0).is_empty());
        for child in ["one", "two"] {
            tables.run(&format!("CREATE TABLE {child} (num INT, a INT, b INT, FOREIGN KEY (a, b) REFERENCES parents (a, b))"));
            assert_eq!(indexes(&tables.0), [("a,b".to_string(), false)], "{child}");
        }
        tables.run("INSERT INTO one (num, a, b) VALUES (1, 1, 2)");
        tables.refused("INSERT INTO one (num, a, b) VALUES (2, 2, 1)");
        // The constraint still answers for duplicates, as without the index.
        let error = tables
            .0
            .execute_query("INSERT INTO parents (id, a, b) VALUES (3, 1, 2)")
            .unwrap_err();
        assert!(!error.to_string().contains("__key_idx_"), "{error}");
        tables.0.checkpoint().expect("checkpoint");
    }
    let tables = Tables(RedDBRuntime::with_options(options).expect("open again"));
    assert_eq!(indexes(&tables.0), [("a,b".to_string(), false)]);
    tables.run("INSERT INTO two (num, a, b) VALUES (1, 1, 1)");
    tables.refused("INSERT INTO two (num, a, b) VALUES (2, 9, 9)");
    tables.refused("DELETE FROM parents WHERE id = 1");
}

/// The bulk protocol writes rows of columns without an SQL statement.
#[test]
fn a_bulk_load_needs_the_parents_too() {
    for num in ["INT", "INT PRIMARY KEY"] {
        let tables = Tables::new(&[
            "CREATE TABLE parents (id INT PRIMARY KEY)",
            &format!("CREATE TABLE children (num {num}, parent INT, FOREIGN KEY (parent) REFERENCES parents (id))"),
            "INSERT INTO parents (id) VALUES (1)",
        ]);
        let columns = Arc::new(vec!["num".to_string(), "parent".to_string()]);
        let load = |first: i64, parent: i64| {
            let rows = (first..first + 2)
                .map(|num| vec![Value::Integer(num), Value::Integer(parent)])
                .collect();
            tables.0.create_rows_batch_prevalidated_columnar(
                "children".into(),
                Arc::clone(&columns),
                rows,
            )
        };
        load(1, 1).expect("the parent is there");
        assert!(load(10, 5).is_err(), "{num}: rows without a parent");
        tables.rows("children", 2);
    }
}
