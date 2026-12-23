use reddb_server::{RedDBOptions, RedDBRuntime, StorageDeployPreset};
use reddb_types::Value;

#[test]
fn declared_columns_round_trip_with_native_values_after_insert_and_update() {
    let directory = tempfile::tempdir().expect("temporary database");
    let path = directory.path().join("declared.rdb");
    let open = || {
        let options = RedDBOptions::persistent(&path)
            .with_storage_profile(StorageDeployPreset::PrimaryReplicaDev.selection())
            .expect("paged profile");
        RedDBRuntime::with_options(options).expect("open database")
    };
    {
        let db = open();
        db.execute_query("CREATE TABLE assets (id INTEGER PRIMARY KEY, token UUID UNIQUE, mac MACADDR, amount DECIMAL_TEXT, link ROWREF)")
            .expect("create table");
        db.execute_query("INSERT INTO assets (id, token, mac, amount, link) VALUES (1, '00112233-4455-6677-8899-aabbccddeeff', '01:23:45:67:89:ab', '9007199254740993.0100', 'row:other:42')")
            .expect("insert typed literals");
        db.execute_query_with_params(
            "UPDATE assets SET mac = $1 WHERE id = 1",
            &[Value::text("de:ad:be:ef:00:42")],
        )
        .expect("update with a text parameter");
        assert!(db
            .execute_query("UPDATE assets SET token = 'invalid' WHERE id = 1")
            .is_err());
        db.checkpoint().expect("persist the row and indexes");
    }
    let db = open();
    for predicate in [
        "token = '00112233-4455-6677-8899-aabbccddeeff'",
        "mac = 'DE:AD:BE:EF:00:42'",
        "link = 'row:other:42'",
    ] {
        let sql = format!("SELECT id FROM assets WHERE {predicate}");
        let found = db
            .execute_query(&sql)
            .expect("text literal lookup")
            .result
            .records;
        assert_eq!(found.len(), 1, "{predicate}");
    }
    let rows = db
        .execute_query("SELECT token, mac, amount, link FROM assets WHERE id = 1")
        .expect("read after reopen")
        .result
        .records;
    assert_eq!(rows.len(), 1);
    let row = &rows[0];
    assert_eq!(
        row.get("token"),
        Some(&Value::Uuid(
            0x00112233445566778899aabbccddeeff_u128.to_be_bytes()
        ))
    );
    assert_eq!(
        row.get("mac"),
        Some(&Value::MacAddr([0xde, 0xad, 0xbe, 0xef, 0, 0x42]))
    );
    assert_eq!(
        row.get("amount"),
        Some(&Value::DecimalText("9007199254740993.0100".into()))
    );
    assert_eq!(row.get("link"), Some(&Value::RowRef("other".into(), 42)));
    assert!(db
        .execute_query(
            "INSERT INTO assets (id, token) VALUES (2, '00112233445566778899AABBCCDDEEFF')"
        )
        .is_err());
}

#[test]
fn a_vector_column_refuses_another_length_also_after_a_restart() {
    let directory = tempfile::tempdir().expect("temporary database");
    let path = directory.path().join("vectors.rdb");
    let open = || RedDBRuntime::with_options(RedDBOptions::persistent(&path)).expect("open");
    let vector = |length: usize| Value::Vector(vec![0.5; length]);
    let check = |db: &RedDBRuntime| {
        for (column, expected) in [("e", 2), ("later", 3)] {
            for sql in [
                format!("INSERT INTO kb (id, {column}) VALUES (2, $1)"),
                format!("UPDATE kb SET {column} = $1 WHERE id = 1"),
            ] {
                let error = db
                    .execute_query_with_params(&sql, &[vector(4)])
                    .expect_err(&sql)
                    .to_string();
                assert!(
                    error.contains(&format!(
                        "'{column}' in collection 'kb' is VECTOR({expected}), but the vector has 4 values"
                    )),
                    "{sql}: {error}"
                );
            }
        }
        let rows = db
            .execute_query("SELECT e, later, free FROM kb")
            .expect("rows")
            .result
            .records;
        assert_eq!(rows.len(), 1, "a refused INSERT stores nothing");
        assert_eq!(rows[0].get("e"), Some(&vector(2)));
        assert_eq!(rows[0].get("later"), Some(&vector(3)));
        assert_eq!(rows[0].get("free"), Some(&vector(5)));
    };
    {
        let db = open();
        for sql in [
            "CREATE TABLE kb (id INT, e VECTOR(2), free VECTOR)",
            "ALTER TABLE kb ADD COLUMN later VECTOR(3)",
        ] {
            db.execute_query(sql).expect(sql);
        }
        db.execute_query_with_params(
            "INSERT INTO kb (id, e, later, free) VALUES (1, $1, $2, $3)",
            &[vector(2), vector(3), vector(5)],
        )
        .expect("the declared lengths");
        check(&db);
        db.checkpoint().expect("checkpoint");
    }
    check(&open());
}

/// Older versions stored vectors of every length in a `VECTOR(n)` column. A
/// restore must not lose those rows, and they can still change.
#[test]
fn a_restore_keeps_a_vector_of_another_length() {
    let db = RedDBRuntime::in_memory().expect("open");
    db.execute_query("CREATE TABLE kb (id INT, note TEXT, e VECTOR(2))")
        .expect("table");
    let old = Value::Vector(vec![0.5; 3]);
    let sql = "INSERT INTO kb (id, note, e) VALUES (1, 'old', NULL)";
    let reddb_rql::ast::QueryExpr::Insert(mut row) =
        reddb_rql::parser::parse(sql).expect("insert").query
    else {
        panic!("not an insert");
    };
    row.value_exprs = Vec::new();
    row.values = vec![vec![Value::Integer(1), Value::text("old"), old.clone()]];
    db.import_dump_row(row).expect("restored as it was");
    db.execute_query("UPDATE kb SET note = 'new' WHERE id = 1")
        .expect("another column");
    let rows = db.execute_query("SELECT note, e FROM kb").expect("rows");
    let row = &rows.result.records[0];
    assert_eq!(row.get("note"), Some(&Value::text("new")));
    assert_eq!(row.get("e"), Some(&old));
    // Only the restore may do this.
    db.execute_query_with_params("INSERT INTO kb (id, e) VALUES (2, $1)", &[old])
        .expect_err("a new row");
}
