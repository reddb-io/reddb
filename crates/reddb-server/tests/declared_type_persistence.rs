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
    db.import_dump_row(row, false).expect("restored as it was");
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

#[test]
fn a_vector_column_accepts_a_written_list() {
    let db = RedDBRuntime::in_memory().expect("runtime");
    let run = |sql: &str| db.execute_query(sql);
    run("CREATE TABLE kb (id INT, e VECTOR(2))").expect("create");
    for (id, list) in [
        (1, "[0.5, -1.5]"),
        (2, "[1, 2]"),
        (3, "'[0.25, 3]'"),
        (4, "CAST('[4, 5]' AS VECTOR)"),
        (5, "[0.12345678901234567890, 0]"),
    ] {
        let sql = format!("INSERT INTO kb (id, e) VALUES ({id}, {list})");
        run(&sql).expect(&sql);
    }
    run("INSERT INTO kb (id, e) SELECT 6, [6, 7]").expect("select");
    run("UPDATE kb SET e = [8, 9] WHERE id = 2").expect("update");
    let rows = run("SELECT e FROM kb ORDER BY id").expect("rows");
    let found: Vec<_> = rows
        .result
        .records
        .iter()
        .map(|row| row.get("e").cloned().expect("e"))
        .collect();
    let expected = [
        [0.5, -1.5],
        [8.0, 9.0],
        [0.25, 3.0],
        [4.0, 5.0],
        [0.123_456_79, 0.0],
        [6.0, 7.0],
    ]
    .map(|vector| Value::Vector(vector.to_vec()));
    assert_eq!(found, expected);

    for wrong in [
        "[1, 2, 3]",
        "[1]",
        "[]",
        "[1, NULL]",
        "[1, 'x']",
        "'text'",
        "7",
    ] {
        for sql in [
            format!("INSERT INTO kb (id, e) VALUES (9, {wrong})"),
            format!("UPDATE kb SET e = {wrong} WHERE id = 1"),
        ] {
            assert!(run(&sql).is_err(), "{sql}");
        }
    }
    let rows = run("SELECT e FROM kb ORDER BY id").expect("rows");
    assert_eq!(rows.result.records.len(), 6);
    assert_eq!(rows.result.records[0].get("e"), Some(&expected[0]));

    for cast in ["CAST('[1,2,3]' AS VECTOR)", "CAST([1, 2, 3] AS VECTOR)"] {
        let rows = run(&format!("SELECT {cast} AS v")).expect(cast);
        let vector = Value::Vector(vec![1.0, 2.0, 3.0]);
        assert_eq!(rows.result.records[0].get("v"), Some(&vector), "{cast}");
    }
}

#[test]
fn a_json_column_accepts_a_written_list() {
    let db = RedDBRuntime::in_memory().expect("runtime");
    let run = |sql: &str| db.execute_query(sql);
    run("CREATE TABLE t (id INT, j JSON)").expect("create");
    let lists = [
        "[1, 2]",
        "[]",
        r#"[{"a": 1}, "x", null, true, [0.5, 9007199254740993]]"#,
    ];
    let read = |column: &str| {
        let rows = run(&format!("SELECT {column} FROM t")).expect("rows");
        rows.result.records[0].get(column).cloned().expect("value")
    };
    for list in lists {
        run("DELETE FROM t").expect("empty");
        run(&format!(
            "INSERT INTO t (id, j) VALUES (1, JSON_PARSE('{list}'))"
        ))
        .expect(list);
        let expected = read("j");
        assert!(matches!(expected, Value::Json(_)), "{list}: {expected:?}");
        for sql in [
            format!("UPDATE t SET j = {list}"),
            format!("INSERT INTO t (id, j) VALUES (1, {list})"),
            format!("INSERT INTO t (id, j) SELECT 1, {list}"),
        ] {
            if sql.starts_with("UPDATE") {
                run("UPDATE t SET j = NULL").expect("clear");
            } else {
                run("DELETE FROM t").expect("empty");
            }
            run(&sql).expect(&sql);
            assert_eq!(read("j"), expected, "{sql}");
        }
    }
    assert!(run("INSERT INTO t (id, j) VALUES (2, '[1, 2]')").is_err());
}
