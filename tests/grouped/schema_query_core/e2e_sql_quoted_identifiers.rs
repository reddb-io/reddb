use crate::runtime_ext::RuntimeTestExt;
use reddb::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;

#[test]
fn sql_quoted_identifiers_persist_and_roundtrip_schema() {
    let directory = tempfile::tempdir().expect("directory");
    let options = RedDBOptions::persistent(directory.path().join("quotes.rdb"));
    let ddl;
    {
        let rt = RedDBRuntime::with_options(options.clone()).expect("runtime");
        rt.exec(r#"CREATE TABLE "select" ("key name" INT PRIMARY KEY, "a""b" TEXT, "CASE" INT, "body" JSON)"#);
        rt.execute_query_with_params(
            r#"INSERT INTO "select" ("key name", "a""b", "CASE", "body") VALUES ($1,$2,$3,$4)"#,
            &[
                Value::Integer(1),
                Value::text("a'\"b"),
                Value::Integer(7),
                Value::Json(br#"{"text":"unchanged","array":["one","two"]}"#.to_vec()),
            ],
        )
        .expect("parameters");
        let result =
            rt.exec(r#"SELECT "a""b" AS "output name", "CASE" FROM "select" WHERE "key name"=1"#);
        assert_eq!(
            result.result.records[0].get("output name"),
            Some(&Value::text("a'\"b"))
        );
        assert_eq!(
            result.result.records[0].get("CASE"),
            Some(&Value::Integer(7))
        );
        let updated = rt.exec(r#"UPDATE "select" SET "a""b"='replacement' WHERE "key name"=1"#);
        assert_eq!(
            updated.affected_rows, 1,
            "JSON column must not hide a table row"
        );
        let updated = rt.exec(r#"SELECT "a""b" FROM "select" WHERE "key name"=1"#);
        assert_eq!(
            updated.result.records[0].get("a\"b"),
            Some(&Value::text("replacement"))
        );
        let result = rt.exec(r#"SHOW CREATE TABLE "select""#);
        let Some(Value::Text(value)) = result.result.records[0].get("ddl") else {
            panic!("DDL")
        };
        ddl = value.to_string();
        assert!(ddl.contains(r#""a""b""#), "{ddl}");
    }
    let rt = RedDBRuntime::with_options(options).expect("reopen");
    let result = rt.exec(r#"SELECT "a""b" FROM "select" WHERE "key name"=1"#);
    assert_eq!(
        result.result.records[0].get("a\"b"),
        Some(&Value::text("replacement"))
    );
    let fresh = RedDBRuntime::in_memory().expect("fresh");
    for statement in ddl.split(';').map(str::trim).filter(|sql| !sql.is_empty()) {
        fresh.exec(statement);
    }
}

#[test]
fn sql_quoted_columns_do_not_share_cached_literal_plans() {
    let rt = RedDBRuntime::in_memory().expect("runtime");
    rt.exec("CREATE TABLE labels (first_label TEXT, second_label TEXT)");
    rt.exec("INSERT INTO labels (first_label,second_label) VALUES ('left','right')");
    for (sql, expected) in [
        ("SELECT first_label AS value FROM labels", "left"),
        (r#"SELECT "first_label" AS value FROM labels"#, "left"),
        (r#"SELECT "second_label" AS value FROM labels"#, "right"),
        (
            r#"SELECT 'first_label' AS value FROM labels"#,
            "first_label",
        ),
        (r#"SELECT "first_label" AS value FROM labels"#, "left"),
        (
            r#"SELECT "first_label" AS value FROM labels WHERE first_label='left'"#,
            "left",
        ),
    ] {
        let result = rt.exec(sql);
        assert_eq!(
            result.result.records[0].get("value"),
            Some(&Value::text(expected)),
            "{sql}: {:?}",
            result.result.records
        );
    }
}

#[test]
fn unfiltered_projection_keeps_retention_filtering() {
    let rt = RedDBRuntime::in_memory().expect("runtime");
    for sql in [
        "CREATE TABLE retention_items (id INT, ts TIMESTAMP)",
        "INSERT INTO retention_items (id,ts) VALUES (1,1)",
        "ALTER COLLECTION retention_items SET RETENTION 1 s",
    ] {
        rt.execute_query(sql).expect(sql);
    }
    let query = r#"SELECT "id" AS "visible id" FROM retention_items"#;
    assert!(rt.exec(query).result.records.is_empty());
    rt.exec("ALTER COLLECTION retention_items UNSET RETENTION");
    let result = rt.exec(query);
    assert_eq!(result.result.records.len(), 1);
    assert_eq!(
        result.result.records[0].get("visible id"),
        Some(&Value::Integer(1))
    );
    assert_eq!(result.result.columns, ["visible id"]);
    assert!(result.result.records[0].get("rid").is_some());
}

#[test]
fn signed_vector_insert_matches_parameter_and_exact_search() {
    let rt = RedDBRuntime::in_memory().expect("runtime");
    rt.exec("CREATE VECTOR signed_embeddings DIM 2 METRIC cosine");
    rt.exec("INSERT INTO signed_embeddings VECTOR (dense,content) VALUES ([-0.25,0.5],'literal')");
    rt.execute_query_with_params(
        "INSERT INTO signed_embeddings VECTOR (dense,content) VALUES ($1,$2)",
        &[Value::Vector(vec![-0.25, 0.5]), Value::text("parameter")],
    )
    .expect("signed parameter");
    let result = rt.exec("VECTOR SEARCH signed_embeddings SIMILAR TO [-0.25,0.5] LIMIT 2");
    assert_eq!(result.result.records.len(), 2);
    let mut contents = Vec::new();
    for row in &result.result.records {
        let Some(Value::Float(score)) = row.get("score") else {
            panic!("score")
        };
        assert!((score - 1.0).abs() < 1e-5);
        let Some(Value::Text(content)) = row.get("content") else {
            panic!("content")
        };
        contents.push(content.to_string());
    }
    contents.sort();
    assert_eq!(contents, ["literal", "parameter"]);
}

#[test]
fn quoted_identifier_metacharacters_do_not_execute_statements() {
    let rt = RedDBRuntime::in_memory().expect("runtime");
    rt.exec("CREATE TABLE protected_rows (id INT)");
    rt.exec("INSERT INTO protected_rows (id) VALUES (7)");
    rt.exec(r#"CREATE TABLE "users; DROP TABLE protected_rows" (id INT)"#);
    let result = rt.exec("SELECT id FROM protected_rows");
    assert_eq!(result.result.records.len(), 1);
    assert_eq!(result.result.records[0].get("id"), Some(&Value::Integer(7)));
}

#[test]
fn declared_table_key_value_columns_remain_updateable_rows() {
    let rt = RedDBRuntime::in_memory().expect("runtime");
    rt.exec(r#"CREATE TABLE table_pairs ("key" INT, "value" TEXT)"#);
    rt.exec(r#"INSERT INTO table_pairs ("key","value") VALUES (1,'before')"#);
    let result = rt.exec(r#"UPDATE table_pairs SET "value"='after' WHERE "key"=1"#);
    assert_eq!(result.affected_rows, 1);
    let result = rt.exec(r#"SELECT "value" FROM table_pairs WHERE "key"=1"#);
    assert_eq!(
        result.result.records[0].get("value"),
        Some(&Value::text("after"))
    );
}
