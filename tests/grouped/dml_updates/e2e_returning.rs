use crate::runtime_ext::{rt, RuntimeTestExt};
use reddb::application::ExecuteQueryInput;
use reddb_types::Value;

#[test]
fn returning_star_on_insert_returns_inserted_row() {
    let rt = rt();
    let q = &rt;
    let result = q.exec("INSERT INTO users (name, age) VALUES ('alice', 30) RETURNING *");

    assert_eq!(result.affected_rows, 1);
    assert_eq!(result.result.records.len(), 1);

    let rec = &result.result.records[0];
    let name = rec.get("name").expect("");
    let age = rec.get("age").expect("");
    assert!(matches!(name, Value::Text(s) if s.as_ref() == "alice"));
    assert!(matches!(age, Value::Integer(30)));
    assert!(rec.get("rid").is_some());
    assert!(result.result.columns.iter().any(|c| c == "rid"));
}

#[test]
fn returning_column_list_projects_subset() {
    let rt = rt();
    let q = &rt;
    let result = q.exec("INSERT INTO users (name, age) VALUES ('bob', 25) RETURNING name");

    assert_eq!(result.result.columns, vec!["name".to_string()]);
    let rec = &result.result.records[0];
    assert!(matches!(rec.get("name"), Some(Value::Text(s)) if s.as_ref() == "bob"));
    assert!(rec.get("age").is_none());
}

#[test]
fn returning_surfaces_column_defaults() {
    let rt = rt();
    let q = &rt;
    q.exec(
        "CREATE TABLE users (id INT, name TEXT DEFAULT = 'unknown', active BOOLEAN DEFAULT = true)",
    );

    let result = q.exec("INSERT INTO users (id) VALUES (1) RETURNING id, name, active");

    assert_eq!(result.affected_rows, 1);
    assert_eq!(
        result.result.columns,
        vec!["id".to_string(), "name".to_string(), "active".to_string()]
    );
    let rec = &result.result.records[0];
    assert!(matches!(rec.get("id"), Some(Value::Integer(1))));
    assert!(matches!(rec.get("name"), Some(Value::Text(s)) if s.as_ref() == "unknown"));
    assert!(matches!(rec.get("active"), Some(Value::Boolean(true))));
}

#[test]
fn returning_expression_reports_not_yet_supported() {
    let rt = rt();
    let q = &rt;
    q.exec("INSERT INTO users (id, name) VALUES (1, 'a')");

    let err = q.exec_err("UPDATE users SET name = 'b' RETURNING UPPER(name)");
    let msg = err.to_string();
    assert!(msg.contains("NOT_YET_SUPPORTED"));
}

#[test]
fn returning_multi_row_insert_returns_all_rows() {
    let rt = rt();
    let q = &rt;
    let result = q
        .execute(ExecuteQueryInput {
            query: "INSERT INTO users (name, age) VALUES ('a', 1), ('b', 2), ('c', 3) RETURNING *"
                .into(),
        })
        .expect("");

    assert_eq!(result.affected_rows, 3);
    assert_eq!(result.result.records.len(), 3);
}

#[test]
fn no_returning_leaves_result_empty() {
    let rt = rt();
    let q = &rt;
    let result = q.exec("INSERT INTO users (name, age) VALUES ('x', 99)");
    assert_eq!(result.affected_rows, 1);
    assert!(result.result.records.is_empty());
}

#[test]
fn returning_star_on_update_returns_post_image() {
    let rt = rt();
    let q = &rt;
    q.exec("INSERT INTO users (name, age) VALUES ('u', 1)");

    let result = q.exec("UPDATE users SET age = 2 WHERE name = 'u' RETURNING *");

    assert_eq!(result.affected_rows, 1);
    assert_eq!(result.result.records.len(), 1);
    let rec = &result.result.records[0];
    assert!(matches!(rec.get("name"), Some(Value::Text(s)) if s.as_ref() == "u"));
    assert!(matches!(rec.get("age"), Some(Value::Integer(2))));
}

#[test]
fn returning_column_list_on_update_projects_subset() {
    let rt = rt();
    let q = &rt;
    q.exec("INSERT INTO users (name, age) VALUES ('v', 5)");

    let result = q.exec("UPDATE users SET age = 6 WHERE name = 'v' RETURNING age");

    assert_eq!(result.result.columns, vec!["age".to_string()]);
    let rec = &result.result.records[0];
    assert!(matches!(rec.get("age"), Some(Value::Integer(6))));
    assert!(rec.get("name").is_none());
}

#[test]
fn returning_on_update_survives_where_column_mutation() {
    let rt = rt();
    let q = &rt;
    q.exec("INSERT INTO users (name, age) VALUES ('w', 10)");

    let result = q.exec("UPDATE users SET age = 99 WHERE age = 10 RETURNING *");

    assert_eq!(result.affected_rows, 1);
    assert_eq!(result.result.records.len(), 1);
    assert!(matches!(
        result.result.records[0].get("age"),
        Some(Value::Integer(99))
    ));
}

#[test]
fn update_without_returning_leaves_result_empty() {
    let rt = rt();
    let q = &rt;
    q.exec("INSERT INTO users (name, age) VALUES ('z', 0)");
    let result = q.exec("UPDATE users SET age = 1 WHERE name = 'z'");
    assert_eq!(result.affected_rows, 1);
    assert!(result.result.records.is_empty());
}

#[test]
fn returning_star_on_delete_returns_pre_image() {
    let rt = rt();
    let q = &rt;
    q.exec("INSERT INTO users (name, age) VALUES ('d1', 11), ('d2', 22)");

    let result = q.exec("DELETE FROM users WHERE age = 11 RETURNING *");
    assert_eq!(result.affected_rows, 1);
    assert_eq!(result.result.records.len(), 1);
    let rec = &result.result.records[0];
    assert!(matches!(rec.get("name"), Some(Value::Text(s)) if s.as_ref() == "d1"));
    assert!(matches!(rec.get("age"), Some(Value::Integer(11))));
    let after = q.exec("SELECT name FROM users");
    assert_eq!(after.result.records.len(), 1);
}

#[test]
fn returning_column_list_on_delete_projects_subset() {
    let rt = rt();
    let q = &rt;
    q.exec("INSERT INTO users (name, age) VALUES ('k', 9)");
    let result = q.exec("DELETE FROM users WHERE name = 'k' RETURNING name");
    assert_eq!(result.result.columns, vec!["name".to_string()]);
    let rec = &result.result.records[0];
    assert!(matches!(rec.get("name"), Some(Value::Text(s)) if s.as_ref() == "k"));
    assert!(rec.get("age").is_none());
}

#[test]
fn bound_delete_returning_respects_read_and_delete_policies() {
    use reddb::auth::Role;
    use reddb::runtime::mvcc::{clear_current_auth_identity, set_current_auth_identity};

    let rt = rt();
    for sql in [
        "CREATE TABLE protected_rows (id INTEGER PRIMARY KEY, label TEXT)",
        "INSERT INTO protected_rows (id,label) VALUES (1,'visible'),(2,'hidden'),(3,'retained')",
        "CREATE POLICY readable ON protected_rows FOR SELECT USING (id != 2)",
        "CREATE POLICY deletable ON protected_rows FOR DELETE USING (id != 3)",
        "ALTER TABLE protected_rows ENABLE ROW LEVEL SECURITY",
    ] {
        rt.exec(sql);
    }
    set_current_auth_identity("writer".into(), Role::Write);
    let deleted = rt.execute_query_with_params(
        "DELETE FROM protected_rows WHERE id >= $1 RETURNING id, label",
        &[Value::Integer(1)],
    );
    clear_current_auth_identity();
    let deleted = deleted.expect("");
    assert_eq!(deleted.affected_rows, 1);
    assert_eq!(deleted.result.records.len(), 1);
    assert_eq!(
        deleted.result.records[0].get("id"),
        Some(&Value::Integer(1))
    );
    assert_eq!(
        deleted.result.records[0].get("label"),
        Some(&Value::text("visible"))
    );

    rt.exec("ALTER TABLE protected_rows DISABLE ROW LEVEL SECURITY");
    let remaining = rt.exec("SELECT id FROM protected_rows ORDER BY id");
    assert_eq!(remaining.result.records.len(), 2);
    assert_eq!(
        remaining.result.records[0].get("id"),
        Some(&Value::Integer(2))
    );
    assert_eq!(
        remaining.result.records[1].get("id"),
        Some(&Value::Integer(3))
    );
}
