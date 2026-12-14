//! RETURNING clause end-to-end tests (T4 / PG gap item #1a).
//!
//! Covers INSERT Row, UPDATE, and DELETE. UPDATE returns the
//! post-image of the mutated row (matches PG).

use reddb::application::ExecuteQueryInput;
use reddb::RedDBRuntime;
use reddb_types::Value;

fn rt() -> RedDBRuntime {
    RedDBRuntime::in_memory().expect("in-memory runtime")
}

#[test]
fn returning_star_on_insert_returns_inserted_row() {
    let rt = rt();
    let q = &rt;
    let result = q
        .execute(ExecuteQueryInput {
            query: "INSERT INTO users (name, age) VALUES ('alice', 30) RETURNING *".into(),
        })
        .expect("insert returning * should succeed");

    assert_eq!(result.affected_rows, 1);
    assert_eq!(result.result.records.len(), 1);

    let rec = &result.result.records[0];
    let name = rec.get("name").expect("name column present");
    let age = rec.get("age").expect("age column present");
    assert!(
        matches!(name, Value::Text(s) if s.as_ref() == "alice"),
        "got {name:?}"
    );
    assert!(matches!(age, Value::Integer(30)), "got {age:?}");
    assert!(
        rec.get("rid").is_some(),
        "RETURNING * on INSERT should include rid"
    );
    assert!(
        result.result.columns.iter().any(|c| c == "rid"),
        "columns should list rid"
    );
}

#[test]
fn returning_column_list_projects_subset() {
    let rt = rt();
    let q = &rt;
    let result = q
        .execute(ExecuteQueryInput {
            query: "INSERT INTO users (name, age) VALUES ('bob', 25) RETURNING name".into(),
        })
        .expect("returning name should succeed");

    assert_eq!(result.result.columns, vec!["name".to_string()]);
    let rec = &result.result.records[0];
    assert!(matches!(rec.get("name"), Some(Value::Text(s)) if s.as_ref() == "bob"));
    assert!(
        rec.get("age").is_none(),
        "age must not leak when not in RETURNING list"
    );
}

#[test]
fn returning_surfaces_column_defaults() {
    let rt = rt();
    let q = &rt;
    q.execute(ExecuteQueryInput {
        query: "CREATE TABLE users (id INT, name TEXT DEFAULT = 'unknown', active BOOLEAN DEFAULT = true)".into(),
    })
    .expect("create users with defaults");

    let result = q
        .execute(ExecuteQueryInput {
            query: "INSERT INTO users (id) VALUES (1) RETURNING id, name, active".into(),
        })
        .expect("insert returning defaults");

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
    q.execute(ExecuteQueryInput {
        query: "INSERT INTO users (id, name) VALUES (1, 'a')".into(),
    })
    .expect("seed users");

    let err = q
        .execute(ExecuteQueryInput {
            query: "UPDATE users SET name = 'b' RETURNING UPPER(name)".into(),
        })
        .expect_err("RETURNING expression should be rejected");
    let msg = err.to_string();
    assert!(msg.contains("NOT_YET_SUPPORTED"), "{msg}");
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
        .expect("multi-row insert returning");

    assert_eq!(result.affected_rows, 3);
    assert_eq!(result.result.records.len(), 3);
}

#[test]
fn no_returning_leaves_result_empty() {
    let rt = rt();
    let q = &rt;
    let result = q
        .execute(ExecuteQueryInput {
            query: "INSERT INTO users (name, age) VALUES ('x', 99)".into(),
        })
        .expect("plain insert");
    assert_eq!(result.affected_rows, 1);
    assert!(
        result.result.records.is_empty(),
        "no RETURNING => no rows in result"
    );
}

#[test]
fn returning_star_on_update_returns_post_image() {
    let rt = rt();
    let q = &rt;
    q.execute(ExecuteQueryInput {
        query: "INSERT INTO users (name, age) VALUES ('u', 1)".into(),
    })
    .unwrap();

    let result = q
        .execute(ExecuteQueryInput {
            query: "UPDATE users SET age = 2 WHERE name = 'u' RETURNING *".into(),
        })
        .expect("UPDATE RETURNING *");

    assert_eq!(result.affected_rows, 1);
    assert_eq!(result.result.records.len(), 1);
    let rec = &result.result.records[0];
    assert!(
        matches!(rec.get("name"), Some(Value::Text(s)) if s.as_ref() == "u"),
        "name preserved in post-image"
    );
    assert!(
        matches!(rec.get("age"), Some(Value::Integer(2))),
        "age must be the POST-update value (2), got {:?}",
        rec.get("age")
    );
}

#[test]
fn returning_column_list_on_update_projects_subset() {
    let rt = rt();
    let q = &rt;
    q.execute(ExecuteQueryInput {
        query: "INSERT INTO users (name, age) VALUES ('v', 5)".into(),
    })
    .unwrap();

    let result = q
        .execute(ExecuteQueryInput {
            query: "UPDATE users SET age = 6 WHERE name = 'v' RETURNING age".into(),
        })
        .expect("UPDATE RETURNING age");

    assert_eq!(result.result.columns, vec!["age".to_string()]);
    let rec = &result.result.records[0];
    assert!(matches!(rec.get("age"), Some(Value::Integer(6))));
    assert!(
        rec.get("name").is_none(),
        "name must not leak when not in RETURNING list"
    );
}

#[test]
fn returning_on_update_survives_where_column_mutation() {
    // If the UPDATE mutates a column referenced in WHERE, the row is
    // still returned — PG semantics. This verifies we capture ids
    // before the mutation, not via a post-UPDATE SELECT that would
    // miss rows whose WHERE predicate no longer matches.
    let rt = rt();
    let q = &rt;
    q.execute(ExecuteQueryInput {
        query: "INSERT INTO users (name, age) VALUES ('w', 10)".into(),
    })
    .unwrap();

    let result = q
        .execute(ExecuteQueryInput {
            query: "UPDATE users SET age = 99 WHERE age = 10 RETURNING *".into(),
        })
        .expect("UPDATE RETURNING after WHERE column mutation");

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
    q.execute(ExecuteQueryInput {
        query: "INSERT INTO users (name, age) VALUES ('z', 0)".into(),
    })
    .unwrap();
    let result = q
        .execute(ExecuteQueryInput {
            query: "UPDATE users SET age = 1 WHERE name = 'z'".into(),
        })
        .expect("plain update");
    assert_eq!(result.affected_rows, 1);
    assert!(
        result.result.records.is_empty(),
        "no RETURNING => no rows in result"
    );
}

#[test]
fn returning_star_on_delete_returns_pre_image() {
    let rt = rt();
    let q = &rt;
    q.execute(ExecuteQueryInput {
        query: "INSERT INTO users (name, age) VALUES ('d1', 11), ('d2', 22)".into(),
    })
    .unwrap();

    let result = q
        .execute(ExecuteQueryInput {
            query: "DELETE FROM users WHERE age = 11 RETURNING *".into(),
        })
        .expect("DELETE RETURNING *");
    assert_eq!(result.affected_rows, 1);
    assert_eq!(result.result.records.len(), 1);
    let rec = &result.result.records[0];
    assert!(matches!(rec.get("name"), Some(Value::Text(s)) if s.as_ref() == "d1"));
    assert!(matches!(rec.get("age"), Some(Value::Integer(11))));

    // Row is actually gone — a follow-up SELECT must not return it.
    let after = q
        .execute(ExecuteQueryInput {
            query: "SELECT name FROM users".into(),
        })
        .unwrap();
    assert_eq!(after.result.records.len(), 1);
}

#[test]
fn returning_column_list_on_delete_projects_subset() {
    let rt = rt();
    let q = &rt;
    q.execute(ExecuteQueryInput {
        query: "INSERT INTO users (name, age) VALUES ('k', 9)".into(),
    })
    .unwrap();
    let result = q
        .execute(ExecuteQueryInput {
            query: "DELETE FROM users WHERE name = 'k' RETURNING name".into(),
        })
        .unwrap();
    assert_eq!(result.result.columns, vec!["name".to_string()]);
    let rec = &result.result.records[0];
    assert!(matches!(rec.get("name"), Some(Value::Text(s)) if s.as_ref() == "k"));
    assert!(
        rec.get("age").is_none(),
        "age must not leak when not in RETURNING list"
    );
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
        rt.execute_query(sql).expect("fixture");
    }
    set_current_auth_identity("writer".into(), Role::Write);
    let deleted = rt.execute_query_with_params(
        "DELETE FROM protected_rows WHERE id >= $1 RETURNING id, label",
        &[Value::Integer(1)],
    );
    clear_current_auth_identity();
    let deleted = deleted.expect("bound delete");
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

    rt.execute_query("ALTER TABLE protected_rows DISABLE ROW LEVEL SECURITY")
        .expect("disable row policies for verification");
    let remaining = rt
        .execute_query("SELECT id FROM protected_rows ORDER BY id")
        .expect("remaining rows");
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
