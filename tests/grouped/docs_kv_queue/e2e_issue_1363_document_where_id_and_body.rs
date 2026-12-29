use reddb::storage::query::unified::UnifiedRecord;
use reddb::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;

fn runtime() -> RedDBRuntime {
    RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime should open in-memory")
}

fn exec(rt: &RedDBRuntime, sql: &str) -> reddb::runtime::RuntimeQueryResult {
    rt.execute_query(sql)
        .unwrap_or_else(|err| panic!("{sql}: {err:?}"))
}

fn u64_field(record: &UnifiedRecord, field: &str) -> u64 {
    match record.get(field) {
        Some(Value::UnsignedInteger(value)) => *value,
        Some(Value::Integer(value)) => u64::try_from(*value).expect("i64 should fit u64"),
        other => panic!("expected {field} integer field, got {other:?} in {record:?}"),
    }
}

fn int_field(record: &UnifiedRecord, field: &str) -> i64 {
    match record.get(field) {
        Some(Value::Integer(value)) => *value,
        Some(Value::UnsignedInteger(value)) => i64::try_from(*value).expect("u64 should fit i64"),
        other => panic!("expected {field} integer field, got {other:?} in {record:?}"),
    }
}

fn text_field(record: &UnifiedRecord, field: &str) -> String {
    match record.get(field) {
        Some(Value::Text(value)) => value.as_ref().to_string(),
        other => panic!("expected {field} text field, got {other:?} in {record:?}"),
    }
}

fn seed(rt: &RedDBRuntime, collection: &str) -> u64 {
    exec(&rt, &format!("CREATE DOCUMENT {collection}"));
    for body in [
        r#"{"category":"active","name":"alpha","score":10}"#,
        r#"{"category":"inactive","name":"beta","score":100}"#,
    ] {
        exec(
            &rt,
            &format!("INSERT INTO {collection} DOCUMENT VALUES ({body})"),
        );
    }
    let page = exec(
        &rt,
        &format!("SELECT rid FROM {collection} WHERE name = 'alpha'"),
    );
    assert_eq!(page.result.records.len(), 1, "alpha should exist once");
    u64_field(&page.result.records[0], "rid")
}

#[test]
fn update_documents_where_id_matches_by_logical_id() {
    let rt = runtime();
    let alpha_id = seed(&rt, "issue1363_update_id");

    let updated = exec(
        &rt,
        &format!(
            "UPDATE issue1363_update_id SET score += 5 \
             WHERE id = {alpha_id} RETURNING name, score"
        ),
    );
    assert_eq!(
        updated.affected_rows, 1,
        "WHERE id = <alpha> should match exactly the alpha document"
    );
    let returned = &updated.result.records[0];
    assert_eq!(text_field(returned, "name"), "alpha");
    assert_eq!(int_field(returned, "score"), 15);

    let beta = exec(
        &rt,
        "SELECT score FROM issue1363_update_id WHERE name = 'beta'",
    );
    assert_eq!(int_field(&beta.result.records[0], "score"), 100);
}

#[test]
fn update_documents_where_body_field_matches() {
    let rt = runtime();
    seed(&rt, "issue1363_update_body");

    let updated = exec(
        &rt,
        "UPDATE issue1363_update_body SET score += 1 \
         WHERE body.category = 'active' RETURNING name, score",
    );
    assert_eq!(
        updated.affected_rows, 1,
        "WHERE body.category should match the active document"
    );
    assert_eq!(text_field(&updated.result.records[0], "name"), "alpha");
    assert_eq!(int_field(&updated.result.records[0], "score"), 11);
}

#[test]
fn select_documents_filters_by_id_and_body_field() {
    let rt = runtime();
    let alpha_id = seed(&rt, "issue1363_select");

    let by_id = exec(
        &rt,
        &format!("SELECT name FROM issue1363_select WHERE id = {alpha_id}"),
    );
    assert_eq!(by_id.result.records.len(), 1, "id select should match one");
    assert_eq!(text_field(&by_id.result.records[0], "name"), "alpha");

    let by_body = exec(
        &rt,
        "SELECT name FROM issue1363_select WHERE body.category = 'inactive'",
    );
    assert_eq!(
        by_body.result.records.len(),
        1,
        "body-field select should match one"
    );
    assert_eq!(text_field(&by_body.result.records[0], "name"), "beta");
}

#[test]
fn delete_documents_filters_by_id() {
    let rt = runtime();
    let alpha_id = seed(&rt, "issue1363_delete_id");

    let deleted = exec(
        &rt,
        &format!("DELETE FROM issue1363_delete_id WHERE id = {alpha_id}"),
    );
    assert_eq!(deleted.affected_rows, 1, "id delete should remove one");

    let remaining = exec(&rt, "SELECT name FROM issue1363_delete_id");
    assert_eq!(remaining.result.records.len(), 1);
    assert_eq!(text_field(&remaining.result.records[0], "name"), "beta");
}

#[test]
fn delete_documents_filters_by_body_field() {
    let rt = runtime();
    seed(&rt, "issue1363_delete_body");

    let deleted = exec(
        &rt,
        "DELETE FROM issue1363_delete_body WHERE body.category = 'active'",
    );
    assert_eq!(deleted.affected_rows, 1, "body delete should remove one");

    let remaining = exec(&rt, "SELECT name FROM issue1363_delete_body");
    assert_eq!(remaining.result.records.len(), 1);
    assert_eq!(text_field(&remaining.result.records[0], "name"), "beta");
}

#[test]
fn no_match_reports_zero_not_error() {
    let rt = runtime();
    seed(&rt, "issue1363_nomatch");

    let update = exec(
        &rt,
        "UPDATE issue1363_nomatch SET score += 1 WHERE id = 99999999",
    );
    assert_eq!(update.affected_rows, 0, "no id match → zero, not error");

    let delete = exec(
        &rt,
        "DELETE FROM issue1363_nomatch WHERE body.category = 'missing'",
    );
    assert_eq!(delete.affected_rows, 0, "no body match → zero, not error");

    let select = exec(
        &rt,
        "SELECT name FROM issue1363_nomatch WHERE id = 99999999",
    );
    assert_eq!(select.result.records.len(), 0, "no id match → no rows");

    let all = exec(&rt, "SELECT name FROM issue1363_nomatch");
    assert_eq!(all.result.records.len(), 2);
}

#[test]
fn body_id_field_wins_over_logical_id_alias() {
    let rt = runtime();
    exec(&rt, "CREATE DOCUMENT issue1363_own_id");
    exec(
        &rt,
        r#"INSERT INTO issue1363_own_id DOCUMENT VALUES ({"id":7,"name":"seven"})"#,
    );
    exec(
        &rt,
        r#"INSERT INTO issue1363_own_id DOCUMENT VALUES ({"id":8,"name":"eight"})"#,
    );

    let page = exec(&rt, "SELECT name FROM issue1363_own_id WHERE id = 7");
    assert_eq!(
        page.result.records.len(),
        1,
        "the body-promoted id field must win over the logical-id alias"
    );
    assert_eq!(text_field(&page.result.records[0], "name"), "seven");
}
