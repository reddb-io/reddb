// Regression coverage for issue #551 — Documents: SQL JSON access.
//
// Each test maps to one bullet in the issue's `## Acceptance` list:
//   - `SELECT body.field FROM doc_collection WHERE body.field = ?` works.
//   - `json_extract(body, '$.path')` parses and evaluates.
//   - `CONTAINS` operator works for arrays in WHERE.
//   - Combined SELECT/WHERE case using `body.field` access.
//
// User stories: PRD #449 #11, #12, #13. The SQL surface is the
// dotted field-access form (`body.level`), the explicit
// `json_extract(body, '$.level')` form, and the array-membership
// `CONTAINS(body.tags, 'checkout')` form on a document collection.

use reddb::storage::query::UnifiedRecord;
use reddb::RedDBRuntime;
use reddb_types::Value;

fn runtime() -> RedDBRuntime {
    RedDBRuntime::in_memory().expect("runtime")
}

fn text_field<'a>(row: &'a UnifiedRecord, field: &str) -> &'a str {
    match row.get(field) {
        Some(Value::Text(value)) => value.as_ref(),
        other => panic!("expected text {field}, got {other:?} in {row:?}"),
    }
}

// Seed three documents with a known shape:
//   { "level": "info" | "warn", "tags": [...], "seq": <int> }
// Two of them carry the string "checkout" inside `tags` so the
// `CONTAINS` acceptance test can pick them out by array membership.
fn seed_documents(rt: &RedDBRuntime, collection: &str) {
    rt.execute_query(&format!("CREATE DOCUMENT {collection}"))
        .expect("CREATE DOCUMENT");
    let docs = [
        r#"{"level":"info","tags":["page_view","checkout"],"seq":1}"#,
        r#"{"level":"warn","tags":["page_view"],"seq":2}"#,
        r#"{"level":"info","tags":["checkout","logout"],"seq":3}"#,
    ];
    for d in docs {
        rt.execute_query(&format!("INSERT INTO {collection} DOCUMENT VALUES ({d})"))
            .expect("INSERT DOCUMENT");
    }
}

// Bullet 1: `SELECT body.field FROM doc_collection WHERE body.field = ?`.
// The projection materialises the JSON leaf and the WHERE clause filters
// down to matching rows.
#[test]
fn sql_select_body_field_with_where_returns_matching_rows() {
    let rt = runtime();
    seed_documents(&rt, "issue551_body_field");

    let page = rt
        .execute_query(
            "SELECT body.level FROM issue551_body_field \
             WHERE body.level = 'info'",
        )
        .expect("SELECT body.field WHERE body.field = ? should succeed");
    assert_eq!(
        page.result.records.len(),
        2,
        "WHERE body.level = 'info' should match two rows; got {:?}",
        page.result.records
    );
    for record in &page.result.records {
        assert_eq!(text_field(record, "body.level"), "info");
    }
}

#[test]
fn indexed_document_fields_filter_project_and_sort_with_or_without_body() {
    let rt = runtime();
    rt.execute_query("CREATE DOCUMENT doc_orders").unwrap();
    for doc in [
        r#"{"customer":{"name":"Zoe"},"items":[{"sku":"A","price":120}],"shipping":{"address":{"city":"Recife"}},"tags":["basic","premium"]}"#,
        r#"{"customer":{"name":"Ana"},"items":[{"sku":"B","price":150}],"shipping":{"address":{"city":"Natal"}},"tags":["premium"]}"#,
        r#"{"customer":{"name":"Bob"},"items":[{"sku":"C","price":100},{"sku":"D","price":250}],"tags":["premium"]}"#,
        r#"{"customer":{"name":"Cal"},"items":[{"sku":"E","price":200}],"tags":["basic"]}"#,
        r#"{"customer":{"name":"Dan"},"items":[],"tags":["premium"]}"#,
    ] {
        rt.execute_query(&format!("INSERT INTO doc_orders DOCUMENT VALUES ({doc})"))
            .unwrap();
    }
    for prefix in ["", "body."] {
        let sql = format!(
            "SELECT {prefix}customer.name, {prefix}items[0].sku, {prefix}shipping.address.city \
             FROM doc_orders \
             WHERE {prefix}items[0].price > 100 AND 'premium' = ANY({prefix}tags) \
             ORDER BY {prefix}customer.name"
        );
        let page = rt
            .execute_query(&sql)
            .unwrap_or_else(|err| panic!("{sql}: {err:?}"));
        let rows = &page.result.records;
        assert_eq!(rows.len(), 2, "{sql}: {rows:?}");
        for (row, name, sku, city) in [
            (&rows[0], "Ana", "B", "Natal"),
            (&rows[1], "Zoe", "A", "Recife"),
        ] {
            assert_eq!(text_field(row, &format!("{prefix}customer.name")), name);
            assert_eq!(text_field(row, &format!("{prefix}items[0].sku")), sku);
            assert_eq!(
                text_field(row, &format!("{prefix}shipping.address.city")),
                city
            );
        }
    }
    let page = rt
        .execute_query(
            "SELECT o.items[0].sku AS product FROM doc_orders AS o \
             WHERE o.body.items[0].price > 100 ORDER BY o.items[0].sku DESC",
        )
        .unwrap();
    let products: Vec<_> = page
        .result
        .records
        .iter()
        .map(|row| text_field(row, "product"))
        .collect();
    assert_eq!(products, ["E", "B", "A"]);
}

#[test]
fn document_any_projects_json_arrays_like_explicit_body_paths() {
    let rt = runtime();
    rt.execute_query("CREATE DOCUMENT orders").unwrap();
    for (n, tags) in [
        (1, r#"["premium"]"#),
        (2, r#"["premium-plus"]"#),
        (3, "[]"),
        (4, "[null]"),
    ] {
        rt.execute_query(&format!(
            r#"INSERT INTO orders DOCUMENT VALUES ({{"n":{n},"tags":{tags}}})"#
        ))
        .unwrap();
    }
    let rows = rt.execute_query(
        "SELECT n, 'premium' = ANY(tags) AS direct_hit, 'premium' = ANY(body.tags) AS body_hit \
         FROM orders ORDER BY n",
    ).unwrap().result.records;
    assert_eq!(rows.len(), 4);
    for (row, expected) in rows.iter().zip([
        Value::Boolean(true),
        Value::Boolean(false),
        Value::Boolean(false),
        Value::Null,
    ]) {
        assert_eq!(row.get("direct_hit"), Some(&expected));
        assert_eq!(row.get("body_hit"), Some(&expected));
    }
}

#[test]
fn document_sort_position_preserves_the_source_when_an_alias_shadows_it() {
    let rt = runtime();
    rt.execute_query("CREATE DOCUMENT orders").unwrap();
    for doc in [
        r#"{"x":1,"y":2,"info":{"n":1}}"#,
        r#"{"x":2,"y":1,"info":{"n":2}}"#,
    ] {
        rt.execute_query(&format!("INSERT INTO orders DOCUMENT VALUES ({doc})"))
            .unwrap();
    }
    for (order, value) in [("1", 1), ("x", 2)] {
        let rows = rt
            .execute_query(&format!(
                "SELECT x AS output_key, y AS x, info.n FROM orders ORDER BY {order} LIMIT 1"
            ))
            .unwrap()
            .result
            .records;
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].get("output_key"), Some(&Value::Integer(value)));
    }
}

#[test]
fn document_ordering_does_not_read_unrelated_literal_or_flat_fields() {
    let rt = runtime();
    rt.execute_query("CREATE DOCUMENT orders").unwrap();
    for doc in [
        r#"{"x":1,"y":10,"d.x":20,"name":"Zoe"}"#,
        r#"{"x":2,"y":20,"d.x":10,"name":"Ana"}"#,
    ] {
        rt.execute_query(&format!("INSERT INTO orders DOCUMENT VALUES ({doc})"))
            .unwrap();
    }
    for sql in [
        "SELECT x AS output_key, y AS x, body, body.kind AS item_kind FROM orders AS d ORDER BY 1 LIMIT 1",
        "SELECT x AS output_key, customer.name AS buyer FROM orders ORDER BY buyer, x LIMIT 1",
        "SELECT x AS output_key, customer.name AS buyer, body.kind AS item_kind FROM orders ORDER BY buyer, x LIMIT 1",
        "SELECT x AS output_key, customer.name AS buyer, name AS plain FROM orders ORDER BY buyer, x LIMIT 1",
    ] {
        let rows = rt.execute_query(sql).unwrap().result.records;
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].get("output_key"), Some(&Value::Integer(1)), "{sql}");
    }
}

#[test]
fn indexed_document_fields_support_nested_arrays_nulls_and_missing_values() {
    let rt = runtime();
    rt.execute_query("CREATE DOCUMENT doc_lots").unwrap();
    rt.execute_query(
        r#"INSERT INTO doc_lots DOCUMENT VALUES ({"items":[{"sku":null},{"lots":[{"code":"A\"1"}]}]})"#,
    ).unwrap();
    let rows = rt
        .execute_query(
            "SELECT items[1].lots[0].code AS batch, body.items[0].sku AS empty_sku, \
             items[5].sku AS missing_sku FROM doc_lots \
             WHERE items[0].sku IS NULL AND body.items[5].sku IS NULL",
        )
        .unwrap()
        .result
        .records;
    assert_eq!(rows.len(), 1);
    assert_eq!(text_field(&rows[0], "batch"), "A\"1");
    assert_eq!(rows[0].get("empty_sku"), Some(&Value::Null));
    assert_eq!(rows[0].get("missing_sku"), Some(&Value::Null));
}

#[test]
fn typed_sql_array_subscripts_remain_one_based() {
    let rows = runtime()
        .execute_query(
            "SELECT (ARRAY[7,8]::integer[])[0] AS zero_idx, \
             (ARRAY[7,8]::integer[])[1] AS first_item, \
             (ARRAY[7,8]::integer[])[2] AS second_item",
        )
        .unwrap()
        .result
        .records;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].get("zero_idx"), Some(&Value::Null));
    assert_eq!(rows[0].get("first_item"), Some(&Value::Integer(7)));
    assert_eq!(rows[0].get("second_item"), Some(&Value::Integer(8)));
}

// Bullet 2: `json_extract(body, '$.path')` parses and evaluates.
// This is the explicit alternative to dot-notation — it must work for
// both SELECT projection and WHERE filtering.
#[test]
fn sql_json_extract_in_select_projects_leaf_value() {
    let rt = runtime();
    seed_documents(&rt, "issue551_json_extract_select");

    let page = rt
        .execute_query(
            "SELECT json_extract(body, '$.level') FROM issue551_json_extract_select \
             WHERE level = 'warn'",
        )
        .expect("json_extract projection should succeed");
    assert_eq!(
        page.result.records.len(),
        1,
        "WHERE level = 'warn' should match one row; got {:?}",
        page.result.records
    );
    let record = &page.result.records[0];
    // An unaliased function projection is labeled with its source-text form
    // (#1370): `json_extract(body, '$.level')` lowers to the `JSON_EXTRACT`
    // builtin, so the output column reads `JSON_EXTRACT(body, '$.level')`.
    // The contract this test pins is that the function dispatched and the
    // path resolved — not the exact column header — so we look the value up
    // under the reconstructed label.
    let label = "JSON_EXTRACT(body, '$.level')";
    match record.get(label) {
        Some(Value::Text(value)) => {
            // JSON_EXTRACT returns the raw JSON encoding of the leaf,
            // so a string value comes back quoted. Both wrapped and
            // unwrapped forms count as "evaluated correctly" — what
            // the contract pins is that the function name dispatched
            // and the path resolved.
            let raw = value.as_ref();
            assert!(
                raw == "\"warn\"" || raw == "warn",
                "expected warn (raw or quoted), got {raw:?}"
            );
        }
        other => panic!("expected text json_extract result, got {other:?} in {record:?}"),
    }
}

#[test]
fn sql_json_extract_in_where_filters_rows() {
    let rt = runtime();
    seed_documents(&rt, "issue551_json_extract_where");

    let page = rt
        .execute_query(
            "SELECT seq FROM issue551_json_extract_where \
             WHERE json_extract(body, '$.level') = '\"info\"'",
        )
        .expect("json_extract in WHERE should succeed");
    assert_eq!(
        page.result.records.len(),
        2,
        "json_extract WHERE should match the two info rows; got {:?}",
        page.result.records
    );
}

// Bullet 3: `body.tags CONTAINS 'checkout'` operator form. PRD user
// story #13 calls this surface out explicitly — array membership as
// an infix WHERE predicate on a document body's tag array. The
// probabilistic SQL-read form (`CONTAINS(element)` against a
// `FILTER` collection, slice #554) is a sibling surface, not the
// document path.
#[test]
fn sql_contains_operator_filters_document_arrays() {
    let rt = runtime();
    seed_documents(&rt, "issue551_contains_op");

    let page = rt
        .execute_query(
            "SELECT seq FROM issue551_contains_op \
             WHERE body.tags CONTAINS 'checkout'",
        )
        .expect("body.tags CONTAINS 'checkout' should succeed");
    assert_eq!(
        page.result.records.len(),
        2,
        "infix CONTAINS should match the two rows whose tags include checkout; got {:?}",
        page.result.records
    );
}

// Bullet 4: combined SELECT/WHERE case. Project `body.level` and
// filter on `body.tags CONTAINS 'checkout'` in the same statement so
// the dotted projection and the array-membership filter cooperate.
#[test]
fn sql_combined_select_body_field_with_contains_where() {
    let rt = runtime();
    seed_documents(&rt, "issue551_combined");

    let page = rt
        .execute_query(
            "SELECT body.level, seq FROM issue551_combined \
             WHERE body.tags CONTAINS 'checkout' ORDER BY seq",
        )
        .expect("combined dotted projection + CONTAINS filter should succeed");
    assert_eq!(
        page.result.records.len(),
        2,
        "combined query should match the two checkout rows; got {:?}",
        page.result.records
    );
    let seqs: Vec<i64> = page
        .result
        .records
        .iter()
        .map(|record| match record.get("seq") {
            Some(Value::Integer(n)) => *n,
            Some(Value::Float(n)) => *n as i64,
            Some(Value::UnsignedInteger(n)) => *n as i64,
            other => panic!("expected numeric seq, got {other:?}"),
        })
        .collect();
    assert_eq!(seqs, vec![1, 3]);
    for record in &page.result.records {
        assert_eq!(text_field(record, "body.level"), "info");
    }
}
