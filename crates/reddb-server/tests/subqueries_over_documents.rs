//! A subquery over documents, or for each document, gives the same answer as over
//! a table with the same rows (B-857).

use reddb_server::{RedDBOptions, RedDBRuntime};

/// `id`, `name`, `shop` and `price` of each item. A document has no field for NULL.
const ITEMS: [(i64, &str, Option<&str>, Option<i64>); 6] = [
    (1, "ant", Some("a"), Some(1)),
    (2, "bee", Some("a"), Some(9)),
    (3, "cat", Some("b"), Some(4)),
    (4, "dog", Some("e"), Some(5)),
    (5, "eel", None, Some(6)),
    (6, "fox", Some("c"), None),
];

/// `{i}` are the items, `{v}` a view that lists their fields and `{g}` one that
/// groups them.
const SELECTS: &[&str] = &[
    "SELECT o.id AS got FROM {i} o WHERE EXISTS (SELECT 1 FROM shops s WHERE s.code = o.shop)",
    "SELECT o.id AS got FROM {i} o WHERE NOT EXISTS (SELECT 1 FROM shops s WHERE s.code = o.shop)",
    "SELECT o.id AS got FROM {i} o WHERE EXISTS (SELECT 1 FROM shops s WHERE s.code = o.shop AND s.low < o.price)",
    "SELECT o.id AS got FROM {i} o WHERE o.price > 1 AND EXISTS (SELECT 1 FROM shops s WHERE s.code = o.shop)",
    "SELECT o.id AS got FROM {i} o WHERE EXISTS (SELECT 1 FROM shops s WHERE s.code = shop)",
    "SELECT o.id AS got FROM {i} o WHERE EXISTS (SELECT 1 FROM {i} d WHERE d.shop = o.shop AND d.id <> o.id)",
    "SELECT o.id AS got FROM {i} o WHERE NOT EXISTS (SELECT 1 FROM {v} d WHERE d.shop = o.shop AND d.price > o.price)",
    "SELECT o.id AS got FROM {i} o WHERE EXISTS (SELECT 1 FROM {g} g WHERE g.shop = o.shop AND g.top > o.price)",
    "SELECT o.id AS got FROM {v} o WHERE EXISTS (SELECT 1 FROM shops s WHERE s.code = o.shop)",
    "SELECT s.code AS got FROM shops s WHERE EXISTS (SELECT 1 FROM {i} d WHERE d.shop = s.code)",
    "SELECT o.shop AS got FROM {g} o WHERE EXISTS (SELECT 1 FROM shops s WHERE s.code = o.shop)",
    "SELECT o.shop AS got FROM {g} o WHERE NOT EXISTS (SELECT 1 FROM {i} d WHERE d.shop = o.shop)",
    "SELECT o.shop AS got FROM {g} o WHERE EXISTS (SELECT 1 FROM {i} d WHERE d.shop <> o.shop AND d.price > 5)",
    "SELECT s.code AS got FROM shops s WHERE NOT EXISTS (SELECT 1 FROM {i} d WHERE d.shop = s.code AND d.price > s.low)",
    "SELECT s.code AS got FROM shops s WHERE EXISTS (SELECT 1 FROM {v} d WHERE d.shop = s.code AND d.price IS NULL)",
    "SELECT s.code AS got FROM shops s WHERE NOT EXISTS (SELECT 1 FROM {g} g WHERE g.shop = s.code)",
    "SELECT s.low AS got FROM shops s GROUP BY s.low HAVING EXISTS (SELECT 1 FROM {i} d WHERE d.price = s.low)",
    "SELECT s.code AS code, (SELECT MAX(d.price) FROM {i} d WHERE d.shop = s.code) AS got FROM shops s WHERE s.code IS NOT NULL",
    "SELECT s.code AS code, (SELECT COUNT(*) FROM {v} d WHERE d.shop = s.code) AS got FROM shops s",
    "SELECT s.code AS code, (SELECT g.top FROM {g} g WHERE g.shop = s.code) AS got FROM shops s",
    "SELECT o.id AS id, (SELECT s.low FROM shops s WHERE s.code = o.shop) AS got FROM {i} o",
    "SELECT o.id AS id, (SELECT g.top FROM {g} g WHERE g.shop = o.shop) AS got FROM {i} o",
];

const DELETES: &[&str] = &[
    "DELETE FROM {i} WHERE EXISTS (SELECT 1 FROM shops s WHERE s.code = {i}.shop)",
    "DELETE FROM {i} WHERE NOT EXISTS (SELECT 1 FROM shops s WHERE s.code = {i}.shop)",
    "DELETE FROM {i} WHERE EXISTS (SELECT 1 FROM shops s WHERE s.code = {i}.shop AND s.low < {i}.price)",
    "DELETE FROM {i} WHERE NOT EXISTS (SELECT 1 FROM {g} g WHERE g.shop = {i}.shop AND g.top > {i}.price)",
    "DELETE FROM shops WHERE EXISTS (SELECT 1 FROM {i} d WHERE d.shop = shops.code)",
    "DELETE FROM shops WHERE NOT EXISTS (SELECT 1 FROM {i} d WHERE d.shop = shops.code)",
    "DELETE FROM shops WHERE NOT EXISTS (SELECT 1 FROM {v} d WHERE d.shop = shops.code AND d.price > shops.low)",
    "DELETE FROM shops WHERE EXISTS (SELECT 1 FROM {g} g WHERE g.shop = shops.code)",
];

fn run(runtime: &RedDBRuntime, sql: &str) {
    if let Err(error) = runtime.execute_query(sql) {
        panic!("{sql}: {error}");
    }
}

fn rows(runtime: &RedDBRuntime, sql: &str) -> Result<Vec<String>, String> {
    let result = runtime
        .execute_query(sql)
        .map_err(|error| format!("{sql}: {error}"))?;
    let mut rows: Vec<String> = result
        .result
        .records
        .iter()
        .map(|record| {
            let value = |name: &str| record.get(name).map(|value| value.to_string());
            let part = |name: &str| {
                let value = value(name).unwrap_or_else(|| "NULL".into());
                value.strip_suffix(".0").unwrap_or(&value).to_lowercase()
            };
            format!("{} {} {}", part("code"), part("id"), part("got"))
        })
        .collect();
    rows.sort();
    Ok(rows)
}

fn runtime(kind: &str) -> RedDBRuntime {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    let create = match kind {
        "table" => vec!["CREATE TABLE items (id INTEGER, name TEXT, shop TEXT, price INTEGER)"],
        "binary" => vec![
            "SET CONFIG storage.binary_document_body = true",
            "CREATE DOCUMENT items",
        ],
        _ => vec![
            "SET CONFIG storage.binary_document_body = false",
            "CREATE DOCUMENT items",
        ],
    };
    for sql in create {
        run(&runtime, sql);
    }
    for (id, name, shop, price) in ITEMS {
        let sql = if kind == "table" {
            let shop = shop.map_or("NULL".into(), |shop| format!("'{shop}'"));
            let price = price.map_or("NULL".into(), |price| price.to_string());
            format!(
                "INSERT INTO items (id, name, shop, price) VALUES ({id}, '{name}', {shop}, {price})"
            )
        } else {
            let shop = shop.map_or(String::new(), |shop| format!(r#","shop":"{shop}""#));
            let price = price.map_or(String::new(), |price| format!(r#","price":{price}"#));
            format!(
                r#"INSERT INTO items DOCUMENT VALUES ({{"id":{id},"name":"{name}"{shop}{price}}})"#
            )
        };
        run(&runtime, &sql);
    }
    for sql in [
        "CREATE TABLE shops (code TEXT, low INTEGER)",
        "INSERT INTO shops (code, low) VALUES ('a', 5), ('b', 4), ('c', 1), ('d', 9), (NULL, 6)",
        "CREATE VIEW listed AS SELECT id, name, shop, price FROM items",
        "CREATE VIEW grouped AS SELECT shop, MAX(price) AS top FROM items GROUP BY shop",
    ] {
        run(&runtime, sql);
    }
    runtime
}

fn filled(sql: &str) -> String {
    sql.replace("{i}", "items")
        .replace("{v}", "listed")
        .replace("{g}", "grouped")
}

#[test]
fn a_select_with_a_subquery_reads_documents_like_rows() {
    let [table, binary, text] = ["table", "binary", "text"].map(runtime);
    let mut wrong = Vec::new();
    for select in SELECTS {
        let sql = filled(select);
        let right = rows(&table, &sql);
        for (kind, runtime) in [("binary", &binary), ("text", &text)] {
            let got = rows(runtime, &sql);
            if right.is_err() || got != right {
                wrong.push(format!("{kind}: {sql}\n  table {right:?}\n  got {got:?}"));
            }
        }
    }
    assert!(
        wrong.is_empty(),
        "{} wrong\n{}",
        wrong.len(),
        wrong.join("\n")
    );
}

#[test]
fn a_delete_with_a_subquery_removes_documents_like_rows() {
    let mut wrong = Vec::new();
    for delete in DELETES {
        let sql = filled(delete);
        let [right, binary, text] = ["table", "binary", "text"].map(|kind| {
            let runtime = runtime(kind);
            let done = runtime
                .execute_query(&sql)
                .map_err(|error| error.to_string());
            done.and_then(|_| {
                let mut left = rows(&runtime, "SELECT id FROM items")?;
                left.extend(rows(&runtime, "SELECT code FROM shops")?);
                Ok(left)
            })
        });
        for (kind, got) in [("binary", binary), ("text", text)] {
            if right.is_err() || got != right {
                wrong.push(format!("{kind}: {sql}\n  table {right:?}\n  got {got:?}"));
            }
        }
    }
    assert!(
        wrong.is_empty(),
        "{} wrong\n{}",
        wrong.len(),
        wrong.join("\n")
    );
}

/// A name that two relations can have, or none, must not choose rows.
#[test]
fn a_subquery_refuses_a_name_that_is_not_clear() {
    for kind in ["table", "binary", "text"] {
        let runtime = runtime(kind);
        run(&runtime, "CREATE VIEW part AS SELECT id, name FROM items");
        for (column, reason) in [("p.price", "unknown column"), ("price", "unknown column")] {
            for sql in [
                format!("DELETE FROM shops WHERE NOT EXISTS (SELECT 1 FROM part p WHERE {column} = shops.low)"),
                format!("SELECT s.code FROM shops s WHERE EXISTS (SELECT 1 FROM part p WHERE {column} = s.low)"),
                format!("SELECT (SELECT COUNT(*) FROM part p WHERE {column} = s.low) AS got FROM shops s"),
            ] {
                let error = runtime.execute_query(&sql).expect_err(&sql).to_string();
                assert!(error.contains(reason), "{kind}: {sql}: {error}");
            }
        }
        if kind != "table" {
            // A document can have a field `low` too.
            let sql = "DELETE FROM shops WHERE EXISTS (SELECT 1 FROM items d WHERE d.price > low)";
            let error = runtime.execute_query(sql).expect_err(sql).to_string();
            assert!(error.contains("d.low"), "{kind}: {error}");
        }
        assert_eq!(rows(&runtime, "SELECT code FROM shops").unwrap().len(), 5);
    }
}
