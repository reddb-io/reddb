//! A condition on a field inside an object of a document. `UPDATE` and
//! `DELETE` hit the rows that `SELECT` shows, also when a row policy reads
//! the field.

use super::masking::tests::as_user;
use super::*;
use crate::auth::Role;
use std::collections::BTreeSet;
use std::path::Path;

/// `deep.org` is `x` in the first three.
const DOCUMENTS: [(&str, &str); 12] = [
    ("x", r#""deep":{"org":"x","n":1}"#),
    ("dotted", r#""deep.org":"x""#),
    ("dotted_first", r#""deep.org":"x","deep":{"org":"y"}"#),
    ("y", r#""deep":{"org":"y","n":5}"#),
    ("top", r#""org":"x","deep":{"org":"y","n":5}"#),
    ("null", r#""deep":{"org":null,"n":null}"#),
    ("missing", r#""deep":{"other":1}"#),
    ("no_parent", r#""other":1"#),
    ("null_parent", r#""deep":null"#),
    ("text_parent", r#""deep":"org""#),
    ("list_parent", r#""deep":[{"org":"x","n":1}]"#),
    ("object", r#""deep":{"org":{"z":"x"},"n":{"z":1}}"#),
];

#[derive(Clone, Copy, PartialEq)]
enum Hits {
    /// The documents with `x` and no other.
    X,
    /// `y` and `top`, and none with `x`.
    NotX,
    /// What `SELECT` shows.
    AsSelect,
}

const CONDITIONS: [(&str, Hits); 18] = [
    ("deep.org = 'x'", Hits::X),
    ("deep.org IN ('x', 'z')", Hits::X),
    ("deep.org LIKE 'x%'", Hits::AsSelect),
    ("deep.org <> 'x'", Hits::NotX),
    ("deep.org NOT IN ('x', 'z')", Hits::NotX),
    ("NOT (deep.org = 'x')", Hits::NotX),
    ("NOT (deep.org IN ('x'))", Hits::NotX),
    ("deep.org NOT LIKE 'x%'", Hits::NotX),
    ("NOT (deep.org ILIKE 'X%')", Hits::NotX),
    ("COALESCE(deep.org, 'x') <> 'x'", Hits::NotX),
    ("deep.org IS NULL", Hits::AsSelect),
    ("deep.org IS NOT NULL", Hits::AsSelect),
    ("NOT (deep.org IS NULL)", Hits::AsSelect),
    ("deep.n > 0", Hits::AsSelect),
    ("NOT (deep.n > 0)", Hits::AsSelect),
    ("deep.n BETWEEN 1 AND 3", Hits::AsSelect),
    ("deep.org = 'y' AND deep.n > 0", Hits::AsSelect),
    ("body.deep.org = 'y'", Hits::AsSelect),
];

fn open(directory: &Path) -> RedDBRuntime {
    RedDBRuntime::with_options(RedDBOptions::persistent(directory.join("data.rdb")))
        .expect("runtime")
}

fn try_run(runtime: &RedDBRuntime, sql: &str, params: &[Value]) -> RedDBResult<RuntimeQueryResult> {
    // Row policies apply to an administrator too.
    as_user("admin", Role::Admin, || {
        if params.is_empty() {
            runtime.execute_query(sql)
        } else {
            runtime.execute_query_with_params(sql, params)
        }
    })
}

fn run(runtime: &RedDBRuntime, sql: &str) -> RuntimeQueryResult {
    try_run(runtime, sql, &[]).unwrap_or_else(|error| panic!("{sql}: {error}"))
}

fn keys(runtime: &RedDBRuntime, sql: &str, params: &[Value]) -> BTreeSet<String> {
    try_run(runtime, sql, params)
        .unwrap_or_else(|error| panic!("{sql}: {error}"))
        .result
        .records
        .iter()
        .map(|record| match record.get("code") {
            Some(Value::Text(key)) => key.to_string(),
            other => panic!("{sql}: key {other:?}"),
        })
        .collect()
}

fn set(keys: &[&str]) -> BTreeSet<String> {
    keys.iter().map(|key| key.to_string()).collect()
}

fn create(runtime: &RedDBRuntime, table: &str, documents: &[(&str, &str)]) {
    run(runtime, &format!("CREATE DOCUMENT {table}"));
    let values: Vec<_> = documents
        .iter()
        .map(|(key, fields)| format!(r#"({{"code":"{key}","hit":"no",{fields}}})"#))
        .collect();
    run(
        runtime,
        &format!("INSERT INTO {table} DOCUMENT VALUES {}", values.join(",")),
    );
}

fn policies(runtime: &RedDBRuntime, table: &str, state: &str) {
    run(
        runtime,
        &format!("ALTER TABLE {table} {state} ROW LEVEL SECURITY"),
    );
}

/// What `SELECT` shows, `UPDATE` changes and `DELETE` removes. With `policy`
/// the condition is a row policy and the statements have none of their own.
fn hits(
    runtime: &RedDBRuntime,
    table: &str,
    condition: &str,
    params: &[Value],
    policy: bool,
) -> [BTreeSet<String>; 3] {
    let filter = if policy {
        run(
            runtime,
            &format!("CREATE POLICY own ON {table} USING ({condition})"),
        );
        String::new()
    } else {
        format!(" WHERE {condition}")
    };
    let write = |sql: &str| {
        if policy {
            policies(runtime, table, "ENABLE");
        }
        try_run(runtime, sql, params).unwrap_or_else(|error| panic!("{sql}, {condition}: {error}"));
        if policy {
            policies(runtime, table, "DISABLE");
        }
    };
    let all = keys(runtime, &format!("SELECT code FROM {table}"), &[]);
    if policy {
        policies(runtime, table, "ENABLE");
    }
    let shown = keys(
        runtime,
        &format!("SELECT code FROM {table}{filter}"),
        params,
    );
    write(&format!("UPDATE {table} SET hit = 'yes'{filter}"));
    let changed = keys(
        runtime,
        &format!("SELECT code FROM {table} WHERE hit = 'yes'"),
        &[],
    );
    write(&format!("DELETE FROM {table}{filter}"));
    let left = keys(runtime, &format!("SELECT code FROM {table}"), &[]);
    let removed = all.difference(&left).cloned().collect();
    [shown, changed, removed]
}

fn check(condition: &str, expected: Hits, [shown, changed, removed]: [BTreeSet<String>; 3]) {
    let with_x = set(&["x", "dotted", "dotted_first"]);
    match expected {
        Hits::X => assert_eq!(shown, with_x, "{condition}"),
        Hits::NotX => assert!(
            shown.is_disjoint(&with_x) && shown.is_superset(&set(&["y", "top"])),
            "{condition}: {shown:?}"
        ),
        Hits::AsSelect => assert!(!shown.is_empty(), "{condition}"),
    }
    assert_eq!(changed, shown, "UPDATE, {condition}");
    assert_eq!(removed, shown, "DELETE, {condition}");
}

#[test]
fn writes_hit_what_select_shows_before_and_after_a_restart() {
    for restart in [false, true] {
        let directory = tempfile::tempdir().expect("folder");
        let mut runtime = open(directory.path());
        for n in 0..CONDITIONS.len() {
            create(&runtime, &format!("d{n}"), &DOCUMENTS);
        }
        if restart {
            runtime.checkpoint().expect("checkpoint");
            drop(runtime);
            runtime = open(directory.path());
        }
        for (n, (condition, expected)) in CONDITIONS.into_iter().enumerate() {
            let hits = hits(&runtime, &format!("d{n}"), condition, &[], false);
            check(condition, expected, hits);
        }
    }
}

#[test]
fn writes_with_parameters_hit_what_select_shows() {
    let directory = tempfile::tempdir().expect("folder");
    let runtime = open(directory.path());
    for (n, (condition, params, expected)) in [
        ("deep.org = $1", &["x"][..], Hits::X),
        ("deep.org IN ($1, $2)", &["x", "z"][..], Hits::X),
        ("deep.org NOT IN ($1, $2)", &["x", "z"][..], Hits::NotX),
        ("NOT (deep.org = $1)", &["x"][..], Hits::NotX),
    ]
    .into_iter()
    .enumerate()
    {
        let table = format!("d{n}");
        create(&runtime, &table, &DOCUMENTS);
        let params: Vec<_> = params.iter().map(|text| Value::text(*text)).collect();
        let hits = hits(&runtime, &table, condition, &params, false);
        check(condition, expected, hits);
    }
}

#[test]
fn a_row_policy_on_a_nested_field_limits_writes() {
    let directory = tempfile::tempdir().expect("folder");
    let runtime = open(directory.path());
    for (n, (condition, expected)) in CONDITIONS.into_iter().enumerate() {
        let table = format!("d{n}");
        create(&runtime, &table, &DOCUMENTS);
        check(
            condition,
            expected,
            hits(&runtime, &table, condition, &[], true),
        );
    }
}

const WITH_BOTH: [(&str, &str); 4] = [
    ("top_x", r#""org":"x","n":1,"deep":{"org":"y","n":4}"#),
    ("deep_x", r#""org":"y","n":2,"deep":{"org":"x","n":3}"#),
    ("both_x", r#""org":"x","n":3,"deep":{"org":"x","n":2}"#),
    ("no_x", r#""org":"y","n":4,"deep":{"org":"y","n":1}"#),
];

/// An index on `org` or `n`, on both, and on the field inside the object.
const INDEXES: [&str; 6] = [
    "(org) USING HASH",
    "(org) USING BTREE",
    "(n) USING BTREE",
    "(org, n) USING BTREE",
    "(n, org) USING BTREE",
    "(deep.org) USING HASH",
];

fn index(runtime: &RedDBRuntime, table: &str, number: usize, columns: &str) {
    run(
        runtime,
        &format!("CREATE INDEX by_{table}_{number} ON {table} {columns}"),
    );
}

/// An index on `org` says nothing about `deep.org`.
#[test]
fn an_index_on_a_field_of_the_same_name_changes_no_answer() {
    let directory = tempfile::tempdir().expect("folder");
    let runtime = open(directory.path());
    let mut n = 0;
    for columns in INDEXES {
        for policy in [false, true] {
            for (condition, expected) in [
                ("deep.org = 'x'", vec!["deep_x", "both_x"]),
                ("deep.org IN ('x', 'z')", vec!["deep_x", "both_x"]),
                ("deep.org NOT IN ('x', 'z')", vec!["top_x", "no_x"]),
                ("NOT (deep.org = 'x')", vec!["top_x", "no_x"]),
                ("deep.org = 'x' AND n > 2", vec!["both_x"]),
                ("org = 'x' AND deep.org = 'x'", vec!["both_x"]),
                (
                    "deep.org = 'x' OR org = 'x'",
                    vec!["top_x", "deep_x", "both_x"],
                ),
                ("deep.n BETWEEN 1 AND 2", vec!["both_x", "no_x"]),
                ("deep.n > 2", vec!["top_x", "deep_x"]),
            ] {
                n += 1;
                let table = format!("d{n}");
                create(&runtime, &table, &WITH_BOTH);
                index(&runtime, &table, 0, columns);
                let expected = set(&expected);
                for (verb, rows) in ["SELECT", "UPDATE", "DELETE"].into_iter().zip(hits(
                    &runtime,
                    &table,
                    condition,
                    &[],
                    policy,
                )) {
                    assert_eq!(rows, expected, "{verb}, {columns}, {policy}, {condition}");
                }
            }
        }
    }
}

#[test]
fn every_kind_of_read_ignores_an_index_on_a_field_of_the_same_name() {
    let directory = tempfile::tempdir().expect("folder");
    let mut runtime = open(directory.path());
    run(&runtime, "CREATE TABLE names (code TEXT, org TEXT)");
    run(
        &runtime,
        "INSERT INTO names (code, org) VALUES ('top_x', 'x'), ('deep_x', 'q'), ('both_x', 'q'), ('no_x', 'q')",
    );
    for (n, columns) in INDEXES.into_iter().enumerate() {
        create(&runtime, &format!("d{n}"), &WITH_BOTH);
        index(&runtime, &format!("d{n}"), 0, columns);
    }
    for restart in [false, true] {
        if restart {
            runtime.checkpoint().expect("checkpoint");
            drop(runtime);
            runtime = open(directory.path());
        }
        for (n, columns) in INDEXES.into_iter().enumerate() {
            for (sql, expected) in [
                ("SELECT code FROM d WHERE deep.org = $1", &["deep_x", "both_x"][..]),
                ("SELECT code FROM d a WHERE deep.org = 'x'", &["deep_x", "both_x"]),
                ("SELECT code FROM d a WHERE a.deep.org = 'x'", &["deep_x", "both_x"]),
                ("SELECT code FROM d a WHERE a.org = 'x'", &["top_x", "both_x"]),
                ("SELECT code FROM d WHERE body.org = 'x'", &["top_x", "both_x"]),
                ("SELECT code FROM d WHERE deep.n > 0 ORDER BY deep.n LIMIT 2", &["no_x", "both_x"]),
                ("SELECT code FROM d WHERE n > 0 ORDER BY body.deep.n LIMIT 2", &["no_x", "both_x"]),
                ("SELECT COUNT(*) AS code FROM d WHERE deep.org = 'x'", &["2"]),
                ("SELECT SUM(n) AS code FROM d WHERE deep.n BETWEEN 1 AND 3", &["9"]),
                ("SELECT names.code AS code FROM names JOIN d ON names.code = d.code WHERE d.deep.org = 'x'", &["deep_x", "both_x"]),
                ("SELECT code FROM names WHERE code IN (SELECT code FROM d WHERE deep.org = 'x')", &["deep_x", "both_x"]),
                ("SELECT code FROM names WHERE code NOT IN (SELECT code FROM d WHERE deep.org = 'x')", &["top_x", "no_x"]),
                ("SELECT code FROM d WHERE deep.org = 'x' UNION ALL SELECT code FROM d WHERE deep.n = 4", &["top_x", "deep_x", "both_x"]),
            ] {
                let params: Vec<_> = sql.contains("$1").then(|| Value::text("x")).into_iter().collect();
                let sql = sql
                    .replace("FROM d", &format!("FROM d{n}"))
                    .replace("JOIN d", &format!("JOIN d{n}"))
                    .replace(" d.", &format!(" d{n}."));
                let shown: BTreeSet<_> = try_run(&runtime, &sql, &params)
                    .unwrap_or_else(|error| panic!("{sql}: {error}"))
                    .result
                    .records
                    .iter()
                    .map(|record| match record.get("code") {
                        Some(Value::Text(key)) => key.to_string(),
                        Some(Value::Integer(number)) => number.to_string(),
                        Some(Value::Float(number)) => number.to_string(),
                        other => panic!("{sql}: {other:?}"),
                    })
                    .collect();
                assert_eq!(shown, set(expected), "{columns}, {restart}, {sql}");
            }
        }
    }
}

/// `NOT IN` accepts only the rows that the inner query doesn't return, in a
/// `SELECT`, in a `DELETE` and in a policy.
#[test]
fn not_in_a_subquery_on_a_nested_field_accepts_no_other_row() {
    let directory = tempfile::tempdir().expect("folder");
    let runtime = open(directory.path());
    for (n, columns) in INDEXES.into_iter().enumerate() {
        let table = format!("d{n}");
        create(&runtime, &table, &WITH_BOTH);
        index(&runtime, &table, 0, columns);
        for policy in [true, false] {
            let names = format!("t{n}_{policy}");
            run(
                &runtime,
                &format!("CREATE TABLE {names} (code TEXT, hit TEXT)"),
            );
            run(
                &runtime,
                &format!("INSERT INTO {names} (code, hit) VALUES ('top_x', 'no'), ('deep_x', 'no'), ('both_x', 'no'), ('no_x', 'no')"),
            );
            let condition = format!("code NOT IN (SELECT code FROM {table} WHERE deep.org = 'x')");
            for (verb, rows) in ["SELECT", "UPDATE", "DELETE"].into_iter().zip(hits(
                &runtime,
                &names,
                &condition,
                &[],
                policy,
            )) {
                assert_eq!(rows, set(&["top_x", "no_x"]), "{verb}, {columns}, {policy}");
            }
        }
    }
}

/// Only the condition on the nested field loses the index.
#[test]
fn a_field_of_the_document_itself_keeps_its_index() {
    let directory = tempfile::tempdir().expect("folder");
    let runtime = open(directory.path());
    create(&runtime, "d", &WITH_BOTH);
    index(&runtime, "d", 0, "(org) USING HASH");
    for (condition, found) in [
        ("org = 'x'", Some(2)),
        ("d.org = 'x'", Some(2)),
        ("a.org = 'x'", Some(2)),
        ("body.org = 'x'", Some(2)),
        ("deep.org = 'x' AND a.org = 'x'", Some(2)),
        ("deep.org = 'x'", None),
        ("a.deep.org = 'x'", None),
    ] {
        let sql = format!("SELECT code FROM d a WHERE {condition}");
        let reddb_rql::ast::QueryExpr::Table(query) =
            reddb_rql::modes::parse_multi(&sql).expect("parse")
        else {
            panic!("{sql}: no table query");
        };
        let filter = query_exec::bound_table_filter(&runtime.db(), &query).expect("filter");
        let ids = query_exec::try_hash_eq_lookup(&filter, "d", runtime.index_store_ref())
            .expect("lookup")
            .map(|ids| ids.len());
        assert_eq!(ids, found, "{condition}");
    }
}

/// `rid` inside an object is not the internal number of the document.
#[test]
fn a_nested_field_called_rid_is_not_the_number_of_the_row() {
    let directory = tempfile::tempdir().expect("folder");
    let runtime = open(directory.path());
    create(
        &runtime,
        "d",
        &[
            ("one", r#""deep":{"rid":7}"#),
            ("two", r#""deep":{"rid":8}"#),
        ],
    );
    let shown = run(&runtime, "SELECT * FROM d WHERE code = 'two'");
    let number = match shown.result.records[0].get("rid") {
        Some(Value::Integer(number)) => *number as u64,
        Some(Value::UnsignedInteger(number)) => *number,
        other => panic!("rid {other:?}"),
    };
    let nested = |value: u64| {
        keys(
            &runtime,
            &format!("SELECT code FROM d WHERE deep.rid = {value}"),
            &[],
        )
    };
    assert_eq!(nested(number), set(&[]));
    assert_eq!(nested(7), set(&["one"]));
    let own = format!("SELECT code FROM d WHERE rid = {number}");
    assert_eq!(keys(&runtime, &own, &[]), set(&["two"]));
}

/// `INSERT`, an upsert and the new values of an `UPDATE` have to fulfil the
/// policy as well.
#[test]
fn new_values_have_to_fulfil_a_policy_on_a_nested_field() {
    let directory = tempfile::tempdir().expect("folder");
    let runtime = open(directory.path());
    for (n, policy) in ["deep.org = 'x'", "deep.org NOT IN ('y', 'z')"]
        .into_iter()
        .enumerate()
    {
        let table = format!("d{n}");
        create(&runtime, &table, &[DOCUMENTS[0], DOCUMENTS[3]]);
        for sql in [
            format!("CREATE UNIQUE INDEX by_code_{n} ON {table} (code) USING HASH"),
            format!("CREATE POLICY own ON {table} USING ({policy})"),
        ] {
            run(&runtime, &sql);
        }
        policies(&runtime, &table, "ENABLE");
        let insert = |key: &str, org: &str, rest: &str| {
            let sql = format!(
                r#"INSERT INTO {table} DOCUMENT VALUES ({{"code":"{key}","hit":"no","deep":{{"org":"{org}"}}}}){rest}"#
            );
            try_run(&runtime, &sql, &[]).map(|result| result.affected_rows)
        };
        assert_eq!(insert("new", "x", "").expect("own document"), 1, "{policy}");
        let refused = [
            insert("other", "y", "").expect_err("INSERT"),
            try_run(
                &runtime,
                &format!("UPDATE {table} SET deep.org = 'y' WHERE code = 'x'"),
                &[],
            )
            .expect_err("UPDATE"),
        ];
        for error in refused {
            let error = error.to_string();
            assert!(error.contains("row-level security"), "{policy}: {error}");
        }
        let upsert = " ON CONFLICT (code) DO UPDATE SET hit = 'yes'";
        insert("x", "x", upsert).expect("upsert of an own document");
        // An error or no change: the document of `y` stays as it is.
        let _ = insert("y", "x", upsert);
        policies(&runtime, &table, "DISABLE");
        let changed = format!("SELECT code FROM {table} WHERE hit = 'yes'");
        assert_eq!(keys(&runtime, &changed, &[]), set(&["x"]), "{policy}");
        let of_y = format!("SELECT code FROM {table} WHERE deep.org = 'y'");
        assert_eq!(keys(&runtime, &of_y, &[]), set(&["y"]), "{policy}");
    }
}

/// `body` can be an ordinary column of a table. Its content is no document.
#[test]
fn a_column_called_body_is_no_document() {
    let directory = tempfile::tempdir().expect("folder");
    let runtime = open(directory.path());
    for (n, (condition, expected)) in [
        ("deep.org = 'x'", ["one"]),
        ("deep.org NOT IN ('x')", ["two"]),
        ("body.deep.org = 'x'", ["two"]),
    ]
    .into_iter()
    .enumerate()
    {
        let table = format!("t{n}");
        run(
            &runtime,
            &format!("CREATE TABLE {table} (code TEXT, hit TEXT, deep JSON, body JSON)"),
        );
        for (key, deep, body) in [("one", "x", "y"), ("two", "y", "x")] {
            run(
                &runtime,
                &format!(
                    r#"INSERT INTO {table} (code, hit, deep, body) VALUES ('{key}', 'no', {{"org":"{deep}"}}, {{"deep":{{"org":"{body}"}}}})"#
                ),
            );
        }
        let expected = set(&expected);
        for (verb, rows) in ["SELECT", "UPDATE", "DELETE"].into_iter().zip(hits(
            &runtime,
            &table,
            condition,
            &[],
            false,
        )) {
            assert_eq!(rows, expected, "{verb}, {condition}");
        }
    }
}
