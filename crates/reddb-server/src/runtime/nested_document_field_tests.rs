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

/// Most of these have no `deep.org`. Each has an `org` of its own.
const WITHOUT_OBJECT: [(&str, &str); 7] = [
    ("only_x", r#""org":"x""#),
    ("only_y", r#""org":"y""#),
    ("null", r#""org":"x","deep":null"#),
    ("text", r#""org":"x","deep":"x""#),
    ("other", r#""org":"x","deep":{"n":1}"#),
    ("deep_x", r#""org":"y","deep":{"org":"x"}"#),
    ("deep_y", r#""org":"x","deep":{"org":"y"}"#),
];

#[test]
fn a_field_of_a_missing_object_has_no_value() {
    let directory = tempfile::tempdir().expect("folder");
    let runtime = open(directory.path());
    let absent = &["only_x", "only_y", "null", "text", "other"][..];
    let mut n = 0;
    for policy in [false, true] {
        for (condition, expected) in [
            ("deep.org = 'x'", &["deep_x"][..]),
            ("deep.org IN ('x', 'z')", &["deep_x"]),
            ("LOWER(deep.org) = 'x'", &["deep_x"]),
            ("deep.org ILIKE 'X%'", &["deep_x"]),
            ("deep.org || '' = 'x'", &["deep_x"]),
            ("COALESCE(deep.org, 'none') = 'x'", &["deep_x"]),
            ("COALESCE(deep.org, 'none') = 'none'", absent),
            ("deep.org IS NULL", absent),
            ("NOT (deep.org IS NOT NULL)", absent),
            ("LOWER(body.deep.org) = 'x'", &["deep_x"]),
            // The object that holds all fields is the document itself.
            ("LOWER(body.org) = 'y'", &["only_y", "deep_x"]),
        ] {
            n += 1;
            let table = format!("d{n}");
            create(&runtime, &table, &WITHOUT_OBJECT);
            for (verb, rows) in ["SELECT", "UPDATE", "DELETE"].into_iter().zip(hits(
                &runtime,
                &table,
                condition,
                &[],
                policy,
            )) {
                assert_eq!(rows, set(expected), "{verb}, {policy}, {condition}");
            }
        }
    }
}

#[test]
fn select_shows_no_value_for_a_field_of_a_missing_object() {
    let directory = tempfile::tempdir().expect("folder");
    let mut runtime = open(directory.path());
    create(&runtime, "d", &WITHOUT_OBJECT);
    run(&runtime, "CREATE TABLE t (code TEXT, org TEXT, deep JSON)");
    for (code, org, deep) in [
        ("only_x", "x", "NULL"),
        ("other", "x", r#"{"n":1}"#),
        ("deep_x", "y", r#"{"org":"x"}"#),
        ("deep_y", "x", r#"{"org":"y"}"#),
    ] {
        run(
            &runtime,
            &format!("INSERT INTO t (code, org, deep) VALUES ('{code}', '{org}', {deep})"),
        );
    }
    // A row that does not name the column at all.
    run(&runtime, "INSERT INTO t (code, org) VALUES ('only_y', 'y')");
    for restart in [false, true] {
        if restart {
            runtime.checkpoint().expect("checkpoint");
            drop(runtime);
            runtime = open(directory.path());
        }
        for table in ["d", "t"] {
            for sql in [
                "SELECT code, deep.org AS g FROM {t}",
                "SELECT code, a.deep.org AS g FROM {t} a",
                "SELECT code, {t}.deep.org AS g FROM {t}",
                "SELECT code, LOWER(deep.org) AS g FROM {t}",
                "SELECT code, CASE WHEN deep.org = 'x' THEN 'x' WHEN deep.org = 'y' THEN 'y' END AS g FROM {t}",
                "SELECT code, org, deep.org AS g FROM {t} WHERE org IN ('x', 'y')",
                "SELECT code, org, deep.org AS g FROM {t} ORDER BY code",
                "SELECT DISTINCT code, deep.org AS g FROM {t}",
            ] {
                let sql = sql.replace("{t}", table);
                let records = run(&runtime, &sql).result.records;
                assert_eq!(records.len(), if table == "d" { 7 } else { 5 }, "{sql}");
                for record in records {
                    let text = |name: &str| match record.get(name) {
                        Some(Value::Text(text)) => Some(text.to_string()),
                        None | Some(Value::Null) => None,
                        other => panic!("{sql}: {other:?}"),
                    };
                    let code = text("code").expect("code");
                    let expected = match code.as_str() {
                        "deep_x" => Some("x"),
                        "deep_y" => Some("y"),
                        _ => None,
                    };
                    let place = format!("{sql}, {restart}, {code}");
                    assert_eq!(text("g").as_deref(), expected, "{place}");
                }
            }
            // The same for one row that is read by its number.
            for (code, expected) in [("deep_x", Some("x")), ("only_x", None)] {
                let find = format!("SELECT rid FROM {table} WHERE code = '{code}'");
                let found = run(&runtime, &find).result.records;
                let rid = match found[0].get("rid") {
                    Some(Value::Integer(rid)) => *rid as u64,
                    Some(Value::UnsignedInteger(rid)) => *rid,
                    other => panic!("{find}: {other:?}"),
                };
                let sql = format!("SELECT code, deep.org AS g FROM {table} WHERE rid = {rid}");
                let records = run(&runtime, &sql).result.records;
                assert_eq!(records.len(), 1, "{sql}");
                let shown = records[0].get("g").and_then(Value::as_text);
                assert_eq!(shown, expected, "{sql}, {restart}, {code}");
            }
            // One row for `x`, one for `y` and one for all the others.
            let sql = format!("SELECT DISTINCT ON (deep.org) code FROM {table}");
            assert_eq!(run(&runtime, &sql).result.records.len(), 3, "{sql}");
        }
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
    index_on_a_field_of_the_same_name(false);
}

#[test]
fn an_index_on_a_field_of_the_same_name_changes_no_answer_under_a_policy() {
    index_on_a_field_of_the_same_name(true);
}

fn index_on_a_field_of_the_same_name(policy: bool) {
    let directory = tempfile::tempdir().expect("folder");
    let runtime = open(directory.path());
    let mut n = 0;
    for columns in INDEXES {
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
        let ids =
            query_exec::try_hash_eq_lookup(&runtime.db(), &filter, "d", runtime.index_store_ref())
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

/// The result is the same whatever index finds the rows (B-557).
#[test]
fn groups_and_aggregates_of_a_field_inside_an_object() {
    struct Row {
        org: &'static str,
        n: i64,
        deep: String,
        deep_org: Option<&'static str>,
        deep_n: Option<i64>,
        /// The object has the field, even if it holds NULL.
        stored: bool,
    }
    let mut rows: Vec<Row> = (0..40)
        .map(|i| {
            let (org, n) = (["p", "q", "r", "s"][i % 4], (i % 5) as i64);
            Row {
                org: ["x", "y", "z"][i % 3],
                n: (i % 4) as i64,
                deep: format!(r#"{{"org":"{org}","n":{n}}}"#),
                deep_org: Some(org),
                deep_n: Some(n),
                stored: true,
            }
        })
        .collect();
    for (deep, stored) in [
        ("", false),
        (r#"{"other":1}"#, false),
        (r#"{"org":null}"#, true),
    ] {
        rows.push(Row {
            org: "x",
            n: 3,
            deep: deep.into(),
            deep_org: None,
            deep_n: None,
            stored,
        });
    }
    type Test = fn(&Row) -> bool;
    let conditions: [(&str, Test); 8] = [
        ("deep.org = 'p' AND org = 'x'", |r| {
            r.deep_org == Some("p") && r.org == "x"
        }),
        ("org = 'x'", |r| r.org == "x"),
        ("org IN ('x', 'y')", |r| r.org != "z"),
        ("org >= 'y'", |r| r.org >= "y"),
        ("deep.n = 1 AND org = 'x'", |r| {
            r.deep_n == Some(1) && r.org == "x"
        }),
        ("n = 3 AND org = 'x'", |r| r.n == 3 && r.org == "x"),
        ("n = 3", |r| r.n == 3),
        ("n >= 0", |_| true),
    ];
    let indexes = [
        &[][..],
        &["(org) USING HASH"],
        &["(org) USING BTREE"],
        &["(org) USING HASH", "(n) USING HASH"],
        &["(org) USING BTREE", "(n) USING BTREE"],
    ];
    let text = |value: Option<&Value>| match value {
        None | Some(Value::Null) => "NULL".to_string(),
        Some(Value::Array(items)) => items.len().to_string(),
        Some(Value::Text(text)) => text.to_string(),
        Some(value) => value.display_string(),
    };
    let ask = |runtime: &RedDBRuntime, sql: &str, names: &[&str]| -> Vec<Vec<String>> {
        let mut shown: Vec<Vec<String>> = run(runtime, sql)
            .result
            .records
            .iter()
            .map(|record| names.iter().map(|name| text(record.get(name))).collect())
            .collect();
        shown.sort();
        shown
    };

    let directory = tempfile::tempdir().expect("folder");
    let mut runtime = open(directory.path());
    let mut tables = Vec::new();
    for (n, columns) in indexes.into_iter().enumerate() {
        let documents: Vec<_> = rows
            .iter()
            .map(|r| {
                let deep = if r.deep.is_empty() {
                    String::new()
                } else {
                    format!(r#","deep":{}"#, r.deep)
                };
                format!(r#"({{"org":"{}","n":{}{deep}}})"#, r.org, r.n)
            })
            .collect();
        let values: Vec<_> = rows
            .iter()
            .map(|r| {
                let deep = if r.deep.is_empty() { "NULL" } else { &r.deep };
                format!("('{}', {}, {deep})", r.org, r.n)
            })
            .collect();
        for sql in [
            format!("CREATE DOCUMENT d{n}"),
            format!("CREATE TABLE t{n} (org TEXT, n INT, deep JSON)"),
            format!("INSERT INTO d{n} DOCUMENT VALUES {}", documents.join(",")),
            format!(
                "INSERT INTO t{n} (org, n, deep) VALUES {}",
                values.join(",")
            ),
        ] {
            run(&runtime, &sql);
        }
        for table in [format!("d{n}"), format!("t{n}")] {
            for (number, columns) in columns.iter().enumerate() {
                index(&runtime, &table, number, columns);
            }
            tables.push((table, columns));
        }
    }
    for restart in [false, true] {
        if restart {
            runtime.checkpoint().expect("checkpoint");
            drop(runtime);
            runtime = open(directory.path());
        }
        for (table, columns) in &tables {
            for (condition, test) in conditions {
                let found: Vec<_> = rows.iter().filter(|row| test(row)).collect();
                let place = format!("{table}, {columns:?}, {restart}, {condition}");

                let mut groups = std::collections::BTreeMap::new();
                for row in &found {
                    *groups.entry(row.deep_org.unwrap_or("NULL")).or_insert(0) += 1;
                }
                let mut expected: Vec<_> = groups
                    .iter()
                    .map(|(org, count)| vec![org.to_string(), count.to_string()])
                    .collect();
                expected.sort();
                let sql = format!(
                    "SELECT deep.org AS g, COUNT(*) AS c FROM {table} WHERE {condition} GROUP BY deep.org"
                );
                assert_eq!(ask(&runtime, &sql, &["g", "c"]), expected, "{place}");

                // The groups of a column, with aggregates of nested fields that
                // have the names of other columns.
                let mut groups = std::collections::BTreeMap::new();
                for row in &found {
                    let (sum, last) = groups.entry(row.org).or_insert((0, "NULL"));
                    *sum += row.deep_n.unwrap_or_default();
                    *last = row
                        .deep_org
                        .max((*last != "NULL").then_some(*last))
                        .unwrap_or("NULL");
                }
                let sql = format!(
                    "SELECT org, SUM(deep.n) AS c FROM {table} WHERE {condition} GROUP BY org"
                );
                let sums: Vec<_> = ask(&runtime, &sql, &["org", "c"])
                    .into_iter()
                    .map(|row| (row[0].clone(), row[1].parse::<f64>().expect("a sum")))
                    .collect();
                let expected: Vec<_> = groups
                    .iter()
                    .map(|(org, (sum, _))| (org.to_string(), *sum as f64))
                    .collect();
                assert_eq!(sums, expected, "{place}, sum");
                let sql = format!(
                    "SELECT org, MAX(deep.org) AS c FROM {table} WHERE {condition} GROUP BY org"
                );
                let expected: Vec<_> = groups
                    .iter()
                    .map(|(org, (_, last))| vec![org.to_string(), last.to_string()])
                    .collect();
                assert_eq!(ask(&runtime, &sql, &["org", "c"]), expected, "{place}, max");

                let orgs: BTreeSet<_> = found.iter().filter_map(|row| row.deep_org).collect();
                let count = |test: Test| found.iter().filter(|row| test(row)).count().to_string();
                let expected = vec![vec![
                    orgs.first().unwrap_or(&"NULL").to_string(),
                    orgs.last().unwrap_or(&"NULL").to_string(),
                    orgs.len().to_string(),
                    count(|row| row.deep_n.is_some()),
                    count(|row| row.deep_org == Some("p")),
                    // A stored NULL is in the list, a row without the field
                    // is not.
                    count(|row| row.stored),
                ]];
                let sql = format!(
                    "SELECT MIN(deep.org) AS lo, MAX(deep.org) AS hi, COUNT(DISTINCT deep.org) AS d, COUNT(deep.n) AS n, SUM(CASE WHEN deep.org = 'p' THEN 1 ELSE 0 END) AS p, ARRAY_AGG(deep.org) AS l FROM {table} WHERE {condition}"
                );
                assert_eq!(
                    ask(&runtime, &sql, &["lo", "hi", "d", "n", "p", "l"]),
                    expected,
                    "{place}"
                );
            }
        }
    }
}
