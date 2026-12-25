//! `EXISTS` with groups of the inner rows finds what the walk over all rows finds.

use super::masking::tests::{as_user, seen, setup_auth_runtime};
use crate::auth::Role;
use crate::runtime::RedDBRuntime;
use std::cell::Cell;

thread_local! {
    /// Every test of an outer row walks, as without groups.
    pub(super) static WALK: Cell<bool> = const { Cell::new(false) };
    /// The inner rows that `EXISTS` has looked at.
    pub(super) static ROWS_TESTED: Cell<u64> = const { Cell::new(0) };
}

const ROWS: usize = 40;

/// A column of each type with two values that both tables have and one that
/// only the outer table has.
const COLUMNS: [(&str, &str, [&str; 3]); 14] = [
    ("c_int", "INTEGER", ["1", "2", "3"]),
    ("c_big", "BIGINT", ["1", "9007199254740993", "3"]),
    ("c_uint", "UNSIGNED", ["1", "2", "3"]),
    ("c_float", "FLOAT", ["1.0", "2.5", "3.0"]),
    ("c_decimal", "DECIMAL", ["1", "2.5", "3"]),
    ("c_text", "TEXT", ["'1'", "'a'", "'A'"]),
    ("c_bool", "BOOLEAN", ["true", "true", "false"]),
    (
        "c_date",
        "DATE",
        ["'2026-01-01'", "'2026-01-02'", "'2026-01-03'"],
    ),
    (
        "c_time",
        "TIMESTAMP",
        [
            "'2026-01-01 00:00:00'",
            "'2026-01-02 00:00:00'",
            "'2026-01-03 00:00:00'",
        ],
    ),
    (
        "c_uuid",
        "UUID",
        [
            "'00000000-0000-4000-8000-000000000001'",
            "'00000000-0000-4000-8000-000000000002'",
            "'00000000-0000-4000-8000-000000000003'",
        ],
    ),
    (
        "c_uuid_text",
        "TEXT",
        [
            "'00000000-0000-4000-8000-000000000001'",
            "'00000000000040008000000000000002'",
            "'x'",
        ],
    ),
    ("c_email", "EMAIL", ["'a@b.cd'", "'e@f.gh'", "'i@j.kl'"]),
    ("c_email_text", "TEXT", ["'a@b.cd'", "'E@F.GH'", "'i@j.kl'"]),
    ("c_enum", "ENUM('a', 'b', 'c')", ["'a'", "'b'", "'c'"]),
];

fn run(runtime: &RedDBRuntime, statement: &str) -> Result<String, String> {
    runtime
        .execute_query(statement)
        .map(|result| seen(&result))
        .map_err(|error| error.to_string())
}

fn ok(runtime: &RedDBRuntime, statement: &str) -> String {
    run(runtime, statement).unwrap_or_else(|error| panic!("{statement}: {error}"))
}

fn count(work: impl FnOnce() -> Result<String, String>) -> (Result<String, String>, u64) {
    ROWS_TESTED.with(|rows| rows.set(0));
    let result = work();
    (result, ROWS_TESTED.with(Cell::get))
}

/// `select` with the walk and with groups: both answers are the same. The rows
/// that each of them looked at.
fn both_ways(runtime: &RedDBRuntime, user: Option<&str>, select: &str) -> (String, u64, u64) {
    // The two texts differ, so that no kept answer is compared with itself.
    let ask = |limit: u32| {
        let statement = format!("{select} LIMIT {limit}");
        match user {
            Some(user) => as_user(user, Role::Write, || run(runtime, &statement)),
            None => run(runtime, &statement),
        }
    };
    WALK.with(|walk| walk.set(true));
    let (walked, all) = count(|| ask(100_001));
    WALK.with(|walk| walk.set(false));
    let (grouped, some) = count(|| ask(100_002));
    assert_eq!(walked, grouped, "{select}");
    (walked.unwrap_or_else(|error| error), all, some)
}

fn fill(runtime: &RedDBRuntime, table: &str, places: [Option<usize>; 4]) {
    let declared: Vec<String> = COLUMNS
        .iter()
        .map(|(name, kind, _)| format!("{name} {kind}"))
        .collect();
    let names: Vec<&str> = COLUMNS.iter().map(|(name, _, _)| *name).collect();
    ok(
        runtime,
        &format!(
            "CREATE TABLE {table} (id INTEGER PRIMARY KEY, {})",
            declared.join(", ")
        ),
    );
    for id in 0..ROWS {
        let values: Vec<&str> = COLUMNS
            .iter()
            .map(|(_, _, values)| places[id % 4].map_or("NULL", |place| values[place]))
            .collect();
        ok(
            runtime,
            &format!(
                "INSERT INTO {table} (id, {}) VALUES ({id}, {})",
                names.join(", "),
                values.join(", ")
            ),
        );
    }
}

fn runtime() -> RedDBRuntime {
    RedDBRuntime::in_memory().expect("runtime")
}

/// Every type compared with every other one, `NULL` on both sides.
#[test]
fn every_pair_of_types_finds_the_same_rows() {
    let runtime = runtime();
    fill(&runtime, "inside", [Some(0), Some(1), Some(0), None]);
    fill(&runtime, "outside", [Some(0), Some(1), Some(2), None]);
    let mut fewer = Vec::new();
    for (inner, _, _) in COLUMNS {
        for (outer, _, _) in COLUMNS {
            for not in ["", "NOT "] {
                let (_, all, some) = both_ways(
                    &runtime,
                    None,
                    &format!(
                        "SELECT id FROM outside WHERE {not}EXISTS (SELECT 1 FROM inside \
                         WHERE inside.{inner} = outside.{outer}) ORDER BY id"
                    ),
                );
                assert!(some <= all, "{inner} {outer}: {some} rows instead of {all}");
                if some < all && not.is_empty() {
                    fewer.push((inner, outer));
                }
            }
        }
    }
    // The groups were used, or this test has compared the walk with itself.
    for column in [
        "c_int",
        "c_big",
        "c_uint",
        "c_text",
        "c_uuid",
        "c_uuid_text",
    ] {
        assert!(fewer.contains(&(column, column)), "{column}: {fewer:?}");
    }
    for pair in [("c_int", "c_big"), ("c_big", "c_uint"), ("c_uint", "c_int")] {
        assert!(fewer.contains(&pair), "{pair:?}: {fewer:?}");
    }
}

/// One field of a document collection holds numbers, text, a list, NULL and
/// nothing at all.
#[test]
fn a_field_of_many_types_walks() {
    let runtime = runtime();
    ok(&runtime, "CREATE DOCUMENT inside");
    ok(
        &runtime,
        "CREATE TABLE outside (id INTEGER PRIMARY KEY, n INTEGER, t TEXT, f FLOAT)",
    );
    for id in 0..ROWS {
        let field = [
            r#","v":1"#,
            r#","v":2.0"#,
            r#","v":"3""#,
            r#","v":null"#,
            r#","v":[2]"#,
            "",
        ][id % 6];
        ok(
            &runtime,
            &format!(r#"INSERT INTO inside DOCUMENT VALUES ({{"id":{id},"w":{id}{field}}})"#),
        );
    }
    for id in 0..4 {
        ok(
            &runtime,
            &format!("INSERT INTO outside (id, n, t, f) VALUES ({id}, {id}, '{id}', {id}.0)"),
        );
    }
    for outer in ["n", "t", "f"] {
        for inner in ["v", "w"] {
            let (_, all, some) = both_ways(
                &runtime,
                None,
                &format!(
                    "SELECT id FROM outside WHERE EXISTS (SELECT 1 FROM inside i \
                     WHERE i.{inner} = outside.{outer}) ORDER BY id"
                ),
            );
            if inner == "v" {
                assert_eq!(some, all, "{outer}");
            }
        }
    }
}

fn two_tables(runtime: &RedDBRuntime) {
    ok(
        runtime,
        "CREATE TABLE inside (id INTEGER PRIMARY KEY, ref INTEGER, side INTEGER, owner TEXT)",
    );
    ok(
        runtime,
        "CREATE TABLE outside (id INTEGER PRIMARY KEY, ref INTEGER, side INTEGER)",
    );
    for id in 0..100 {
        let owner = ["ana", "writer"][id % 2];
        ok(
            runtime,
            &format!(
                "INSERT INTO inside (id, ref, side, owner) VALUES ({id}, {}, {}, '{owner}')",
                id / 4,
                id % 3
            ),
        );
        ok(
            runtime,
            &format!(
                "INSERT INTO outside (id, ref, side) VALUES ({id}, {}, {})",
                id / 2,
                id % 5
            ),
        );
    }
}

/// Other conditions, `OFFSET`, two subqueries on one table and a view.
#[test]
fn every_shape_finds_the_same_rows() {
    let runtime = runtime();
    two_tables(&runtime);
    ok(
        &runtime,
        "CREATE VIEW shown AS SELECT ref, side FROM inside WHERE id < 80",
    );
    ok(
        &runtime,
        "CREATE VIEW counted AS SELECT id, MAX(ref) AS ref FROM inside GROUP BY id",
    );
    let key = "i.ref = outside.ref";
    for (inner, uses) in [
        (format!("inside i WHERE {key}"), true),
        (
            format!("inside i WHERE outside.ref = i.ref AND i.side = 1"),
            true,
        ),
        (
            format!("inside i WHERE i.side = outside.side AND {key}"),
            true,
        ),
        (format!("inside i WHERE {key} OFFSET 2"), true),
        (
            format!("inside i WHERE {key} AND i.side = 1 OFFSET 1"),
            true,
        ),
        (format!("shown i WHERE {key}"), true),
        (format!("counted i WHERE {key}"), true),
        // No condition that every row must pass with `=`.
        (format!("inside i WHERE {key} OR i.side = 1"), false),
        (format!("inside i WHERE NOT ({key})"), false),
        ("inside i WHERE i.ref > outside.ref".to_string(), false),
        ("inside i WHERE i.ref + 0 = outside.ref".to_string(), false),
        ("inside i WHERE i.side = 7".to_string(), false),
    ] {
        for not in ["", "NOT "] {
            let select = format!(
                "SELECT id FROM outside WHERE {not}EXISTS (SELECT 1 FROM {inner}) ORDER BY id"
            );
            let (_, all, some) = both_ways(&runtime, None, &select);
            if uses {
                assert!(some * 4 < all, "{select}: {some} rows instead of {all}");
            } else {
                assert_eq!(some, all, "{select}");
            }
        }
    }
    let two = "SELECT id FROM outside WHERE EXISTS (SELECT 1 FROM inside i WHERE i.ref = outside.ref) \
               AND NOT EXISTS (SELECT 1 FROM inside i WHERE i.id = outside.id AND i.side = 2) ORDER BY id";
    let (found, _, _) = both_ways(&runtime, None, two);
    // ref runs to 24 inside: ids 0 to 49 outside, without the third of side 2.
    let wanted: String = (0..50)
        .filter(|id| id % 3 != 2)
        .map(|id| format!("id={id} "))
        .collect();
    assert_eq!(
        found.split_whitespace().collect::<Vec<_>>(),
        wanted.split_whitespace().collect::<Vec<_>>()
    );
}

/// The row policy of the inner table hides the same rows.
#[test]
fn a_row_policy_hides_the_same_rows() {
    let (runtime, _auth) = setup_auth_runtime();
    as_user("admin", Role::Admin, || {
        two_tables(&runtime);
        for statement in [
            "GRANT SELECT ON TABLE inside TO writer",
            "GRANT SELECT, DELETE ON TABLE outside TO writer",
            "CREATE POLICY own ON inside USING (owner = CURRENT_USER())",
            "ALTER TABLE inside ENABLE ROW LEVEL SECURITY",
        ] {
            ok(&runtime, statement);
        }
    });
    let select = "SELECT id FROM outside WHERE EXISTS (SELECT 1 FROM inside i WHERE i.id = outside.id) ORDER BY id";
    let (found, all, some) = both_ways(&runtime, Some("writer"), select);
    assert!(some * 4 < all, "{some} rows instead of {all}");
    let wanted: Vec<String> = (0..100)
        .filter(|id| id % 2 == 1)
        .map(|id| format!("id={id}"))
        .collect();
    assert_eq!(found.split_whitespace().collect::<Vec<_>>(), wanted);
}

/// `DELETE` removes the same rows.
#[test]
fn a_delete_removes_the_same_rows() {
    let left = |walk: bool| {
        let runtime = runtime();
        two_tables(&runtime);
        WALK.with(|flag| flag.set(walk));
        let (_, rows) = count(|| {
            run(
                &runtime,
                "DELETE FROM outside WHERE EXISTS (SELECT 1 FROM inside i \
                 WHERE i.ref = outside.ref AND i.side = outside.side)",
            )
        });
        WALK.with(|flag| flag.set(false));
        (ok(&runtime, "SELECT id FROM outside ORDER BY id"), rows)
    };
    let ((walked, all), (grouped, some)) = (left(true), left(false));
    assert_eq!(walked, grouped);
    assert!(some * 4 < all, "{some} rows instead of {all}");
}
