//! `SEARCH SPATIAL` answers only what a `SELECT` of the same caller would.

use std::sync::Arc;

use super::execution_context::{clear_current_tenant, set_current_tenant};
use super::masking::tests::{as_user, setup_auth_runtime};
use super::{RedDBRuntime, RuntimeQueryResult};
use crate::auth::enforcement_mode::PolicyEnforcementMode;
use crate::auth::policies::Policy;
use crate::auth::store::{AuthStore, PrincipalRef};
use crate::auth::{Role, UserId};

/// All four find the three rows of [`fill`].
const SEARCHES: [&str; 4] = [
    "SEARCH SPATIAL RADIUS -23.42 -46.47 50 COLLECTION {t} COLUMN {c}",
    "SEARCH SPATIAL BBOX -24 -47 -23 -46 COLLECTION {t} COLUMN {c}",
    "SEARCH SPATIAL WITHIN POLYGON ((-24 -47), (-24 -46), (-23 -46), (-23 -47)) COLLECTION {t} COLUMN {c}",
    "SEARCH SPATIAL NEAREST -23.42 -46.47 K 9 COLLECTION {t} COLUMN {c}",
];

const OWN: &str = "SEARCH SPATIAL BBOX -23.425 -47 -23.405 -46 COLLECTION {t} COLUMN loc";

fn search(template: &str, table: &str, column: &str) -> String {
    template.replace("{t}", table).replace("{c}", column)
}

fn run(runtime: &RedDBRuntime, user: &str, sql: &str) -> Result<RuntimeQueryResult, String> {
    let role = match user {
        "admin" => Role::Admin,
        _ => Role::Write,
    };
    as_user(user, role, || runtime.execute_query(sql)).map_err(|error| error.to_string())
}

fn ok(runtime: &RedDBRuntime, user: &str, sql: &str) -> RuntimeQueryResult {
    run(runtime, user, sql).unwrap_or_else(|error| panic!("{user} {sql}: {error}"))
}

/// The rows of an answer, in one order for all four forms.
fn ids(result: &RuntimeQueryResult) -> Vec<String> {
    let records = result.result.records.iter();
    let mut ids: Vec<_> = records
        .map(|record| record.get("entity_id").expect("entity_id").to_string())
        .collect();
    ids.sort();
    ids
}

/// Two rows of `writer` and one of somebody else, in four collections:
/// tables and documents, each with and without an index of the position.
fn fill(runtime: &RedDBRuntime) -> [&'static str; 4] {
    let tables = ["spots", "spots_h3", "docs", "docs_h3"];
    for table in tables {
        let documents = table.starts_with("docs");
        ok(
            runtime,
            "admin",
            &match documents {
                true => format!("CREATE DOCUMENT {table}"),
                false => format!(
                    "CREATE TABLE {table} (n INT PRIMARY KEY, owner TEXT, loc GEOPOINT, base GEOPOINT)"
                ),
            },
        );
        for (n, owner) in [(1, "writer"), (2, "writer"), (3, "boss")] {
            ok(
                runtime,
                "admin",
                &match documents {
                    true => format!(
                        r#"INSERT INTO {table} DOCUMENT VALUES ({{"n":{n},"owner":"{owner}","loc":{{"lat":-23.4{n},"lon":-46.47}},"base":{{"lat":10.5,"lon":20.5}}}})"#
                    ),
                    false => format!(
                        "INSERT INTO {table} (n, owner, loc, base) VALUES ({n}, '{owner}', '-23.4{n},-46.47', '10.5,20.5')"
                    ),
                },
            );
        }
        if table.ends_with("_h3") {
            let sql = format!("CREATE INDEX {table}_loc ON {table} (loc) USING H3 (7)");
            ok(runtime, "admin", &sql);
        }
    }
    tables
}

fn attach(auth: &Arc<AuthStore>, user: &str, statements: &str) {
    auth.create_user(user, "p", Role::Write).expect("user");
    let policy = format!(r#"{{"id":"{user}","version":1,"statements":[{statements}]}}"#);
    auth.put_policy(Policy::from_json_str(&policy).expect("policy"))
        .expect("store policy");
    auth.attach_policy(PrincipalRef::User(UserId::platform(user)), user)
        .expect("attach policy");
}

#[test]
fn a_row_policy_hides_rows_from_each_form() {
    let (runtime, _auth) = setup_auth_runtime();
    let tables = fill(&runtime);
    ok(&runtime, "admin", "CREATE TABLE owners (name TEXT)");
    ok(
        &runtime,
        "admin",
        "INSERT INTO owners (name) VALUES ('writer')",
    );
    for table in tables {
        let own = ids(&ok(&runtime, "writer", &search(OWN, table, "")));
        assert_eq!(own.len(), 2, "{table}");
        for template in SEARCHES {
            let sql = search(template, table, "loc");
            assert_eq!(ids(&ok(&runtime, "writer", &sql)).len(), 3, "{sql}");
        }
        for policy in [
            "owner = CURRENT_USER()",
            "owner IN (SELECT name FROM owners)",
        ] {
            for sql in [
                format!("CREATE POLICY own ON {table} USING ({policy})"),
                format!("ALTER TABLE {table} ENABLE ROW LEVEL SECURITY"),
            ] {
                ok(&runtime, "admin", &sql);
            }
            for template in SEARCHES {
                let sql = search(template, table, "loc");
                let found = ids(&ok(&runtime, "writer", &sql));
                assert_eq!(found, own, "{policy}: {sql}");
            }
            // The nearest row is hidden: the next one takes its place.
            let nearest =
                format!("SEARCH SPATIAL NEAREST -23.43 -46.47 K 1 COLLECTION {table} COLUMN loc");
            let found = ids(&ok(&runtime, "writer", &nearest));
            assert_eq!(found.len(), 1, "{policy}: {nearest}");
            assert!(own.contains(&found[0]), "{policy}: {nearest}");
            for sql in [
                format!("DROP POLICY own ON {table}"),
                format!("ALTER TABLE {table} DISABLE ROW LEVEL SECURITY"),
            ] {
                ok(&runtime, "admin", &sql);
            }
        }
    }
}

#[test]
fn each_form_shows_only_the_rows_of_the_tenant() {
    let (runtime, _auth) = setup_auth_runtime();
    for table in fill(&runtime) {
        let own = ids(&ok(&runtime, "writer", &search(OWN, table, "")));
        let sql = format!("ALTER TABLE {table} ENABLE TENANCY ON (owner)");
        ok(&runtime, "admin", &sql);
        for template in SEARCHES {
            let sql = search(template, table, "loc");
            set_current_tenant("writer".to_string());
            let found = run(&runtime, "writer", &sql);
            set_current_tenant("nobody".to_string());
            let none = run(&runtime, "writer", &sql);
            clear_current_tenant();
            assert_eq!(ids(&found.expect(&sql)), own, "{sql}");
            assert!(ids(&none.expect(&sql)).is_empty(), "{sql}");
        }
    }
}

#[test]
fn each_form_needs_the_right_to_the_table_and_the_column() {
    let (runtime, auth) = setup_auth_runtime();
    let tables = fill(&runtime);
    let all = r#"{"effect":"allow","actions":["*"],"resources":["*"]}"#;
    let deny = |resource: &str| {
        format!(r#"{all},{{"effect":"deny","actions":["select"],"resources":["{resource}"]}}"#)
    };
    attach(&auth, "free", all);
    attach(
        &auth,
        "elsewhere",
        r#"{"effect":"allow","actions":["select"],"resources":["table:other","collection:other"]}"#,
    );
    attach(&auth, "no_loc", &deny("column:*.loc"));
    attach(&auth, "no_base", &deny("column:*.base"));
    auth.set_enforcement_mode(PolicyEnforcementMode::PolicyOnly);
    for table in tables {
        for template in SEARCHES {
            let sql = search(template, table, "loc");
            for user in ["free", "no_base"] {
                assert_eq!(ids(&ok(&runtime, user, &sql)).len(), 3, "{user} {sql}");
            }
            for user in ["elsewhere", "no_loc"] {
                let error = run(&runtime, user, &sql).expect_err(&sql);
                assert!(error.contains("denie"), "{user} {sql}: {error}");
            }
            // A column that is missing doesn't lead to the denied one, and a
            // longer name doesn't get past the denial.
            for column in ["zz", "zz.loc", "body.loc"] {
                let sql = search(template, table, column);
                let found = run(&runtime, "no_loc", &sql).map(|result| ids(&result));
                assert!(
                    found.as_ref().map_or(true, Vec::is_empty),
                    "{sql}: {found:?}"
                );
            }
        }
    }
}

#[test]
fn a_masked_position_is_refused() {
    let (runtime, auth) = setup_auth_runtime();
    auth.create_user("trusted", "p", Role::Write)
        .expect("trusted");
    for sql in [
        "CREATE TABLE homes (n INT PRIMARY KEY, loc GEOPOINT MASKED WITH NULL, base GEOPOINT)",
        "INSERT INTO homes (n, loc, base) VALUES (1, '-23.41,-46.47', '10.5,20.5')",
        "GRANT UNMASK (loc) ON TABLE homes TO trusted",
    ] {
        ok(&runtime, "admin", sql);
    }
    for template in SEARCHES {
        let sql = search(template, "homes", "loc");
        let error = run(&runtime, "writer", &sql).expect_err(&sql);
        assert!(error.contains("masked for you"), "{sql}: {error}");
        assert_eq!(ids(&ok(&runtime, "trusted", &sql)).len(), 1, "{sql}");
        // Without the named column, the masked position doesn't stand in.
        let sql = search(template, "homes", "zz");
        assert!(ids(&ok(&runtime, "writer", &sql)).is_empty(), "{sql}");
    }
    let base = "SEARCH SPATIAL RADIUS 10.5 20.5 1 COLLECTION homes COLUMN base";
    assert_eq!(ids(&ok(&runtime, "writer", base)).len(), 1);
}

/// The notice about missing positions doesn't tell that there are other rows.
#[test]
fn the_notice_counts_only_visible_rows() {
    let (runtime, _auth) = setup_auth_runtime();
    for sql in [
        "CREATE TABLE bare (n INT PRIMARY KEY, owner TEXT, loc GEOPOINT)",
        "INSERT INTO bare (n, owner) VALUES (1, 'boss')",
    ] {
        ok(&runtime, "admin", sql);
    }
    let with_notice = [SEARCHES[0], SEARCHES[1], SEARCHES[3]];
    let notice = |template| ok(&runtime, "writer", &search(template, "bare", "loc")).notice;
    for template in with_notice {
        assert!(notice(template).is_some(), "{template}");
    }
    for sql in [
        "CREATE POLICY own ON bare USING (owner = CURRENT_USER())",
        "ALTER TABLE bare ENABLE ROW LEVEL SECURITY",
    ] {
        ok(&runtime, "admin", sql);
    }
    for template in with_notice {
        assert_eq!(notice(template), None, "{template}");
    }
}

/// Of two positions in a row, the named column decides.
#[test]
fn the_named_position_is_the_one_that_is_searched() {
    let (runtime, _auth) = setup_auth_runtime();
    for table in fill(&runtime) {
        for (column, expected) in [("loc", 0), ("base", 3)] {
            let sql =
                format!("SEARCH SPATIAL RADIUS 10.5 20.5 1 COLLECTION {table} COLUMN {column}");
            assert_eq!(ids(&ok(&runtime, "writer", &sql)).len(), expected, "{sql}");
        }
    }
}
