//! A cached answer belongs to the user and tenant who got it, and it ends when
//! their rights change.
use reddb_server::auth::{
    enforcement_mode::PolicyEnforcementMode, policies::Policy, store::PrincipalRef, AuthConfig,
    AuthStore, Role, UserId,
};
use reddb_server::runtime::mvcc::{
    clear_current_auth_identity, clear_current_tenant, set_current_auth_identity,
    set_current_tenant,
};
use reddb_server::{RedDBOptions, RedDBRuntime};
use std::sync::Arc;

type Caller = (Option<&'static str>, &'static str, Role);

const ROOT: Caller = (None, "root", Role::Admin);
const ANA: Caller = (None, "ana", Role::Write);
const SECRET: &str = "SECRET77";

/// The records as text, or the error.
fn run(runtime: &RedDBRuntime, caller: Option<Caller>, sql: &str) -> Result<String, String> {
    struct Reset;
    impl Drop for Reset {
        fn drop(&mut self) {
            clear_current_auth_identity();
            clear_current_tenant();
        }
    }
    let _reset = Reset;
    if let Some((tenant, user, role)) = caller {
        set_current_auth_identity(user.to_string(), role);
        if let Some(tenant) = tenant {
            set_current_tenant(tenant.to_string());
        }
    }
    match runtime.execute_query(sql) {
        Ok(result) => Ok(format!("{:?}", result.result.records)),
        Err(error) => Err(error.to_string()),
    }
}

fn runtime(setup: &[&str]) -> RedDBRuntime {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    for sql in setup {
        run(&runtime, None, sql).unwrap_or_else(|error| panic!("{sql}: {error}"));
    }
    runtime
}

const ROWS: &[&str] = &[
    "CREATE TABLE t (id INT, owner TEXT, org TEXT, val TEXT)",
    "INSERT INTO t (id, owner, org, val) VALUES (1, 'ana', 'acme', 'FIRST-ROW'), (2, 'bia', 'globex', 'SECOND-ROW')",
    "CREATE TABLE notes (n_id INT, note TEXT)",
    "INSERT INTO notes (n_id, note) VALUES (1, 'FIRST-ROW'), (2, 'SECOND-ROW')",
    "CREATE DOCUMENT d",
    "INSERT INTO d DOCUMENT VALUES ({owner:'ana', org:'acme', val:'FIRST-ROW'})",
    "INSERT INTO d DOCUMENT VALUES ({owner:'bia', org:'globex', val:'SECOND-ROW'})",
    "CREATE GRAPH g",
    "INSERT INTO g NODE (label, node_type, owner, org, val) VALUES ('a', 'Host', 'ana', 'acme', 'FIRST-ROW')",
    "INSERT INTO g NODE (label, node_type, owner, org, val) VALUES ('b', 'Host', 'bia', 'globex', 'SECOND-ROW')",
    "CREATE VIEW mine AS SELECT val FROM t",
];

const READS: &[&str] = &[
    "SELECT val FROM t",
    "SELECT val FROM t WHERE id > 0 ORDER BY id",
    "SELECT MAX(val) AS v FROM t",
    "SELECT owner, COUNT(*) AS n, MIN(val) AS v FROM t GROUP BY owner",
    "SELECT a.val FROM t a JOIN notes n ON a.id = n.n_id",
    "SELECT q.val FROM (SELECT val FROM t) q",
    "WITH q AS (SELECT val FROM t) SELECT val FROM q",
    "SELECT note FROM notes WHERE n_id IN (SELECT id FROM t)",
    "SELECT val FROM mine",
    "SELECT val FROM d",
    "MATCH (a:Host) RETURN a.val",
];

#[test]
fn a_cached_answer_stays_with_its_user_and_tenant() {
    let cases: [(&str, [Caller; 2]); 2] = [
        ("owner = CURRENT_USER()", [ANA, (None, "bia", Role::Write)]),
        (
            "org = CURRENT_TENANT()",
            [
                (Some("acme"), "ana", Role::Write),
                (Some("globex"), "ana", Role::Write),
            ],
        ),
    ];
    for (using, [first, second]) in cases {
        let mut setup: Vec<String> = ROWS.iter().map(|sql| sql.to_string()).collect();
        for collection in ["t", "d", "g"] {
            setup.push(format!("CREATE POLICY own ON {collection} USING ({using})"));
            setup.push(format!(
                "ALTER TABLE {collection} ENABLE ROW LEVEL SECURITY"
            ));
        }
        let setup: Vec<&str> = setup.iter().map(String::as_str).collect();
        let runtime = runtime(&setup);
        let hits = runtime.result_cache_metrics().0;
        for sql in READS {
            // Twice each, so the second answer can come from the cache.
            for (caller, own, other) in [
                (first, "FIRST-ROW", "SECOND-ROW"),
                (first, "FIRST-ROW", "SECOND-ROW"),
                (second, "SECOND-ROW", "FIRST-ROW"),
                (second, "SECOND-ROW", "FIRST-ROW"),
                (first, "FIRST-ROW", "SECOND-ROW"),
            ] {
                let seen = run(&runtime, Some(caller), sql).expect(sql);
                assert!(
                    seen.contains(own) && !seen.contains(other),
                    "{using}: {caller:?}: {sql}: {seen}"
                );
            }
        }
        assert!(
            runtime.result_cache_metrics().0 > hits,
            "{using}: no answer came from the cache, so this test proves nothing"
        );
    }
}

/// `WITHIN` is taken off before the statement runs, so two callers whom it
/// names send the same text.
#[test]
fn a_cached_answer_stays_with_the_user_and_role_named_by_within() {
    for (using, named) in [
        ("owner = CURRENT_USER()", ["USER 'ana'", "USER 'bia'"]),
        (
            "owner = CURRENT_ROLE()",
            ["USER 'x' AS ROLE 'ana'", "USER 'x' AS ROLE 'bia'"],
        ),
    ] {
        let mut setup: Vec<String> = ROWS.iter().map(|sql| sql.to_string()).collect();
        for collection in ["t", "d", "g"] {
            setup.push(format!("CREATE POLICY own ON {collection} USING ({using})"));
            setup.push(format!(
                "ALTER TABLE {collection} ENABLE ROW LEVEL SECURITY"
            ));
        }
        let setup: Vec<&str> = setup.iter().map(String::as_str).collect();
        let runtime = runtime(&setup);
        let hits = runtime.result_cache_metrics().0;
        for sql in READS {
            for (named, own, other) in [
                (named[0], "FIRST-ROW", "SECOND-ROW"),
                (named[0], "FIRST-ROW", "SECOND-ROW"),
                (named[1], "SECOND-ROW", "FIRST-ROW"),
                (named[1], "SECOND-ROW", "FIRST-ROW"),
                ("", "", "-ROW"),
                (named[0], "FIRST-ROW", "SECOND-ROW"),
            ] {
                let sql = format!("WITHIN TENANT 'acme' {named} {sql}");
                let seen = run(&runtime, Some(ROOT), &sql).expect(&sql);
                assert!(
                    seen.contains(own) && !seen.contains(other),
                    "{using}: {sql}: {seen}"
                );
            }
        }
        assert!(
            runtime.result_cache_metrics().0 > hits,
            "{using}: no answer came from the cache, so this test proves nothing"
        );
    }
}

/// The key of a cached answer holds the text of the statement and the caller.
/// Both are kept apart, whatever the text contains.
#[test]
fn every_caller_has_its_own_cached_answers() {
    for with_store in [false, true] {
        let runtime = runtime(ROWS);
        if with_store {
            runtime.set_auth_store(Arc::new(AuthStore::new(AuthConfig::default())));
        }
        let sql = "SELECT val FROM t WHERE id = 1";
        for (tenant, user, role) in [
            (None, "ana", Role::Write),
            (None, "root", Role::Admin),
            (Some("acme"), "ana", Role::Write),
        ] {
            let caller = Some((tenant, user, role));
            let hits = runtime.result_cache_metrics().0;
            for _ in 0..2 {
                run(&runtime, caller, sql).expect(sql);
            }
            assert!(
                runtime.result_cache_metrics().0 > hits,
                "{caller:?}: control"
            );
            let principal = Some(UserId::platform(user));
            let today = format!("\u{1e}{:?}", (principal, tenant, Some((user, role))));
            let tenant = tenant.unwrap_or_default();
            for tail in [
                format!("{today}\u{1e}None"),
                today,
                format!("\u{1e}{tenant}\u{1e}{user}|{role:?}"),
                format!("\u{1e}{tenant}\u{1e}{user}|{role:?}\u{1e}None"),
                format!("\u{1e}{tenant}\u{1e}{user}|{role:?}\u{1e}\u{1e}"),
            ] {
                for head in [String::new(), format!("{}\u{1e}", sql.len())] {
                    let imitation = format!("{head}{sql}{tail}");
                    // A text that starts with a number can count as a
                    // question that finds nothing.
                    let answer = run(&runtime, None, &imitation);
                    assert!(
                        !answer.as_ref().is_ok_and(|rows| rows.contains("-ROW")),
                        "{caller:?}: {imitation:?}: {answer:?}"
                    );
                }
            }
        }
    }
}

/// `ana` may read everything until the change.
fn with_rights(mode: PolicyEnforcementMode, grants: &[&str]) -> RedDBRuntime {
    let runtime = runtime(&[
        "CREATE TABLE pay (id INT, salary TEXT)",
        "INSERT INTO pay (id, salary) VALUES (1, 'SECRET77')",
        "CREATE TABLE block (b_id INT)",
        "CREATE DOCUMENT files",
        "INSERT INTO files DOCUMENT VALUES ({id:1, salary:'SECRET77'})",
    ]);
    let store = Arc::new(AuthStore::new(AuthConfig::default()));
    for (_, user, role) in [ROOT, ANA] {
        store.create_user(user, "p", role).expect("user");
    }
    store.set_enforcement_mode(mode);
    if mode == PolicyEnforcementMode::PolicyOnly {
        let all = r#"{"id":"root","version":1,"statements":[{"effect":"allow","actions":["*"],"resources":["*"]}]}"#;
        let all = Policy::from_json_str(all).expect("policy");
        store.put_policy(all).expect("put");
        let root = PrincipalRef::User(UserId::platform("root"));
        store.attach_policy(root, "root").expect("attach");
    }
    runtime.set_auth_store(store);
    for sql in grants {
        change(&runtime, sql);
    }
    runtime
}

fn change(runtime: &RedDBRuntime, sql: &str) {
    run(runtime, Some(ROOT), sql).unwrap_or_else(|error| panic!("{sql}: {error}"));
}

const ALL: &str = r#"CREATE POLICY 'all' AS '{"id":"all","version":1,"statements":[{"effect":"allow","actions":["select"],"resources":["database:*","table:*","collection:*"]}]}'"#;
const ATTACH: &str = "ATTACH POLICY 'all' TO USER ana";
const TABLE: &str = "SELECT salary FROM pay";

#[test]
fn a_change_of_rights_counts_on_the_next_read() {
    use PolicyEnforcementMode::{LegacyRbac, PolicyOnly};
    let no_salary = r#"CREATE POLICY 'less' AS '{"id":"less","version":1,"statements":[{"effect":"deny","actions":["select"],"resources":["column:pay.salary"]}]}'"#;
    let nothing = r#"CREATE POLICY 'all' AS '{"id":"all","version":1,"statements":[{"effect":"allow","actions":["select"],"resources":["table:block"]}]}'"#;
    let by_policy: &[&str] = &[ALL, ATTACH];
    let by_grant: &[&str] = &["GRANT SELECT ON TABLE pay TO ana"];
    let cases: &[(PolicyEnforcementMode, &[&str], &str, &[&str])] = &[
        (
            PolicyOnly,
            by_policy,
            TABLE,
            &["DETACH POLICY 'all' FROM USER ana"],
        ),
        (PolicyOnly, by_policy, TABLE, &["DROP POLICY 'all'"]),
        (PolicyOnly, by_policy, TABLE, &[nothing]),
        (
            PolicyOnly,
            by_policy,
            TABLE,
            &[no_salary, "ATTACH POLICY 'less' TO USER ana"],
        ),
        (
            LegacyRbac,
            by_grant,
            TABLE,
            &["REVOKE SELECT ON TABLE pay FROM ana"],
        ),
        // A first row policy, and a stricter one in its place.
        (
            PolicyOnly,
            by_policy,
            TABLE,
            &[
                "CREATE POLICY none ON pay USING (id = 99)",
                "ALTER TABLE pay ENABLE ROW LEVEL SECURITY",
            ],
        ),
        (
            PolicyOnly,
            &[
                ALL,
                ATTACH,
                "CREATE POLICY open ON pay USING (id = 1)",
                "ALTER TABLE pay ENABLE ROW LEVEL SECURITY",
            ],
            TABLE,
            &["DROP POLICY open ON pay"],
        ),
        // The policy stays, and the table that it reads changes.
        (
            PolicyOnly,
            &[
                ALL,
                ATTACH,
                "CREATE POLICY listed ON pay USING (id NOT IN (SELECT b_id FROM block))",
                "ALTER TABLE pay ENABLE ROW LEVEL SECURITY",
            ],
            TABLE,
            &["INSERT INTO block (b_id) VALUES (1)"],
        ),
        // A new mask on a field that already has values.
        (
            PolicyOnly,
            by_policy,
            "SELECT salary FROM files",
            &["ALTER TABLE files ADD COLUMN salary TEXT MASKED WITH DEFAULT"],
        ),
        (
            LegacyRbac,
            &[
                "GRANT SELECT ON TABLE files TO ana",
                "ALTER TABLE files ADD COLUMN salary TEXT MASKED WITH DEFAULT",
                "GRANT UNMASK ON TABLE files TO ana",
            ],
            "SELECT salary FROM files",
            &["REVOKE UNMASK ON TABLE files FROM ana"],
        ),
    ];
    for (mode, grants, read, changes) in cases {
        let runtime = with_rights(*mode, grants);
        for _ in 0..3 {
            let seen = run(&runtime, Some(ANA), read);
            assert!(
                seen.as_ref().is_ok_and(|rows| rows.contains(SECRET)),
                "before {changes:?}: {seen:?}"
            );
        }
        for sql in *changes {
            change(&runtime, sql);
        }
        let seen = run(&runtime, Some(ANA), read);
        assert!(
            !format!("{seen:?}").contains(SECRET),
            "after {changes:?}: {seen:?}"
        );
    }
}
