//! A subquery shows its caller what the same SELECT shows on its own: with the
//! same rights, row policies and masks, whether it reads a table, a document
//! collection or a view over one of them.

use super::tests::{as_user, seen, setup_auth_runtime, RAW};
use crate::auth::policies::Policy;
use crate::auth::store::PrincipalRef;
use crate::auth::{Role, UserId};
use crate::runtime::RedDBRuntime;

const BOSS: &str = "boss@example.com";

/// Boss and Ana in `t`, and three views over it. `v_part` leaves `email` out.
const SOURCES: [(&str, &str); 4] = [
    ("t", ""),
    ("v_list", "SELECT n, name, email FROM t"),
    ("v_part", "SELECT n, name FROM t"),
    (
        "v_group",
        "SELECT n, name, MAX(email) AS email FROM t GROUP BY n, name",
    ),
];

const CREATE: [(&str, &str, &str); 2] = [
    (
        "table",
        "CREATE TABLE t (n INT PRIMARY KEY, name TEXT, email TEXT MASKED WITH EMAIL)",
        "INSERT INTO t (n, name, email) VALUES ({n}, '{name}', '{email}')",
    ),
    (
        "binary documents",
        "SET CONFIG storage.binary_document_body = true",
        r#"INSERT INTO t DOCUMENT VALUES ({"n":{n},"name":"{name}","email":"{email}"})"#,
    ),
];

const SIDE: &str = "INSERT INTO side (n, tag) VALUES (1, 'one'), (2, 'two'), (3, 'three')";

const POLICIES: [Option<&str>; 2] = [None, Some("email <> 'boss@example.com'")];

/// `trusted` sees `email`, `writer` sees its mask, `narrow` may not read
/// `email`, and `stranger` may not read `t`.
const USERS: [&str; 4] = ["trusted", "writer", "narrow", "stranger"];

/// What `narrow` and `stranger` may do: all but read these.
const DENIALS: [(&str, &str); 2] = [
    ("narrow", r#""column:t.email","column:t.body.email""#),
    ("stranger", r#""table:t","collection:t","column:t.*""#),
];

fn run(runtime: &RedDBRuntime, name: &str, statement: &str) -> Result<String, String> {
    let role = match name {
        "admin" => Role::Admin,
        _ => Role::Write,
    };
    as_user(name, role, || runtime.execute_query(statement))
        .map(|result| seen(&result))
        .map_err(|error| error.to_string())
}

fn ok(runtime: &RedDBRuntime, name: &str, statement: &str) -> String {
    run(runtime, name, statement).unwrap_or_else(|error| panic!("{name} {statement}: {error}"))
}

fn add_people(runtime: &RedDBRuntime, insert: &str) {
    for (n, name, email) in [(1, "Boss", BOSS), (2, "Ana", RAW)] {
        let insert = insert
            .replace("{n}", &n.to_string())
            .replace("{name}", name)
            .replace("{email}", email);
        ok(runtime, "admin", &insert);
    }
}

fn setup((_, create, insert): (&str, &str, &str), policy: Option<&str>) -> RedDBRuntime {
    let (runtime, auth) = setup_auth_runtime();
    for name in ["trusted", "narrow", "stranger"] {
        auth.create_user(name, &format!("{name}-pw"), Role::Write)
            .expect("create user");
    }
    ok(&runtime, "admin", create);
    if create.starts_with("SET") {
        ok(&runtime, "admin", "CREATE DOCUMENT t");
        ok(
            &runtime,
            "admin",
            "ALTER TABLE t ADD COLUMN email TEXT MASKED WITH EMAIL",
        );
    }
    add_people(&runtime, insert);
    for (view, select) in &SOURCES[1..] {
        ok(
            &runtime,
            "admin",
            &format!("CREATE VIEW {view} AS {select}"),
        );
    }
    for statement in [
        "CREATE TABLE side (n INT PRIMARY KEY, tag TEXT)",
        SIDE,
        "CREATE TABLE guess (n INT PRIMARY KEY, v TEXT)",
        &format!("INSERT INTO guess (n, v) VALUES (1, '{BOSS}'), (2, '{RAW}')"),
        "GRANT UNMASK (email) ON TABLE t TO trusted",
        "GRANT SELECT, DELETE ON TABLE t TO trusted",
        "GRANT SELECT, DELETE ON TABLE t TO writer",
    ] {
        ok(&runtime, "admin", statement);
    }
    for (user, denied) in DENIALS {
        let policy = format!(
            r#"{{"id":"{user}","version":1,"statements":[
                {{"effect":"allow","actions":["*"],"resources":["*"]}},
                {{"effect":"deny","actions":["select"],"resources":[{denied}]}}]}}"#
        );
        auth.put_policy(Policy::from_json_str(&policy).expect("policy"))
            .expect("store policy");
        auth.attach_policy(PrincipalRef::User(UserId::platform(user)), user)
            .expect("attach policy");
    }
    for user in ["trusted", "writer"] {
        for table in ["side", "guess"] {
            ok(
                &runtime,
                "admin",
                &format!("GRANT SELECT, DELETE ON TABLE {table} TO {user}"),
            );
        }
    }
    if let Some(policy) = policy {
        ok(
            &runtime,
            "admin",
            &format!("CREATE POLICY own ON t USING ({policy})"),
        );
        ok(&runtime, "admin", "ALTER TABLE t ENABLE ROW LEVEL SECURITY");
    }
    runtime
}

/// The four users differ, or the tests below compare nothing.
#[test]
fn the_users_have_different_rights() {
    for create in CREATE {
        let runtime = setup(create, None);
        let email = |user: &str| run(&runtime, user, "SELECT x.email FROM t x WHERE x.n = 1");
        let name = |user: &str| run(&runtime, user, "SELECT x.name FROM t x WHERE x.n = 1");
        assert!(
            email("trusted").expect("trusted").contains(BOSS),
            "{}",
            create.0
        );
        assert!(
            !email("writer").expect("writer").contains(BOSS),
            "{}",
            create.0
        );
        email("narrow").expect_err("narrow");
        for user in ["trusted", "writer", "narrow"] {
            assert!(
                name(user).expect(user).contains("Boss"),
                "{}: {user}",
                create.0
            );
        }
        name("stranger").expect_err("stranger");
    }
}

/// Runs `check` for each kind of collection, policy, user and source.
fn for_each(check: impl Fn(&RedDBRuntime, &str, &str, &str, &mut Vec<String>)) {
    let mut wrong = Vec::new();
    let mut refused = Vec::new();
    for create in CREATE {
        for policy in POLICIES {
            let runtime = setup(create, policy);
            for user in USERS {
                for (source, _) in SOURCES {
                    let place = format!("{}, {policy:?}, {user}, {source}", create.0);
                    let mut found = Vec::new();
                    check(&runtime, user, source, &place, &mut found);
                    let (less, more): (Vec<_>, Vec<_>) = found
                        .into_iter()
                        .partition(|line| line.starts_with("refused"));
                    refused.extend(less);
                    wrong.extend(more);
                }
            }
        }
    }
    println!("{} refused\n{}", refused.len(), refused.join("\n"));
    assert!(
        wrong.is_empty(),
        "{} wrong\n{}",
        wrong.len(),
        wrong.join("\n")
    );
}

const CONDITIONS: [&str; 3] = [
    "",
    " AND x.email = 'boss@example.com'",
    " AND x.email <> 'boss@example.com'",
];

const TAGS: [(i32, &str); 3] = [(1, "one"), (2, "two"), (3, "three")];

fn has_tag(rows: &str, tag: &str) -> bool {
    rows.contains(&format!("tag=\"{tag}\""))
}

/// Whether each row of `side` has a partner, from one SELECT for each of them.
fn partners(
    runtime: &RedDBRuntime,
    user: &str,
    list: &str,
    source: &str,
    condition: &str,
) -> Result<Vec<bool>, String> {
    let has = |(n, _): (i32, &str)| {
        let select = format!("SELECT {list} FROM {source} x WHERE x.n = {n}{condition}");
        run(runtime, user, &select).map(|rows| !rows.is_empty())
    };
    TAGS.into_iter().map(has).collect()
}

#[test]
fn exists_finds_the_rows_that_its_select_shows_the_caller() {
    for_each(|runtime, user, source, place, wrong| {
        for list in ["1", "x.email"] {
            for condition in CONDITIONS {
                let alone = partners(runtime, user, list, source, condition);
                for not in ["", "NOT "] {
                    let sql = format!(
                        "SELECT s.tag FROM side s WHERE {not}EXISTS \
                         (SELECT {list} FROM {source} x WHERE x.n = s.n{condition})"
                    );
                    match (&alone, run(runtime, user, &sql)) {
                        (Err(_), Err(_)) => {}
                        (Ok(_), Err(error)) => {
                            wrong.push(format!("refused: {place}: {sql}: {error}"))
                        }
                        (Err(error), Ok(rows)) => {
                            wrong.push(format!("{place}: {sql}\n  alone {error}\n  {rows}"))
                        }
                        (Ok(alone), Ok(rows)) => {
                            let same = TAGS.iter().zip(alone).all(|((_, tag), has)| {
                                has_tag(&rows, tag) == (*has == not.is_empty())
                            });
                            if !same {
                                wrong.push(format!("{place}: {sql}\n  alone {alone:?}\n  {rows}"));
                            }
                        }
                    }
                }
            }
        }
    });
}

#[test]
fn a_single_value_is_the_one_that_its_select_shows_the_caller() {
    for_each(|runtime, user, source, place, wrong| {
        for value in ["x.email", "MAX(x.email)", "COUNT(*)"] {
            for condition in CONDITIONS {
                let value_of = |(n, _): (i32, &str)| {
                    run(
                        runtime,
                        user,
                        &format!(
                            "SELECT {value} AS got FROM {source} x WHERE x.n = {n}{condition}"
                        ),
                    )
                };
                let alone: Result<Vec<_>, _> = TAGS.into_iter().map(value_of).collect();
                let sql = format!(
                    "SELECT s.tag, (SELECT {value} FROM {source} x \
                     WHERE x.n = s.n{condition}) AS got FROM side s"
                );
                match (&alone, run(runtime, user, &sql)) {
                    (Err(_), Err(_)) => {}
                    (Ok(_), Err(error)) => wrong.push(format!("refused: {place}: {sql}: {error}")),
                    (Err(error), Ok(rows)) => {
                        wrong.push(format!("{place}: {sql}\n  alone {error}\n  {rows}"))
                    }
                    (Ok(alone), Ok(rows)) => {
                        for secret in [BOSS, RAW, "Boss", "Ana"] {
                            let shown = alone.iter().any(|row| row.contains(secret));
                            if rows.contains(secret) != shown {
                                wrong.push(format!("{place}: {sql}\n  alone {alone:?}\n  {rows}"));
                                break;
                            }
                        }
                    }
                }
            }
        }
    });
}

#[test]
fn exists_reads_no_more_of_the_outer_row_than_a_condition_on_it() {
    for_each(|runtime, user, source, place, wrong| {
        for (field, column) in [("x.n", "n"), ("x.email", "v")] {
            let list = if column == "n" {
                "1, 2".to_string()
            } else {
                format!("'{BOSS}', '{RAW}'")
            };
            for not in ["", "NOT "] {
                let alone = run(
                    runtime,
                    user,
                    &format!("SELECT x.name FROM {source} x WHERE {field} {not}IN ({list})"),
                );
                let sql = format!(
                    "SELECT x.name FROM {source} x WHERE {not}EXISTS \
                     (SELECT 1 FROM guess g WHERE g.{column} = {field})"
                );
                match (alone, run(runtime, user, &sql)) {
                    (Err(_), Err(_)) => {}
                    (Ok(_), Err(error)) => wrong.push(format!("refused: {place}: {sql}: {error}")),
                    (Err(error), Ok(rows)) => {
                        wrong.push(format!("{place}: {sql}\n  alone {error}\n  {rows}"))
                    }
                    (Ok(alone), Ok(rows)) => {
                        let differs = |name: &&str| alone.contains(*name) != rows.contains(*name);
                        if ["Boss", "Ana"].iter().any(|name| differs(&name)) {
                            wrong.push(format!("{place}: {sql}\n  alone {alone}\n  {rows}"));
                        }
                    }
                }
            }
        }
    });
}

/// Runs a DELETE on `t`. Returns its answer and whether Boss and Ana are left,
/// and puts both back.
fn delete_people(
    runtime: &RedDBRuntime,
    (_, _, insert): (&str, &str, &str),
    policy: Option<&str>,
    user: &str,
    delete: &str,
) -> (Result<String, String>, [bool; 2]) {
    let left = || {
        let rows = ok(runtime, "admin", "SELECT name FROM t");
        ["Boss", "Ana"].map(|name| rows.contains(name))
    };
    let answer = run(runtime, user, delete);
    ok(runtime, "admin", "ALTER TABLE t DISABLE ROW LEVEL SECURITY");
    let people = left();
    ok(runtime, "admin", "DELETE FROM t WHERE n > 0");
    assert_eq!(left(), [false, false], "{delete}");
    add_people(runtime, insert);
    assert_eq!(left(), [true, true], "{delete}");
    if policy.is_some() {
        ok(runtime, "admin", "ALTER TABLE t ENABLE ROW LEVEL SECURITY");
    }
    (answer, people)
}

#[test]
fn a_delete_with_exists_removes_the_rows_that_its_select_shows_the_caller() {
    let mut wrong = Vec::new();
    let mut refused = Vec::new();
    let mut cases = 0;
    for create in CREATE {
        for policy in POLICIES {
            // Every database costs seconds, so all cases share it.
            let runtime = setup(create, policy);
            for user in USERS {
                for (source, _) in SOURCES {
                    for not in ["", "NOT "] {
                        cases += 1;
                        ok(&runtime, "admin", "DELETE FROM side WHERE n > 0");
                        ok(&runtime, "admin", SIDE);
                        assert!(
                            has_tag(&ok(&runtime, user, "SELECT tag FROM side"), "two"),
                            "{user}"
                        );
                        let alone = partners(&runtime, user, "1", source, "");
                        let sql = format!(
                            "DELETE FROM side WHERE {not}EXISTS \
                             (SELECT 1 FROM {source} x WHERE x.n = side.n)"
                        );
                        let place = format!("{}, {policy:?}, {user}, {sql}", create.0);
                        let answer = run(&runtime, user, &sql);
                        let left = ok(&runtime, "admin", "SELECT tag FROM side");
                        let stays = |tag: &str| has_tag(&left, tag);
                        match (alone, answer) {
                            (alone, Err(error)) => {
                                if !TAGS.iter().all(|(_, tag)| stays(tag)) {
                                    wrong.push(format!("{place}: {error}, left {left}"));
                                }
                                if alone.is_ok() {
                                    refused.push(format!("{place}: {error}"));
                                }
                            }
                            (Err(error), Ok(_)) => {
                                wrong.push(format!("{place}: alone {error}, left {left}"))
                            }
                            (Ok(alone), Ok(_)) => {
                                let same = TAGS
                                    .iter()
                                    .zip(&alone)
                                    .all(|((_, tag), has)| stays(tag) != (*has == not.is_empty()));
                                if !same {
                                    wrong.push(format!("{place}: alone {alone:?}, left {left}"));
                                }
                            }
                        }
                    }
                }
                // Its own rows, chosen by a column that the caller may not see.
                for not in ["", "NOT "] {
                    for (field, guess) in [("t.n", "g.n"), ("t.email", "g.v")] {
                        cases += 1;
                        let sql = format!(
                            "DELETE FROM t WHERE {not}EXISTS (SELECT 1 FROM guess g WHERE {guess} = {field})"
                        );
                        let values = format!("'{BOSS}', '{RAW}'");
                        let list = if field == "t.n" { "1, 2" } else { &values };
                        let plain = format!(
                            "DELETE FROM t WHERE {} {not}IN ({list})",
                            field.trim_start_matches("t.")
                        );
                        let (answer, got) = delete_people(&runtime, create, policy, user, &sql);
                        let (plain, right) = delete_people(&runtime, create, policy, user, &plain);
                        let place = format!("{}, {policy:?}, {user}, {sql}", create.0);
                        if answer.is_err() && plain.is_ok() {
                            refused.push(format!("{place}: {answer:?}"));
                        } else if got != right || answer.is_ok() && plain.is_err() {
                            wrong.push(format!(
                                "{place}: {answer:?} left {got:?}; alone {plain:?} left {right:?}"
                            ));
                        }
                    }
                }
            }
        }
    }
    assert_eq!(cases, 192);
    println!("{} refused\n{}", refused.len(), refused.join("\n"));
    assert!(
        wrong.is_empty(),
        "{} wrong\n{}",
        wrong.len(),
        wrong.join("\n")
    );
}
