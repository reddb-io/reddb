//! The rights of a caller come from the login. The tenant that a statement
//! names chooses rows and objects, and never another account.

use std::path::Path;
use std::sync::Arc;

use crate::auth::enforcement_mode::PolicyEnforcementMode;
use crate::auth::policies::Policy;
use crate::auth::store::PrincipalRef;
use crate::auth::{AuthConfig, AuthStore, Role, UserId};
use crate::runtime::execution_context::{
    caller_account, clear_current_auth_identity, clear_current_connection_id, clear_current_tenant,
    set_current_auth_principal, set_current_connection_id, set_current_tenant,
};
use crate::runtime::impl_core::current_tenant;
use crate::runtime::RedDBRuntime;

const ALLOW_ALL: &str = r#"{"effect":"allow","actions":["*"],"resources":["*"]}"#;
const NO_SECRET: &str = r#"{"effect":"deny","actions":["select","insert","update","delete","drop","truncate"],
    "resources":["table:hidden","collection:hidden"]},
    {"effect":"deny","actions":["select"],"resources":["column:notes.closed"]},
    {"effect":"deny","actions":["config:*"],"resources":["config:app.closed","config:red.config/app.closed"]},
    {"effect":"deny","actions":["kv:*"],"resources":["kv:closed"]}"#;
const MAY_NAME_A_TENANT: &str =
    r#"{"effect":"allow","actions":["tenant:assume"],"resources":["tenant:*"]}"#;
const NOTES: &str = r#"{"effect":"allow","actions":["select","insert","update","delete"],"resources":["table:notes","collection:notes"]}"#;

/// How a statement can work for the tenant `acme`. HTTP, gRPC, RedWire and the
/// PostgreSQL protocol end in one of them.
#[derive(Clone, Copy, Debug)]
enum Named {
    No,
    Within,
    Session,
    Local,
}

const NAMED: [Named; 3] = [Named::Within, Named::Session, Named::Local];

/// `acme/<name>` has every right, and is another person than `<name>`.
fn people(mode: PolicyEnforcementMode) -> (RedDBRuntime, Arc<AuthStore>) {
    let runtime = RedDBRuntime::in_memory().expect("runtime");
    for sql in [
        "CREATE TABLE hidden (id INT, note TEXT)",
        "INSERT INTO hidden (id, note) VALUES (1, 'x')",
        "CREATE TABLE notes (id INT, closed TEXT)",
        "INSERT INTO notes (id, closed) VALUES (1, 'x')",
        "SET CONFIG app.closed = 'x'",
        "SET CONFIG app.open = 'y'",
    ] {
        runtime.execute_query(sql).expect(sql);
    }
    let store = Arc::new(AuthStore::new(AuthConfig {
        enabled: true,
        require_auth: true,
        ..AuthConfig::default()
    }));
    for (id, statements) in [
        ("p_all", ALLOW_ALL.to_string()),
        ("p_ban", NO_SECRET.to_string()),
        ("p_name", MAY_NAME_A_TENANT.to_string()),
        ("p_notes", NOTES.to_string()),
    ] {
        let json = format!(r#"{{"id":"{id}","version":1,"statements":[{statements}]}}"#);
        store
            .put_policy(Policy::from_json_str(&json).expect(id))
            .expect(id);
    }
    for (name, policies) in [
        ("rich", &["p_all", "p_ban"][..]),
        ("small", &["p_name", "p_notes", "p_ban"]),
        ("bare", &["p_name"]),
    ] {
        for (tenant, policies) in [(None, policies), (Some("acme"), &["p_all"])] {
            store
                .create_user_in_tenant(tenant, name, "password", Role::Write)
                .expect(name);
            for policy in policies {
                let user = PrincipalRef::User(UserId::from_parts(tenant, name));
                store.attach_policy(user, policy).expect(policy);
            }
        }
    }
    store.set_enforcement_mode(mode);
    runtime.set_auth_store(Arc::clone(&store));
    (runtime, store)
}

/// The answer of one statement, as text, or the refusal.
fn run(
    runtime: &RedDBRuntime,
    login: &UserId,
    role: Role,
    named: Named,
    sql: &str,
) -> Result<String, String> {
    let execute = |sql: &str| {
        runtime
            .execute_query(sql)
            .map(|answer| format!("{:?} {}", answer.result.records, answer.affected_rows))
            .map_err(|error| error.to_string())
    };
    set_current_connection_id(1064);
    set_current_auth_principal(login.clone(), role);
    if let Some(tenant) = &login.tenant {
        set_current_tenant(tenant.clone());
    }
    let answer = match named {
        Named::No => execute(sql),
        Named::Within => execute(&format!("WITHIN TENANT 'acme' {sql}")),
        Named::Session => execute("SET TENANT 'acme'").and_then(|_| execute(sql)),
        Named::Local => {
            execute("BEGIN").expect("begin");
            let answer = execute("SET LOCAL TENANT 'acme'").and_then(|_| execute(sql));
            execute("ROLLBACK").expect("rollback");
            answer
        }
    };
    clear_current_auth_identity();
    clear_current_tenant();
    clear_current_connection_id();
    answer
}

#[test]
fn a_ban_holds_whatever_tenant_a_statement_names() {
    for mode in [
        PolicyEnforcementMode::PolicyOnly,
        PolicyEnforcementMode::LegacyRbac,
    ] {
        let (runtime, _store) = people(mode);
        for name in ["rich", "small"] {
            let login = UserId::platform(name);
            for named in [Named::No, Named::Within, Named::Session, Named::Local] {
                for sql in [
                    "SELECT id FROM hidden",
                    "SELECT COUNT(*) FROM hidden",
                    "SELECT id FROM notes WHERE id IN (SELECT id FROM hidden)",
                    "SELECT closed FROM notes",
                    "SELECT * FROM notes",
                    "INSERT INTO hidden (id, note) VALUES (2, 'y')",
                    "UPDATE hidden SET note = 'y' WHERE id = 1",
                    "DELETE FROM hidden WHERE id = 1",
                    "DROP TABLE hidden",
                    "TRUNCATE TABLE hidden",
                    "SET CONFIG app.closed = 'z'",
                ] {
                    let answer = run(&runtime, &login, Role::Write, named, sql);
                    assert!(
                        answer.is_err(),
                        "{mode:?} {name} {named:?} {sql}: {answer:?}"
                    );
                }
                // A closed value reads as NULL there.
                let sql = "SELECT CONFIG('app.closed') AS value";
                if let Ok(answer) = run(&runtime, &login, Role::Write, named, sql) {
                    assert!(
                        !answer.contains("\"x\""),
                        "{mode:?} {name} {named:?} {answer}"
                    );
                }
                let sql = "SELECT id FROM notes";
                run(&runtime, &login, Role::Write, named, sql)
                    .unwrap_or_else(|error| panic!("{mode:?} {name} {named:?}: {error}"));
            }
        }
        // The person of that tenant still has their own rights.
        let person = UserId::scoped("acme", "rich");
        for sql in ["SELECT id FROM hidden", "SELECT closed FROM notes"] {
            run(&runtime, &person, Role::Write, Named::No, sql).expect(sql);
        }
    }
}

/// Naming a tenant neither gives the rights of a person with the same name
/// there, nor takes away the caller's own.
#[test]
fn the_rights_are_those_of_the_login() {
    let (runtime, _store) = people(PolicyEnforcementMode::PolicyOnly);
    let bare = UserId::platform("bare");
    for named in NAMED {
        for sql in [
            "SELECT id FROM notes",
            "INSERT INTO notes (id) VALUES (3)",
            "CREATE TABLE made (id INT)",
            "SET CONFIG app.open = 'z'",
            "SHOW POLICIES",
            "SHOW POLICIES FOR USER bare",
            "SHOW EFFECTIVE PERMISSIONS FOR bare",
        ] {
            let answer = run(&runtime, &bare, Role::Write, named, sql);
            assert!(answer.is_err(), "{named:?} {sql}: {answer:?}");
        }
    }
    // Nobody in `acme` has this name.
    let (runtime, store) = people(PolicyEnforcementMode::PolicyOnly);
    store
        .create_user("alone", "password", Role::Write)
        .expect("user");
    let alone = UserId::platform("alone");
    for policy in ["p_name", "p_notes"] {
        store
            .attach_policy(PrincipalRef::User(alone.clone()), policy)
            .expect(policy);
    }
    for named in NAMED {
        run(&runtime, &alone, Role::Write, named, "SELECT id FROM notes")
            .unwrap_or_else(|error| panic!("{named:?}: {error}"));
        assert!(run(
            &runtime,
            &alone,
            Role::Write,
            named,
            "SELECT id FROM hidden"
        )
        .is_err());
    }
}

/// A policy of a tenant counts for the objects of that tenant, and conditions
/// see both the login and the tenant that the statement works for.
#[test]
fn conditions_see_the_login_and_the_named_tenant() {
    let (runtime, store) = people(PolicyEnforcementMode::PolicyOnly);
    let json = r#"{"id":"p_only_platform","version":1,"statements":[
        {"effect":"allow","actions":["select"],"resources":["table:hidden"],"condition":{"platform_scoped":true}},
        {"effect":"allow","actions":["tenant:assume"],"resources":["tenant:*"]}]}"#;
    store
        .put_policy(Policy::from_json_str(json).expect("policy"))
        .expect("put");
    store
        .create_user("watcher", "password", Role::Write)
        .expect("user");
    let watcher = UserId::platform("watcher");
    store
        .attach_policy(PrincipalRef::User(watcher.clone()), "p_only_platform")
        .expect("attach");
    for named in NAMED {
        run(
            &runtime,
            &watcher,
            Role::Write,
            named,
            "SELECT id FROM hidden",
        )
        .unwrap_or_else(|error| panic!("{named:?}: {error}"));
    }
}

/// The same text, first from the person of the tenant.
#[test]
fn a_kept_answer_belongs_to_one_login() {
    for mode in [
        PolicyEnforcementMode::PolicyOnly,
        PolicyEnforcementMode::LegacyRbac,
    ] {
        let (runtime, _store) = people(mode);
        let person = UserId::scoped("acme", "rich");
        let login = UserId::platform("rich");
        for sql in ["SELECT id FROM hidden", "SELECT closed FROM notes"] {
            for named in [Named::Session, Named::Within, Named::Local] {
                for _ in 0..3 {
                    run(&runtime, &person, Role::Write, Named::No, sql).expect(sql);
                    run(&runtime, &person, Role::Write, named, sql).expect(sql);
                }
                let answer = run(&runtime, &login, Role::Write, named, sql);
                assert!(answer.is_err(), "{mode:?} {named:?} {sql}: {answer:?}");
            }
        }
    }
}

/// An administrator who works for a tenant takes back what that tenant gave to
/// everyone, and not what the others gave.
#[test]
fn a_revoke_from_everyone_stays_in_the_named_tenant() {
    use crate::auth::privileges::{Action, AuthzContext, Resource};
    let (runtime, store) = people(PolicyEnforcementMode::PolicyOnly);
    store
        .create_user("root", "password", Role::Admin)
        .expect("user");
    let root = UserId::platform("root");
    store
        .attach_policy(PrincipalRef::User(root.clone()), "p_all")
        .expect("attach");
    for tenant in ["acme", "globex"] {
        for sql in ["GRANT SELECT ON TABLE notes TO PUBLIC"] {
            let sql = format!("WITHIN TENANT '{tenant}' {sql}");
            run(&runtime, &root, Role::Admin, Named::No, &sql).expect(&sql);
        }
    }
    run(
        &runtime,
        &root,
        Role::Admin,
        Named::Session,
        "REVOKE SELECT ON TABLE notes FROM PUBLIC",
    )
    .expect("revoke");
    let notes = Resource::table_from_name("notes");
    for (tenant, expected) in [("acme", false), ("globex", true)] {
        let reader = UserId::scoped(tenant, "reader");
        let context = AuthzContext::of(&reader, Role::Read);
        let allowed = store.check_grant(&context, Action::Select, &notes).is_ok();
        assert_eq!(allowed, expected, "{tenant}");
    }
}

#[test]
fn the_audit_log_names_the_login() {
    let folder = tempfile::tempdir().expect("folder");
    let audit = crate::runtime::audit_log::AuditLogger::for_data_path(&folder.path().join("data"));
    let note = |login: UserId, tenant: Option<&str>| {
        set_current_auth_principal(login, Role::Write);
        let mut event = crate::runtime::audit_log::AuditEvent::builder("test/act").principal("ana");
        if let Some(tenant) = tenant {
            event = event.tenant(tenant);
        }
        audit.record_event(event.build());
        clear_current_auth_identity();
    };
    note(UserId::platform("ana"), Some("acme"));
    note(UserId::scoped("acme", "ana"), Some("acme"));
    note(UserId::platform("ana"), None);
    note(UserId::scoped("acme", "ana"), None);
    assert!(audit.wait_idle(std::time::Duration::from_secs(10)));
    let written = std::fs::read_to_string(audit.path()).expect("audit log");
    let logins: Vec<_> = written
        .lines()
        .map(|line| {
            let event: serde_json::Value = serde_json::from_str(line).expect("line");
            event["detail"]["login"].as_str().map(str::to_string)
        })
        .collect();
    let named = |name: &str| Some(name.to_string());
    assert_eq!(logins, [named("ana"), None, None, named("acme/ana")]);
}

#[test]
fn the_account_is_the_one_that_logged_in() {
    let login = UserId::platform("ana");
    set_current_auth_principal(login.clone(), Role::Write);
    set_current_tenant("acme".to_string());
    assert_eq!(current_tenant().as_deref(), Some("acme"));
    assert_eq!(caller_account("ana"), login);
    clear_current_auth_identity();
    // Nobody logged in: a name alone is no user of the tenant.
    assert_eq!(caller_account("ana"), login);
    clear_current_tenant();
}

/// Lines of `source` outside of test modules.
fn production_lines(source: &str) -> Vec<(usize, &str)> {
    let lines: Vec<&str> = source.lines().collect();
    let mut found = Vec::new();
    let mut next = 0;
    while next < lines.len() {
        let line = lines[next];
        let indent = &line[..line.len() - line.trim_start().len()];
        let test_module = line.trim_start().starts_with("#[cfg(")
            && line.contains("test")
            && lines[next + 1..]
                .iter()
                .take(3)
                .find(|line| !line.trim_start().starts_with("#["))
                .is_some_and(|line| line.contains("mod ") && line.trim_end().ends_with('{'));
        if test_module {
            let end = format!("{indent}}}");
            next += lines[next..]
                .iter()
                .position(|line| *line == end)
                .unwrap_or(lines.len() - next);
        } else {
            found.push((next + 1, line));
        }
        next += 1;
    }
    found
}

fn rust_files(folder: &Path, found: &mut Vec<std::path::PathBuf>) {
    for entry in std::fs::read_dir(folder).expect("folder") {
        let path = entry.expect("entry").path();
        let name = path.file_name().unwrap_or_default().to_string_lossy();
        if path.is_dir() {
            rust_files(&path, found);
        } else if name.ends_with(".rs") && !name.contains("test") {
            found.push(path);
        }
    }
}

/// A statement can work for a tenant that isn't the one of the login. Code that
/// makes an account from the name of the caller and that tenant gives them the
/// rights of another person. So only `caller_account` says who calls, and only
/// `runtime_iam_context` and `AuthzContext::of` describe the caller.
#[test]
fn nothing_else_makes_an_account_for_the_caller() {
    // The accounts that a statement or a stored record names, not the caller's.
    let known = [
        ("cluster/live_coordinator.rs", 1), // the login that a peer forwards
        ("runtime/authz/policy_columns.rs", 1), // `runtime_iam_context`
        ("runtime/authz/statements.rs", 10), // the user in GRANT, ALTER USER, ATTACH …
        ("runtime/continuous_materialized_view.rs", 1), // the stored owner
        ("runtime/impl_core.rs", 2),        // the user in CREATE and ALTER USER
        ("runtime/impl_migrations.rs", 1),  // the stored creator
        ("runtime/quota_bucket.rs", 1),     // the login of a connection
    ];
    let makers = [
        "UserId::from_parts(",
        "UserId::scoped(",
        "UserId {",
        "EvalContext {",
        "AuthzContext {",
    ];
    let source = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let mut files = Vec::new();
    for folder in ["runtime", "cluster"] {
        rust_files(&source.join(folder), &mut files);
    }
    let mut wrong = Vec::new();
    for path in files {
        let name = path.strip_prefix(&source).expect("below src");
        let name = name.to_string_lossy().replace('\\', "/");
        let text = std::fs::read_to_string(&path).expect("source");
        let lines: Vec<_> = production_lines(&text)
            .into_iter()
            .filter(|(_, line)| !line.trim_start().starts_with("//") && !line.contains("->"))
            .filter(|(_, line)| makers.iter().any(|maker| line.contains(maker)))
            .collect();
        let expected = known
            .iter()
            .find(|(file, _)| *file == name)
            .map_or(0, |(_, count)| *count);
        if lines.len() != expected {
            wrong.push(format!("{name}: {expected} known, now {lines:#?}"));
        }
    }
    assert!(
        wrong.is_empty(),
        "the rights of the caller come from the login: use `caller_account`, `runtime_iam_context` \
         and `AuthzContext::of`. If the account belongs to somebody else, whom a statement or a \
         record names, change the number in this test.\n{}",
        wrong.join("\n")
    );
}
