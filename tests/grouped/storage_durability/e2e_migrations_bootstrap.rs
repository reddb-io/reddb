//! Bootstrap tests for native migrations (issue #8).
//!
//! Verifies that `red.migration.definitions` and `red.migration.dependencies` exist after
//! engine startup and that querying them returns zero rows on a fresh
//! in-memory instance.

use reddb::application::vcs::{
    Author, CheckoutInput, CheckoutTarget, CreateBranchInput, CreateCommitInput,
};
use reddb::application::VcsUseCases;
use reddb::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;

fn rt() -> RedDBRuntime {
    RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("in-memory runtime")
}

fn text(value: Option<&Value>) -> &str {
    match value {
        Some(Value::Text(s)) => s.as_ref(),
        other => panic!("expected text value, got {other:?}"),
    }
}

fn author() -> Author {
    Author {
        name: "test".to_string(),
        email: "test@reddb.io".to_string(),
    }
}

fn commit_input(conn: u64, msg: &str) -> CreateCommitInput {
    CreateCommitInput {
        connection_id: conn,
        message: msg.to_string(),
        author: author(),
        committer: None,
        amend: false,
        allow_empty: true,
    }
}

fn vcs(rt: &RedDBRuntime) -> VcsUseCases<'_, RedDBRuntime> {
    VcsUseCases::new(rt)
}

#[test]
fn canonical_migration_definitions_exist_and_are_empty() {
    let rt = rt();
    let result = rt
        .execute_query("SELECT * FROM red.migration.definitions")
        .expect("SELECT * FROM red.migration.definitions should not error");
    assert_eq!(
        result.result.records.len(),
        0,
        "red.migration.definitions should be empty on a fresh instance"
    );
}

#[test]
fn canonical_migration_dependencies_exist_and_are_empty() {
    let rt = rt();
    let result = rt
        .execute_query("SELECT * FROM red.migration.dependencies")
        .expect("SELECT * FROM red.migration.dependencies should not error");
    assert_eq!(
        result.result.records.len(),
        0,
        "red.migration.dependencies should be empty on a fresh instance"
    );
}

#[test]
fn migration_registration_is_global_across_vcs_branches() {
    let rt = rt();
    vcs(&rt)
        .commit(commit_input(1, "root"))
        .expect("root commit");
    vcs(&rt)
        .branch_create(CreateBranchInput {
            name: "feature-migration".to_string(),
            from: None,
            connection_id: 1,
        })
        .expect("create feature branch");
    vcs(&rt)
        .checkout(CheckoutInput {
            connection_id: 1,
            target: CheckoutTarget::Branch("feature-migration".to_string()),
            force: false,
        })
        .expect("checkout feature branch");

    rt.execute_query(
        "CREATE MIGRATION branch_visible AS \
         CREATE TABLE branch_visible_accounts (id BIGINT)",
    )
    .expect("register migration on feature branch");

    vcs(&rt)
        .checkout(CheckoutInput {
            connection_id: 1,
            target: CheckoutTarget::Branch("main".to_string()),
            force: false,
        })
        .expect("checkout main");

    let migrations = rt
        .execute_query("SELECT name FROM red.migration.definitions")
        .expect("list migrations from main");
    let names: Vec<&str> = migrations
        .result
        .records
        .iter()
        .map(|record| text(record.get("name")))
        .collect();
    assert!(
        names.contains(&"branch_visible"),
        "migration definitions are currently global across branches: {names:?}"
    );
}

#[test]
fn apply_migration_all_applies_pending_migrations_in_dependency_order() {
    let rt = rt();

    rt.execute_query(
        "CREATE MIGRATION create_accounts AS \
         CREATE TABLE mig_accounts (id BIGINT, name TEXT)",
    )
    .expect("create_accounts migration");
    rt.execute_query(
        "CREATE MIGRATION seed_accounts \
         DEPENDS ON create_accounts AS \
         INSERT INTO mig_accounts (id, name) VALUES (1, 'Ada')",
    )
    .expect("seed_accounts migration");
    rt.execute_query(
        "CREATE MIGRATION create_audit AS \
         CREATE TABLE mig_audit (id BIGINT, event TEXT)",
    )
    .expect("create_audit migration");
    rt.execute_query(
        "CREATE MIGRATION seed_audit \
         DEPENDS ON create_audit AS \
         INSERT INTO mig_audit (id, event) VALUES (1, 'created')",
    )
    .expect("seed_audit migration");
    rt.execute_query(
        "CREATE MIGRATION seed_accounts_second \
         DEPENDS ON seed_accounts AS \
         INSERT INTO mig_accounts (id, name) VALUES (2, 'Grace')",
    )
    .expect("seed_accounts_second migration");

    let applied = rt
        .execute_query("APPLY MIGRATION *")
        .expect("bulk apply migrations");
    let message = text(applied.result.records[0].get("message"));
    assert!(
        message.contains("applied 5 migration(s)"),
        "unexpected bulk apply message: {message}"
    );

    let migrations = rt
        .execute_query("SELECT name, status, vcs_commit_hash FROM red.migration.definitions")
        .expect("list migrations");
    assert_eq!(migrations.result.records.len(), 5);
    for record in &migrations.result.records {
        assert_eq!(text(record.get("status")), "applied");
        assert!(
            !text(record.get("vcs_commit_hash")).is_empty(),
            "applied migration should have a VCS commit hash: {record:?}"
        );
    }

    let accounts = rt
        .execute_query("SELECT * FROM mig_accounts")
        .expect("accounts visible after dependency-ordered apply");
    assert_eq!(accounts.result.records.len(), 2);

    let audit = rt
        .execute_query("SELECT * FROM mig_audit")
        .expect("audit visible after independent migration apply");
    assert_eq!(audit.result.records.len(), 1);
}

#[test]
fn explain_migration_all_lists_pending_migrations_in_dependency_order() {
    let rt = rt();

    rt.execute_query(
        "CREATE MIGRATION a_root AS \
         CREATE TABLE explain_root (id BIGINT)",
    )
    .expect("a_root migration");
    rt.execute_query(
        "CREATE MIGRATION b_child \
         DEPENDS ON a_root AS \
         INSERT INTO explain_root (id) VALUES (1)",
    )
    .expect("b_child migration");
    rt.execute_query(
        "CREATE MIGRATION c_independent AS \
         CREATE TABLE explain_independent (id BIGINT)",
    )
    .expect("c_independent migration");

    let explained = rt
        .execute_query("EXPLAIN MIGRATION *")
        .expect("explain all migrations");
    let names: Vec<&str> = explained
        .result
        .records
        .iter()
        .map(|record| text(record.get("migration")))
        .collect();

    assert_eq!(names, vec!["a_root", "c_independent", "b_child"]);
}

#[test]
fn rollback_migration_refuses_when_applied_dependents_exist() {
    let rt = rt();

    rt.execute_query(
        "CREATE MIGRATION create_parent AS \
         CREATE TABLE rollback_parent (id BIGINT)",
    )
    .expect("create_parent migration");
    rt.execute_query(
        "CREATE MIGRATION seed_child \
         DEPENDS ON create_parent AS \
         INSERT INTO rollback_parent (id) VALUES (1)",
    )
    .expect("seed_child migration");
    rt.execute_query("APPLY MIGRATION *")
        .expect("apply migrations");

    let err = rt
        .execute_query("ROLLBACK MIGRATION create_parent")
        .expect_err("rollback must reject applied dependents");
    // B-347: refused for every migration until it can undo only its own changes.
    let msg = err.to_string();
    assert!(
        msg.contains("'create_parent' was not rolled back and nothing changed"),
        "rollback error should say that nothing changed, got: {msg}"
    );

    let migrations = rt
        .execute_query("SELECT name, status FROM red.migration.definitions")
        .expect("list migrations");
    for record in &migrations.result.records {
        assert_eq!(text(record.get("status")), "applied");
    }
}

#[test]
fn rollback_migration_keeps_status_when_vcs_revert_fails() {
    let rt = rt();

    rt.execute_query(
        "CREATE MIGRATION revert_target AS \
         CREATE TABLE rollback_vcs_failure (id BIGINT)",
    )
    .expect("revert_target migration");
    rt.execute_query("APPLY MIGRATION revert_target")
        .expect("apply migration");
    let manager = rt
        .db()
        .store()
        .get_collection("red.migration.definitions")
        .expect("migration definitions");
    let mut migration = manager
        .query_all(|entity| {
            entity
                .data
                .as_row()
                .and_then(|row| row.get_field("name"))
                .is_some_and(|value| text(Some(value)) == "revert_target")
        })
        .into_iter()
        .next()
        .expect("revert_target migration row");
    let reddb::storage::EntityData::Row(row) = &mut migration.data else {
        panic!("migration entity must be a row");
    };
    row.named.as_mut().expect("named migration fields").insert(
        "vcs_commit_hash".to_string(),
        Value::text("not-a-real-commit"),
    );
    manager.update(migration).expect("replace commit hash");

    let err = rt
        .execute_query("ROLLBACK MIGRATION revert_target")
        .expect_err("rollback must not report success");
    // B-347: refused before it reaches version control.
    let msg = err.to_string();
    assert!(
        msg.contains("'revert_target' was not rolled back and nothing changed"),
        "rollback error should say that nothing changed, got: {msg}"
    );

    let migrations = rt
        .execute_query(
            "SELECT name, status FROM red.migration.definitions WHERE name = 'revert_target'",
        )
        .expect("list migration");
    assert_eq!(migrations.result.records.len(), 1);
    assert_eq!(text(migrations.result.records[0].get("status")), "applied");
}
