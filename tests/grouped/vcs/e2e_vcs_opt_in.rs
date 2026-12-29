use crate::runtime_ext::RuntimeTestExt;
use std::sync::Arc;

use reddb::application::VcsUseCases;
use reddb::RedDBRuntime;

fn rt() -> Arc<RedDBRuntime> {
    Arc::new(RedDBRuntime::in_memory().expect("in-memory runtime"))
}

fn vcs(rt: &RedDBRuntime) -> VcsUseCases<'_, RedDBRuntime> {
    VcsUseCases::new(rt)
}

#[test]
fn collections_are_non_versioned_by_default() {
    let rt = rt();
    rt.exec("CREATE TABLE sessions (id INT, user TEXT)");
    assert!(!vcs(&rt).is_versioned("sessions").unwrap());
    let list = vcs(&rt).list_versioned().unwrap();
    assert!(list.is_empty(), "no user collection should be opted in");
}

#[test]
fn set_versioned_on_and_off() {
    let rt = rt();
    rt.exec("CREATE TABLE users (id INT, name TEXT)");
    vcs(&rt).set_versioned("users", true).unwrap();
    assert!(vcs(&rt).is_versioned("users").unwrap());
    assert_eq!(
        vcs(&rt).list_versioned().unwrap(),
        vec!["users".to_string()]
    );
    vcs(&rt).set_versioned("users", false).unwrap();
    assert!(!vcs(&rt).is_versioned("users").unwrap());
    assert!(vcs(&rt).list_versioned().unwrap().is_empty());
}

#[test]
fn opt_in_is_idempotent() {
    let rt = rt();
    rt.exec("CREATE TABLE users (id INT, name TEXT)");
    for _ in 0..3 {
        vcs(&rt).set_versioned("users", true).unwrap();
    }
    let list = vcs(&rt).list_versioned().unwrap();
    assert_eq!(list, vec!["users".to_string()], "no duplicates: {:?}", list);
}

#[test]
fn internal_red_collections_cannot_be_versioned() {
    let rt = rt();
    let err = vcs(&rt)
        .set_versioned("red.vcs.commits", true)
        .expect_err("internal collection refused");
    assert!(format!("{err}").contains("internal collection"));
}

#[test]
fn as_of_errors_on_unversioned_table() {
    let rt = rt();
    rt.exec("CREATE TABLE sessions (id INT, user TEXT)");
    vcs(&rt)
        .commit(reddb::application::CreateCommitInput {
            connection_id: 1,
            message: "c1".to_string(),
            author: reddb::application::Author {
                name: "t".to_string(),
                email: "t@x".to_string(),
            },
            committer: None,
            amend: false,
            allow_empty: true,
        })
        .unwrap();

    let err = rt
        .execute_query("SELECT * FROM sessions AS OF BRANCH 'main'")
        .expect_err("unversioned table refused");
    let msg = format!("{err}");
    assert!(
        msg.contains("versioned collection") || msg.contains("opted in"),
        "got: {msg}"
    );
}

#[test]
fn alter_table_set_versioned_opts_in() {
    let rt = rt();
    rt.exec("CREATE TABLE products (id INT, name TEXT)");
    assert!(!vcs(&rt).is_versioned("products").unwrap());
    rt.exec("ALTER TABLE products SET VERSIONED = true");
    assert!(vcs(&rt).is_versioned("products").unwrap());
}

#[test]
fn alter_table_set_versioned_false_opts_out() {
    let rt = rt();
    rt.exec("CREATE TABLE products (id INT, name TEXT)");
    vcs(&rt).set_versioned("products", true).unwrap();
    rt.exec("ALTER TABLE products SET VERSIONED = false");
    assert!(!vcs(&rt).is_versioned("products").unwrap());
}

#[test]
fn as_of_works_after_opt_in_retroactively() {
    let rt = rt();
    rt.exec("CREATE TABLE products (id INT, name TEXT)");
    let before = vcs(&rt)
        .commit(reddb::application::CreateCommitInput {
            connection_id: 1,
            message: "before opt-in".to_string(),
            author: reddb::application::Author {
                name: "t".to_string(),
                email: "t@x".to_string(),
            },
            committer: None,
            amend: false,
            allow_empty: true,
        })
        .unwrap();
    rt.exec("ALTER TABLE products SET VERSIONED = true");

    let sql = format!("SELECT * FROM products AS OF COMMIT '{}'", before.hash);
    rt.exec(&sql);
}

#[test]
fn as_of_works_after_opt_in() {
    let rt = rt();
    rt.exec("CREATE TABLE products (id INT, name TEXT)");
    vcs(&rt).set_versioned("products", true).unwrap();
    vcs(&rt)
        .commit(reddb::application::CreateCommitInput {
            connection_id: 1,
            message: "c1".to_string(),
            author: reddb::application::Author {
                name: "t".to_string(),
                email: "t@x".to_string(),
            },
            committer: None,
            amend: false,
            allow_empty: true,
        })
        .unwrap();

    rt.exec("SELECT * FROM products AS OF BRANCH 'main'");
}
