use crate::runtime_ext::RuntimeTestExt;
use reddb::application::{
    Author, CheckoutInput, CheckoutTarget, CreateBranchInput, CreateCommitInput, VcsUseCases,
};
use reddb::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
use reddb::storage::query::unified::UnifiedRecord;
use reddb::RedDBRuntime;
use reddb_types::Value;

fn rt() -> RedDBRuntime {
    RedDBRuntime::in_memory().expect("in-memory runtime")
}

fn author() -> Author {
    Author {
        name: "test".to_string(),
        email: "test@reddb.io".to_string(),
    }
}

fn vcs(rt: &RedDBRuntime) -> VcsUseCases<'_, RedDBRuntime> {
    VcsUseCases::new(rt)
}

fn commit(rt: &RedDBRuntime, conn: u64, msg: &str) -> String {
    vcs(rt)
        .commit(CreateCommitInput {
            connection_id: conn,
            message: msg.to_string(),
            author: author(),
            committer: None,
            amend: false,
            allow_empty: true,
        })
        .expect("commit")
        .hash
}

fn checkout_branch(rt: &RedDBRuntime, conn: u64, branch: &str) {
    vcs(rt)
        .checkout(CheckoutInput {
            connection_id: conn,
            target: CheckoutTarget::Branch(branch.to_string()),
            force: false,
        })
        .expect("checkout branch");
}

fn text<'a>(record: &'a UnifiedRecord, field: &str) -> &'a str {
    match record.get(field) {
        Some(Value::Text(value)) => value.as_ref(),
        other => panic!("expected text field {field}, got {other:?} in {record:?}"),
    }
}

fn head_field(rt: &RedDBRuntime, field: &str) -> String {
    let status = rt.exec(&format!("SELECT {field} FROM red.status"));
    assert_eq!(status.result.records.len(), 1, "expected one status row");
    text(&status.result.records[0], field).to_string()
}

fn head_commit_message(rt: &RedDBRuntime) -> String {
    let commits = rt.exec("SELECT message FROM red.commits ORDER BY height DESC LIMIT 1");
    assert_eq!(commits.result.records.len(), 1);
    text(&commits.result.records[0], "message").to_string()
}

#[test]
fn rql_checkpoint_creates_commit_at_head() {
    let rt = rt();
    set_current_connection_id(1);
    commit(&rt, 1, "root");

    rt.exec("CHECKPOINT 'rql checkpoint' AUTHOR 'Ada <ada@reddb.io>'");

    assert_eq!(head_commit_message(&rt), "rql checkpoint");
    clear_current_connection_id();
}

#[test]
fn rql_checkout_switches_head_ref() {
    let rt = rt();
    set_current_connection_id(2);
    let c1 = commit(&rt, 2, "root");
    vcs(&rt)
        .branch_create(CreateBranchInput {
            name: "feature".to_string(),
            from: Some(c1),
            connection_id: 2,
        })
        .expect("branch");

    rt.exec("CHECKOUT feature");

    assert_eq!(head_field(&rt, "head_ref"), "refs/heads/feature");
    clear_current_connection_id();
}

#[test]
fn rql_reset_soft_and_hard_move_head() {
    let rt = rt();
    set_current_connection_id(3);
    let c1 = commit(&rt, 3, "c1");
    commit(&rt, 3, "c2");

    rt.exec(&format!("RESET SOFT TO {c1}"));
    assert_eq!(head_field(&rt, "head_commit"), c1);

    rt.exec(&format!("RESET HARD TO {c1}"));
    assert_eq!(head_field(&rt, "head_commit"), c1);
    clear_current_connection_id();
}

#[test]
fn rql_merge_fast_forward_then_checkpoint_round_trip() {
    let rt = rt();
    set_current_connection_id(4);
    commit(&rt, 4, "root");
    vcs(&rt)
        .branch_create(CreateBranchInput {
            name: "feature".to_string(),
            from: None,
            connection_id: 4,
        })
        .expect("branch");
    checkout_branch(&rt, 4, "feature");
    let feat = commit(&rt, 4, "feat-1");

    rt.exec("CHECKOUT main");
    rt.exec("MERGE 'feature'");
    assert_eq!(head_field(&rt, "head_ref"), "refs/heads/main");
    assert_eq!(head_field(&rt, "head_commit"), feat);

    rt.exec("CHECKPOINT 'post-merge'");
    assert_eq!(head_commit_message(&rt), "post-merge");
    clear_current_connection_id();
}

#[test]
fn rql_cherry_pick_creates_commit_on_head() {
    let rt = rt();
    set_current_connection_id(5);
    commit(&rt, 5, "root");
    vcs(&rt)
        .branch_create(CreateBranchInput {
            name: "feature".to_string(),
            from: None,
            connection_id: 5,
        })
        .expect("branch");
    checkout_branch(&rt, 5, "feature");
    let feat = commit(&rt, 5, "feat payload");
    checkout_branch(&rt, 5, "main");

    rt.exec(&format!("CHERRY PICK {feat}"));
    assert!(
        head_commit_message(&rt).starts_with("cherry-pick: "),
        "expected cherry-pick commit at head"
    );
    clear_current_connection_id();
}

#[test]
fn rql_revert_creates_commit_on_head() {
    let rt = rt();
    set_current_connection_id(6);
    commit(&rt, 6, "root");
    let target = commit(&rt, 6, "feature: thing");
    commit(&rt, 6, "unrelated");

    rt.exec(&format!("REVERT {target}"));
    assert!(
        head_commit_message(&rt).starts_with("Revert \""),
        "expected revert commit at head"
    );
    clear_current_connection_id();
}

#[test]
fn rql_resolve_conflict_reaches_port() {
    let rt = rt();
    set_current_connection_id(7);
    commit(&rt, 7, "root");
    let theirs = rt
        .execute_query("RESOLVE CONFLICT 'missing/1' USING THEIRS")
        .expect_err("no such conflict");
    assert!(
        format!("{theirs}").to_lowercase().contains("not found"),
        "expected not-found error, got `{theirs}`"
    );
    let ours = rt
        .execute_query("RESOLVE CONFLICT 'missing/2' USING OURS")
        .expect_err("no such conflict");
    assert!(
        format!("{ours}").to_lowercase().contains("not found"),
        "expected not-found error, got `{ours}`"
    );
    clear_current_connection_id();
}
