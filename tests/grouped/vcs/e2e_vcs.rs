//! End-to-end tests for the VCS ("Git for Data") surface.

use crate::support::in_memory_runtime;
use reddb::application::vcs::{
    AsOfSpec, Author, CheckoutInput, CheckoutTarget, Commit, CreateBranchInput, CreateCommitInput,
    CreateTagInput, DiffInput, LogInput, LogRange, MergeInput, MergeOpts, MergeStrategy, Ref,
    ResetInput, ResetMode, StatusInput,
};
use reddb::application::VcsUseCases;
use reddb::RedDBRuntime;

fn author() -> Author {
    Author {
        name: "test".into(),
        email: "test@reddb.io".into(),
    }
}

fn vcs(rt: &RedDBRuntime) -> VcsUseCases<'_, RedDBRuntime> {
    VcsUseCases::new(rt)
}

fn commit(rt: &RedDBRuntime, conn: u64, msg: &str) -> Commit {
    vcs(rt)
        .commit(CreateCommitInput {
            connection_id: conn,
            message: msg.into(),
            author: author(),
            committer: None,
            amend: false,
            allow_empty: true,
        })
        .expect("commit")
}

fn branch_create(rt: &RedDBRuntime, conn: u64, name: &str) -> Ref {
    vcs(rt)
        .branch_create(CreateBranchInput {
            name: name.into(),
            from: None,
            connection_id: conn,
        })
        .expect("branch create")
}

fn checkout(rt: &RedDBRuntime, conn: u64, name: &str) {
    vcs(rt)
        .checkout(CheckoutInput {
            connection_id: conn,
            target: CheckoutTarget::Branch(name.into()),
            force: false,
        })
        .expect("checkout");
}

fn branch_target(rt: &RedDBRuntime, full_ref: &str) -> String {
    vcs(rt)
        .branch_list()
        .expect("branch_list")
        .into_iter()
        .find(|r| r.name == full_ref)
        .expect("branch ref")
        .target
}

fn divergent_setup(rt: &RedDBRuntime) {
    commit(rt, 1, "root");
    branch_create(rt, 1, "alpha");
    checkout(rt, 1, "alpha");
    commit(rt, 1, "alpha-1");
    checkout(rt, 1, "main");
    commit(rt, 1, "main-1");
}

#[test]
fn commit_and_log_linear_history() {
    let rt = in_memory_runtime();
    let (c1, c2, c3) = (
        commit(&rt, 1, "first"),
        commit(&rt, 1, "second"),
        commit(&rt, 1, "third"),
    );
    assert_eq!((c1.height, c2.height, c3.height), (0, 1, 2));
    assert_eq!(c2.parents, vec![c1.hash.clone()]);
    assert_eq!(c3.parents, vec![c2.hash.clone()]);

    let log = vcs(&rt)
        .log(LogInput {
            connection_id: 1,
            range: LogRange::default(),
        })
        .expect("log");
    assert_eq!(
        log.iter().map(|c| c.hash.as_str()).collect::<Vec<_>>(),
        [c3.hash.as_str(), c2.hash.as_str(), c1.hash.as_str()]
    );
}

#[test]
fn branches_and_checkout() {
    let rt = in_memory_runtime();
    let c1 = commit(&rt, 1, "root");
    let feature = branch_create(&rt, 1, "feature-x");
    assert_eq!(
        (feature.name.as_str(), feature.target.as_str()),
        ("refs/heads/feature-x", c1.hash.as_str())
    );

    let names: Vec<String> = vcs(&rt)
        .branch_list()
        .expect("branch_list")
        .into_iter()
        .map(|r| r.name)
        .collect();
    assert!(
        names.contains(&"refs/heads/main".into()) && names.contains(&"refs/heads/feature-x".into())
    );

    checkout(&rt, 1, "feature-x");
    let c2 = commit(&rt, 1, "on-feature");
    assert_eq!(c2.parents, vec![c1.hash.clone()]);
    assert_eq!(branch_target(&rt, "refs/heads/feature-x"), c2.hash);
    assert_eq!(branch_target(&rt, "refs/heads/main"), c1.hash);
}

#[test]
fn tags_pin_commits() {
    let rt = in_memory_runtime();
    let c1 = commit(&rt, 1, "v1");
    let tag = vcs(&rt)
        .tag(CreateTagInput {
            name: "v1.0".into(),
            target: c1.hash.clone(),
            annotation: None,
        })
        .expect("tag create");
    assert_eq!(
        (tag.name.as_str(), tag.target.as_str()),
        ("refs/tags/v1.0", c1.hash.as_str())
    );
    assert!(vcs(&rt)
        .tag_list()
        .expect("tag_list")
        .iter()
        .any(|r| r.name == "refs/tags/v1.0"));
}

#[test]
fn resolve_commitish_multiple_forms() {
    let rt = in_memory_runtime();
    let c1 = commit(&rt, 1, "only");
    for spec in [c1.hash.as_str(), &c1.hash[..10], "main", "refs/heads/main"] {
        assert_eq!(vcs(&rt).resolve_commitish(spec).expect("resolve"), c1.hash);
    }
}

#[test]
fn resolve_as_of_by_snapshot_and_commit_and_branch() {
    let rt = in_memory_runtime();
    let (c1, c2) = (commit(&rt, 1, "c1"), commit(&rt, 1, "c2"));
    assert_eq!(
        vcs(&rt)
            .resolve_as_of(AsOfSpec::Commit(c1.hash))
            .expect("c1"),
        c1.root_xid
    );
    assert_eq!(
        vcs(&rt)
            .resolve_as_of(AsOfSpec::Commit(c2.hash))
            .expect("c2"),
        c2.root_xid
    );
    assert_eq!(
        vcs(&rt)
            .resolve_as_of(AsOfSpec::Branch("main".into()))
            .expect("main"),
        c2.root_xid
    );
    assert_eq!(
        vcs(&rt)
            .resolve_as_of(AsOfSpec::Snapshot(12345))
            .expect("snap"),
        12345
    );
}

#[test]
fn lca_finds_common_ancestor() {
    let rt = in_memory_runtime();
    let c1 = commit(&rt, 1, "root");
    branch_create(&rt, 1, "alpha");
    checkout(&rt, 1, "alpha");
    let c2 = commit(&rt, 1, "alpha-1");
    checkout(&rt, 2, "main");
    let c3 = commit(&rt, 2, "main-1");
    assert_eq!(
        vcs(&rt).lca(&c2.hash, &c3.hash).expect("lca"),
        Some(c1.hash)
    );
}

#[test]
fn fast_forward_merge_advances_branch() {
    let rt = in_memory_runtime();
    commit(&rt, 1, "root");
    branch_create(&rt, 1, "feature");
    checkout(&rt, 1, "feature");
    commit(&rt, 1, "feat-1");
    let c3 = commit(&rt, 1, "feat-2");

    checkout(&rt, 1, "main");
    let outcome = vcs(&rt)
        .merge(MergeInput {
            connection_id: 1,
            from: "feature".into(),
            opts: MergeOpts::default(),
            author: author(),
        })
        .expect("fast-forward merge");
    assert!(outcome.fast_forward && outcome.is_clean());
    assert_eq!(outcome.merge_commit.expect("merge commit").hash, c3.hash);
    assert_eq!(branch_target(&rt, "refs/heads/main"), c3.hash);
}

#[test]
fn non_fast_forward_merge_creates_commit_without_pending_state() {
    let rt = in_memory_runtime();
    divergent_setup(&rt);
    let outcome = vcs(&rt)
        .merge(MergeInput {
            connection_id: 1,
            from: "alpha".into(),
            opts: MergeOpts::default(),
            author: author(),
        })
        .expect("non-ff merge");
    assert!(!outcome.fast_forward);
    assert_eq!(outcome.merge_commit.expect("merge commit").parents.len(), 2);
    assert!(outcome.merge_state_id.is_none());
}

#[test]
fn ff_only_strategy_refuses_non_ff() {
    let rt = in_memory_runtime();
    divergent_setup(&rt);
    let err = vcs(&rt)
        .merge(MergeInput {
            connection_id: 1,
            from: "alpha".into(),
            opts: MergeOpts {
                strategy: MergeStrategy::FastForwardOnly,
                message: None,
                abort_on_conflict: false,
            },
            author: author(),
        })
        .expect_err("ff-only must refuse");
    assert!(
        err.to_string().contains("not a fast-forward"),
        "got `{err}`"
    );
}

#[test]
fn reset_soft_moves_branch_back() {
    let rt = in_memory_runtime();
    let c1 = commit(&rt, 1, "c1");
    commit(&rt, 1, "c2");
    commit(&rt, 1, "c3");
    vcs(&rt)
        .reset(ResetInput {
            connection_id: 1,
            target: c1.hash.clone(),
            mode: ResetMode::Soft,
        })
        .expect("reset soft");
    assert_eq!(
        vcs(&rt)
            .status(StatusInput { connection_id: 1 })
            .expect("status")
            .head_commit
            .as_deref(),
        Some(c1.hash.as_str())
    );
    assert_eq!(branch_target(&rt, "refs/heads/main"), c1.hash);
}

#[test]
fn reset_hard_restores_target_head() {
    let rt = in_memory_runtime();
    let c1 = commit(&rt, 1, "c1");
    commit(&rt, 1, "c2");
    vcs(&rt)
        .reset(ResetInput {
            connection_id: 1,
            target: c1.hash.clone(),
            mode: ResetMode::Hard,
        })
        .expect("reset --hard");
    assert_eq!(
        vcs(&rt)
            .status(StatusInput { connection_id: 1 })
            .expect("status")
            .head_commit,
        Some(c1.hash)
    );
}

#[test]
fn diff_empty_when_no_user_data_changes() {
    let rt = in_memory_runtime();
    let (c1, c2) = (commit(&rt, 1, "c1"), commit(&rt, 1, "c2"));
    let diff = vcs(&rt)
        .diff(DiffInput {
            from: c1.hash.clone(),
            to: c2.hash.clone(),
            collection: None,
            summary_only: true,
        })
        .expect("diff");
    assert_eq!((diff.added, diff.removed, diff.modified), (0, 0, 0));
    assert_eq!((diff.from, diff.to), (c1.hash, c2.hash));
}

#[test]
fn status_reflects_checkout() {
    let rt = in_memory_runtime();
    commit(&rt, 7, "c1");
    branch_create(&rt, 7, "side");
    checkout(&rt, 7, "side");
    assert_eq!(
        vcs(&rt)
            .status(StatusInput { connection_id: 7 })
            .expect("status")
            .head_ref
            .as_deref(),
        Some("refs/heads/side")
    );
}
