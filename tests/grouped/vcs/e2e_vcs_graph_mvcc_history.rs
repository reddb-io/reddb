//! Versioned GRAPH collections retain MVCC history (Phase 3 of the multi-model
//! versioning rollout; non-versioned graphs keep last-writer-wins semantics).

use std::path::Path;
use std::sync::Arc;

use crate::support::{exec, only_record};
use reddb::application::{
    Author, CheckoutInput, CheckoutTarget, CreateBranchInput, CreateCommitInput, CreateEdgeInput,
    CreateNodeInput, CreateTagInput, DiffChange, DiffInput, MergeInput, MergeOpts, StatusInput,
    VcsUseCases,
};
use reddb::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
use reddb::storage::{EntityData, EntityId};
use reddb::{EntityUseCases, RedDBOptions, RedDBRuntime};
use reddb_types::Value;

struct ConnGuard;
impl Drop for ConnGuard {
    fn drop(&mut self) {
        clear_current_connection_id();
    }
}

fn conn_scope(conn: u64) -> ConnGuard {
    set_current_connection_id(conn);
    ConnGuard
}

fn rt() -> Arc<RedDBRuntime> {
    Arc::new(RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("in-memory runtime"))
}

fn author() -> Author {
    Author {
        name: "test".into(),
        email: "test@reddb.io".into(),
    }
}

fn vcs(rt: &RedDBRuntime) -> VcsUseCases<'_, RedDBRuntime> {
    VcsUseCases::new(rt)
}

fn setup_versioned_graph(rt: &RedDBRuntime, col: &str) {
    exec(rt, &format!("CREATE GRAPH {col}"));
    vcs(rt).set_versioned(col, true).expect("set_versioned");
}

fn commit(rt: &RedDBRuntime, conn: u64, msg: &str) -> String {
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
        .hash
}

fn create_branch(rt: &RedDBRuntime, conn: u64, name: &str) {
    vcs(rt)
        .branch_create(CreateBranchInput {
            name: name.into(),
            from: None,
            connection_id: conn,
        })
        .expect("branch");
}

fn checkout(rt: &RedDBRuntime, conn: u64, branch: &str) {
    set_current_connection_id(conn);
    vcs(rt)
        .checkout(CheckoutInput {
            connection_id: conn,
            target: CheckoutTarget::Branch(branch.into()),
            force: false,
        })
        .expect("checkout");
}

fn merge_branch(rt: &RedDBRuntime, conn: u64, from: &str) -> reddb::application::MergeOutcome {
    vcs(rt)
        .merge(MergeInput {
            connection_id: conn,
            from: from.into(),
            opts: MergeOpts::default(),
            author: author(),
        })
        .expect("merge")
}

fn vcs_status(rt: &RedDBRuntime, conn: u64) -> reddb::application::Status {
    vcs(rt)
        .status(StatusInput {
            connection_id: conn,
        })
        .expect("status")
}

fn diff_col(
    rt: &RedDBRuntime,
    from: &str,
    to: &str,
    col: &str,
    summary_only: bool,
) -> reddb::application::Diff {
    vcs(rt)
        .diff(DiffInput {
            from: from.into(),
            to: to.into(),
            collection: Some(col.into()),
            summary_only,
        })
        .expect("diff")
}

fn copy_db_with_wal(src: &Path, dst: &Path) {
    std::fs::copy(src, dst).expect("copy db");
    let wal = reddb_file::unified_wal_path(src);
    if wal.exists() {
        std::fs::copy(wal, reddb_file::unified_wal_path(dst)).expect("copy WAL");
    }
}

fn extract_rid(res: &reddb::runtime::RuntimeQueryResult) -> u64 {
    match only_record(res).get("rid") {
        Some(Value::UnsignedInteger(rid)) => *rid,
        Some(Value::Integer(rid)) => *rid as u64,
        Some(Value::Text(rid)) => rid.parse().expect("rid text -> u64"),
        other => panic!("expected rid, got {other:?}"),
    }
}

fn insert_node(rt: &RedDBRuntime, col: &str, label: &str, score: i64) -> u64 {
    extract_rid(&exec(rt, &format!("INSERT INTO {col} NODE (label, node_type, score) VALUES ('{label}', 'person', {score}) RETURNING rid")))
}

fn insert_edge(rt: &RedDBRuntime, col: &str, from: u64, to: u64) -> u64 {
    extract_rid(&exec(rt, &format!("INSERT INTO {col} EDGE (label, from_rid, to_rid, weight) VALUES ('knows', {from}, {to}, 1.0) RETURNING rid")))
}

fn create_native_edge(rt: &RedDBRuntime, col: &str, from: EntityId, to: EntityId) -> EntityId {
    EntityUseCases::new(rt)
        .create_edge(CreateEdgeInput {
            collection: col.into(),
            label: "knows".into(),
            from,
            to,
            weight: Some(1.0),
            properties: vec![],
            metadata: vec![],
        })
        .expect("create_edge")
        .id
}

fn update_score(rt: &RedDBRuntime, col: &str, label: &str, value: i64) {
    exec(
        rt,
        &format!("UPDATE {col} NODES SET score = {value} WHERE label = '{label}'"),
    );
}

fn read_single_score(rt: &RedDBRuntime, sql: &str) -> Option<i64> {
    let res = exec(rt, sql);
    assert!(
        res.result.records.len() <= 1,
        "at most one visible version for `{sql}`"
    );
    res.result
        .records
        .first()
        .map(|rec| match rec.get("score").or_else(|| rec.get("SCORE")) {
            Some(Value::Integer(v)) => *v,
            Some(Value::UnsignedInteger(v)) => *v as i64,
            Some(Value::Float(v)) => *v as i64,
            other => panic!("expected int score, got {other:?} for `{sql}`"),
        })
}

fn as_of_score(rt: &RedDBRuntime, col: &str, label: &str, hash: &str) -> Option<i64> {
    read_single_score(
        rt,
        &format!("SELECT score FROM {col} AS OF COMMIT '{hash}' WHERE label = '{label}'"),
    )
}

fn live_score(rt: &RedDBRuntime, col: &str, label: &str) -> Option<i64> {
    read_single_score(
        rt,
        &format!("SELECT score FROM {col} WHERE label = '{label}'"),
    )
}

fn assert_main_ref(rt: &RedDBRuntime, expected: &str) {
    let refs = vcs(rt).branch_list().expect("branch_list");
    assert_eq!(
        refs.iter()
            .find(|r| r.name == "refs/heads/main")
            .expect("main")
            .target,
        expected
    );
}

#[test]
fn graph_branch_checkout_isolates_writes_from_main() {
    let _g = conn_scope(70008);
    let rt = rt();
    setup_versioned_graph(&rt, "graph_branch_isolation");
    insert_node(&rt, "graph_branch_isolation", "alice", 1);
    commit(&rt, 70008, "base");
    create_branch(&rt, 70008, "agent");
    checkout(&rt, 70008, "agent");
    insert_node(&rt, "graph_branch_isolation", "agent-node", 2);
    commit(&rt, 70008, "agent write");
    checkout(&rt, 70008, "main");
    assert_eq!(live_score(&rt, "graph_branch_isolation", "alice"), Some(1));
    assert_eq!(
        live_score(&rt, "graph_branch_isolation", "agent-node"),
        None
    );
}

#[test]
fn graph_branches_isolate_updates_deletes_rollback_and_recovery() {
    check_graph_branch_recovery(false);
}

#[test]
fn graph_branches_isolate_updates_deletes_in_paged_recovery() {
    check_graph_branch_recovery(true);
}

fn check_graph_branch_recovery(paged: bool) {
    let _g = conn_scope(70101);
    let dir = tempfile::tempdir().expect("dir");
    let path = dir.path().join("branches.rdb");
    let open = || {
        let opts = RedDBOptions::persistent(&path);
        let opts = if paged {
            opts.with_storage_profile(reddb::StorageDeployPreset::Serverless.selection())
                .expect("paged")
        } else {
            opts
        };
        RedDBRuntime::with_options(opts).expect("runtime")
    };
    let col = "branch_graph";
    let (base, main, agent);
    {
        let rt = open();
        setup_versioned_graph(&rt, col);
        let alice = insert_node(&rt, col, "alice", 10);
        let bob = insert_node(&rt, col, "bob", 10);
        base = commit(&rt, 70101, "base");
        create_branch(&rt, 70101, "agent");
        update_score(&rt, col, "alice", 20);
        exec(&rt, &format!("DELETE FROM {col} WHERE rid = {bob}"));
        main = commit(&rt, 70101, "main update and delete");

        checkout(&rt, 70102, "agent");
        assert_eq!(
            (live_score(&rt, col, "alice"), live_score(&rt, col, "bob")),
            (Some(10), Some(10))
        );
        update_score(&rt, col, "bob", 30);
        exec(&rt, &format!("DELETE FROM {col} WHERE rid = {alice}"));
        assert_eq!(
            (live_score(&rt, col, "alice"), live_score(&rt, col, "bob")),
            (None, Some(30))
        );
        assert!(rt
            .get_collection_entity(col, EntityId::new(alice))
            .expect("get")
            .is_none());

        exec(&rt, "BEGIN");
        update_score(&rt, col, "bob", 40);
        assert_eq!(live_score(&rt, col, "bob"), Some(40));
        checkout(&rt, 70103, "agent");
        assert_eq!(live_score(&rt, col, "bob"), Some(30));
        set_current_connection_id(70102);
        exec(&rt, "ROLLBACK");
        assert_eq!(live_score(&rt, col, "bob"), Some(30));
        agent = commit(&rt, 70102, "agent update and delete");

        checkout(&rt, 70101, "main");
        assert_eq!(
            (live_score(&rt, col, "alice"), live_score(&rt, col, "bob")),
            (Some(20), None)
        );
        let page = rt.scan_collection(col, None, 10).expect("scan");
        assert_eq!((page.total, page.items[0].logical_id().raw()), (1, alice));
        rt.checkpoint().expect("checkpoint");
    }
    let rt = open();
    checkout(&rt, 70101, "main");
    assert_eq!(
        (live_score(&rt, col, "alice"), live_score(&rt, col, "bob")),
        (Some(20), None)
    );
    checkout(&rt, 70102, "agent");
    assert_eq!(
        (live_score(&rt, col, "alice"), live_score(&rt, col, "bob")),
        (None, Some(30))
    );
    for (hash, a, b) in [
        (&base, Some(10), Some(10)),
        (&main, Some(20), None),
        (&agent, None, Some(30)),
    ] {
        assert_eq!(
            (
                as_of_score(&rt, col, "alice", hash),
                as_of_score(&rt, col, "bob", hash)
            ),
            (a, b)
        );
    }
}

#[test]
fn graph_native_entity_reads_hide_pending_writes() {
    let _g = conn_scope(70028);
    let rt = rt();
    let col = "graph_native_visibility";
    setup_versioned_graph(&rt, col);
    exec(&rt, "BEGIN");
    let pending = insert_node(&rt, col, "pending", 2);
    assert!(rt
        .get_collection_entity(col, EntityId::new(pending))
        .expect("own")
        .is_some());
    assert_eq!(rt.scan_collection(col, None, 1).expect("own scan").total, 1);

    set_current_connection_id(70029);
    assert!(rt
        .get_collection_entity(col, EntityId::new(pending))
        .expect("other")
        .is_none());
    let page = rt.scan_collection(col, None, 10).expect("other scan");
    assert!(page.items.is_empty() && page.total == 0 && page.next.is_none());

    set_current_connection_id(70028);
    exec(&rt, "ROLLBACK");
    assert!(rt
        .get_collection_entity(col, EntityId::new(pending))
        .expect("after rollback")
        .is_none());
}

#[test]
fn graph_native_reads_resolve_logical_versions_and_transaction_snapshots() {
    let (writer, reader, col) = (70030, 70031, "graph_native_versions");
    let _g = conn_scope(writer);
    let rt = rt();
    setup_versioned_graph(&rt, col);
    let id = insert_node(&rt, col, "alice", 1);
    let read = || {
        let entity = rt
            .get_collection_entity(col, EntityId::new(id))
            .expect("get")
            .expect("visible");
        let page = rt.scan_collection(col, None, 1).expect("scan");
        assert!(page.total == 1 && page.next.is_none() && page.items[0].id == entity.id);
        let EntityData::Node(node) = entity.data else {
            panic!("expected node");
        };
        node.properties.get("score").cloned()
    };

    set_current_connection_id(reader);
    exec(&rt, "BEGIN ISOLATION LEVEL REPEATABLE READ");
    assert_eq!(read(), Some(Value::Integer(1)));
    set_current_connection_id(writer);
    update_score(&rt, col, "alice", 2);
    assert_eq!(read(), Some(Value::Integer(2)));
    set_current_connection_id(reader);
    assert_eq!(read(), Some(Value::Integer(1)));
    exec(&rt, "COMMIT");
    assert_eq!(read(), Some(Value::Integer(2)));
    set_current_connection_id(writer);
    exec(&rt, "BEGIN");
    exec(&rt, &format!("DELETE FROM {col} WHERE rid = {id}"));
    set_current_connection_id(reader);
    assert_eq!(read(), Some(Value::Integer(2)));
    set_current_connection_id(writer);
    exec(&rt, "ROLLBACK");
    assert_eq!(read(), Some(Value::Integer(2)));
}

#[test]
fn graph_fast_forward_applies_data_and_preserves_independent_writers() {
    let conn = 70018;
    let _g = conn_scope(conn);
    let dir = tempfile::tempdir().expect("dir");
    let path = dir.path().join("fast-forward.rdb");
    let col = "graph_ff";
    let (base, source);
    {
        let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).expect("open");
        setup_versioned_graph(&rt, col);
        insert_node(&rt, col, "base", 1);
        base = commit(&rt, conn, "base");
        create_branch(&rt, conn, "agent");
        checkout(&rt, conn, "agent");
        update_score(&rt, col, "base", 2);
        insert_node(&rt, col, "new", 2);
        source = commit(&rt, conn, "source");
        checkout(&rt, conn, "main");
        assert_eq!(
            (live_score(&rt, col, "base"), live_score(&rt, col, "new")),
            (Some(1), None)
        );

        let outcome = merge_branch(&rt, conn, "agent");
        assert!(outcome.fast_forward);
        assert_eq!(outcome.merge_commit.expect("commit").hash, source);
        assert_main_ref(&rt, &source);
        assert_eq!(
            (live_score(&rt, col, "base"), live_score(&rt, col, "new")),
            (Some(2), Some(2))
        );
        update_score(&rt, col, "base", 3);
        checkout(&rt, conn, "agent");
        assert_eq!(live_score(&rt, col, "base"), Some(2));
        update_score(&rt, col, "base", 4);
        checkout(&rt, conn, "main");
        assert_eq!(live_score(&rt, col, "base"), Some(3));
        rt.checkpoint().expect("checkpoint");
    }
    let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).expect("reopen");
    checkout(&rt, conn, "main");
    assert_eq!(live_score(&rt, col, "base"), Some(3));
    checkout(&rt, conn, "agent");
    assert_eq!(live_score(&rt, col, "base"), Some(4));
    assert_eq!(
        (
            as_of_score(&rt, col, "base", &base),
            as_of_score(&rt, col, "base", &source)
        ),
        (Some(1), Some(2))
    );
}

#[test]
fn graph_clean_divergent_merge_applies_source_and_preserves_target() {
    let (conn, col) = (70019, "graph_merge_guard");
    let _g = conn_scope(conn);
    let rt = rt();
    setup_versioned_graph(&rt, col);
    insert_node(&rt, col, "base", 1);
    commit(&rt, conn, "base");
    create_branch(&rt, conn, "agent");
    checkout(&rt, conn, "agent");
    insert_node(&rt, col, "agent", 2);
    commit(&rt, conn, "agent write");
    checkout(&rt, conn, "main");
    insert_node(&rt, col, "main", 3);
    let main_head = commit(&rt, conn, "main write");

    let outcome = merge_branch(&rt, conn, "agent");
    assert!(!outcome.fast_forward);
    let merged = outcome.merge_commit.expect("merge commit");
    assert_eq!(merged.parents[0], main_head);
    assert_main_ref(&rt, &merged.hash);
    assert_eq!(
        (
            live_score(&rt, col, "base"),
            live_score(&rt, col, "agent"),
            live_score(&rt, col, "main")
        ),
        (Some(1), Some(2), Some(3))
    );
    assert_eq!(as_of_score(&rt, col, "agent", &main_head), None);
    checkout(&rt, conn, "agent");
    assert_eq!(live_score(&rt, col, "main"), None);
}

#[test]
fn graph_commit_excludes_transactions_still_open_at_checkpoint() {
    let (cp_conn, wr_conn, col) = (70011, 70012, "graph_checkpoint_snapshot");
    let _g = conn_scope(cp_conn);
    let rt = rt();
    setup_versioned_graph(&rt, col);
    insert_node(&rt, col, "existing", 1);
    commit(&rt, cp_conn, "base");

    set_current_connection_id(wr_conn);
    exec(&rt, "BEGIN");
    insert_node(&rt, col, "pending", 1);
    update_score(&rt, col, "existing", 2);
    set_current_connection_id(cp_conn);
    let checkpoint = commit(&rt, cp_conn, "checkpoint");
    vcs(&rt)
        .tag(CreateTagInput {
            name: "checkpoint".into(),
            target: checkpoint.clone(),
            annotation: None,
        })
        .expect("tag");
    set_current_connection_id(wr_conn);
    exec(&rt, "COMMIT");
    set_current_connection_id(cp_conn);

    assert_eq!(
        (
            as_of_score(&rt, col, "pending", &checkpoint),
            as_of_score(&rt, col, "existing", &checkpoint)
        ),
        (None, Some(1))
    );
    for spec in ["BRANCH 'main'", "TAG 'checkpoint'"] {
        assert_eq!(
            read_single_score(
                &rt,
                &format!("SELECT score FROM {col} AS OF {spec} WHERE label = 'existing'")
            ),
            Some(1)
        );
    }
    assert_eq!(live_score(&rt, col, "pending"), Some(1));
    let after = commit(&rt, cp_conn, "writer committed");
    let diff = diff_col(&rt, &checkpoint, &after, col, true);
    assert_eq!((diff.added, diff.removed, diff.modified), (1, 0, 1));

    set_current_connection_id(wr_conn);
    exec(&rt, "BEGIN");
    update_score(&rt, col, "existing", 3);
    assert_eq!(as_of_score(&rt, col, "existing", &checkpoint), Some(1));
    exec(&rt, "ROLLBACK");
}

#[test]
fn graph_autocommit_insert_is_absent_from_earlier_checkpoint() {
    let _g = conn_scope(70020);
    let rt = rt();
    setup_versioned_graph(&rt, "graph_insert_history");
    let before = commit(&rt, 70020, "before insert");
    insert_node(&rt, "graph_insert_history", "later", 2);
    commit(&rt, 70020, "after insert");
    assert_eq!(
        as_of_score(&rt, "graph_insert_history", "later", &before),
        None
    );
}

#[test]
fn graph_autocommit_insert_invalidates_cached_reads() {
    let _g = conn_scope(70030);
    let rt = rt();
    exec(&rt, "SET CONFIG runtime.result_cache.enabled = true");
    setup_versioned_graph(&rt, "graph_insert_cache");
    assert_eq!(live_score(&rt, "graph_insert_cache", "later"), None);
    assert_eq!(live_score(&rt, "graph_insert_cache", "later"), None);
    insert_node(&rt, "graph_insert_cache", "later", 2);
    assert_eq!(live_score(&rt, "graph_insert_cache", "later"), Some(2));
}

#[test]
fn graph_autocommit_node_and_edge_history_survives_reopen() {
    let (conn, col) = (70021, "graph_insert_reopen");
    let _g = conn_scope(conn);
    let dir = tempfile::tempdir().expect("dir");
    let path = dir.path().join("graph-insert.rdb");
    let (before, after);
    {
        let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).expect("open");
        setup_versioned_graph(&rt, col);
        let first = insert_node(&rt, col, "first", 1);
        before = commit(&rt, conn, "before insert");
        let second = insert_node(&rt, col, "second", 2);
        insert_edge(&rt, col, first, second);
        after = commit(&rt, conn, "after insert");
    }
    let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).expect("reopen");
    assert_eq!(
        (
            as_of_score(&rt, col, "second", &before),
            as_of_score(&rt, col, "second", &after)
        ),
        (None, Some(2))
    );
    let edge_at = |h: &str| {
        exec(
            &rt,
            &format!("SELECT weight FROM {col} AS OF COMMIT '{h}' WHERE label = 'knows'"),
        )
        .result
        .records
        .len()
    };
    assert_eq!((edge_at(&before), edge_at(&after)), (0, 1));
    let diff = diff_col(&rt, &before, &after, col, true);
    assert_eq!((diff.added, diff.removed, diff.modified), (2, 0, 0));
}

#[test]
fn graph_native_node_and_edge_history_survives_reopen() {
    let (conn, col) = (70024, "graph_native_history");
    let _g = conn_scope(conn);
    let dir = tempfile::tempdir().expect("dir");
    let path = dir.path().join("graph-native.rdb");
    let (before, after, after_tx);
    {
        let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).expect("open");
        setup_versioned_graph(&rt, col);
        let entities = EntityUseCases::new(&rt);
        let node = |label: &str, score: i64| {
            entities
                .create_node(CreateNodeInput {
                    collection: col.into(),
                    label: label.into(),
                    node_type: Some("person".into()),
                    properties: vec![("score".into(), Value::Integer(score))],
                    metadata: vec![],
                    embeddings: vec![],
                    table_links: vec![],
                    node_links: vec![],
                })
                .expect("node")
                .id
        };
        let first = node("first", 1);
        before = commit(&rt, conn, "before native insert");
        let second = node("second", 2);
        create_native_edge(&rt, col, first, second);
        after = commit(&rt, conn, "after native insert");
        exec(&rt, "BEGIN");
        node("third", 3);
        exec(&rt, "COMMIT");
        after_tx = commit(&rt, conn, "after native transaction");
    }
    let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).expect("reopen");
    assert_eq!(
        (
            as_of_score(&rt, col, "second", &before),
            as_of_score(&rt, col, "second", &after)
        ),
        (None, Some(2))
    );
    assert_eq!(
        (
            as_of_score(&rt, col, "third", &after),
            as_of_score(&rt, col, "third", &after_tx)
        ),
        (None, Some(3))
    );
    let diff = diff_col(&rt, &before, &after, col, true);
    assert_eq!((diff.added, diff.removed, diff.modified), (2, 0, 0));
}

#[test]
fn graph_transaction_inserts_keep_history_after_reopen() {
    let (conn, col) = (70025, "graph_transaction_history");
    let _g = conn_scope(conn);
    let dir = tempfile::tempdir().expect("dir");
    let path = dir.path().join("graph-transaction.rdb");
    let (before, after);
    {
        let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).expect("open");
        setup_versioned_graph(&rt, col);
        let first = insert_node(&rt, col, "first", 1);
        before = commit(&rt, conn, "before transaction");
        exec(&rt, "BEGIN");
        let second = insert_node(&rt, col, "second", 2);
        insert_edge(&rt, col, first, second);
        exec(&rt, "COMMIT");
        after = commit(&rt, conn, "after transaction");
    }
    let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).expect("reopen");
    assert_eq!(
        (
            as_of_score(&rt, col, "second", &before),
            as_of_score(&rt, col, "second", &after)
        ),
        (None, Some(2))
    );
    let diff = diff_col(&rt, &before, &after, col, true);
    assert_eq!((diff.added, diff.removed, diff.modified), (2, 0, 0));
}

#[test]
fn graph_checkpoint_excludes_uncommitted_insert_and_update_after_recovery() {
    let _g = conn_scope(70022);
    let dir = tempfile::tempdir().expect("dir");
    let (path, copy, col) = (
        dir.path().join("graph-live.rdb"),
        dir.path().join("graph-copy.rdb"),
        "graph_checkpoint_pending",
    );
    let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).expect("open");
    setup_versioned_graph(&rt, col);
    let existing = insert_node(&rt, col, "existing", 1);
    let other = insert_node(&rt, col, "other", 1);
    let existing_edge = insert_edge(&rt, col, existing, other);
    exec(&rt, "BEGIN");
    let pending = insert_node(&rt, col, "pending", 2);
    let edge = insert_edge(&rt, col, existing, pending);
    update_score(&rt, col, "existing", 3);
    exec(
        &rt,
        &format!("UPDATE {col} EDGES SET weight = 3 WHERE label = 'knows'"),
    );
    let changed = exec(
        &rt,
        &format!("SELECT weight FROM {col} WHERE label = 'knows'"),
    );
    assert_eq!(changed.result.records.len(), 2);
    assert!(changed
        .result
        .records
        .iter()
        .all(|r| r.get("weight") == Some(&Value::Float(3.0))));
    rt.checkpoint().expect("checkpoint");
    copy_db_with_wal(&path, &copy);

    let recovered = RedDBRuntime::with_options(RedDBOptions::persistent(&copy)).expect("recover");
    set_current_connection_id(70023);
    assert_eq!(
        (
            live_score(&recovered, col, "existing"),
            live_score(&recovered, col, "pending")
        ),
        (Some(1), None)
    );
    let mgr = recovered.db().store().get_collection(col).expect("col");
    assert!(mgr.get(EntityId::new(edge)).is_none());
    assert_eq!(mgr.get(EntityId::new(existing_edge)).expect("edge").xmax, 0);
    assert_eq!(
        only_record(&exec(
            &recovered,
            &format!("SELECT weight FROM {col} WHERE label = 'knows'")
        ))
        .get("weight"),
        Some(&Value::Float(1.0))
    );

    set_current_connection_id(70022);
    exec(&rt, "ROLLBACK");
}

#[test]
fn graph_checkpoint_does_not_recover_references_to_uncommitted_native_edge() {
    let _g = conn_scope(70026);
    let dir = tempfile::tempdir().expect("dir");
    let (path, copy, col) = (
        dir.path().join("graph-refs-live.rdb"),
        dir.path().join("graph-refs-copy.rdb"),
        "graph_pending_refs",
    );
    let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).expect("open");
    setup_versioned_graph(&rt, col);
    let (first, second) = (
        insert_node(&rt, col, "first", 1),
        insert_node(&rt, col, "second", 2),
    );
    exec(&rt, "BEGIN");
    let source = EntityId::new(first);
    let edge = create_native_edge(&rt, col, source, EntityId::new(second));
    assert!(!rt
        .db()
        .store()
        .get(col, source)
        .expect("src")
        .cross_refs()
        .iter()
        .any(|r| r.target == edge));
    assert_eq!(
        exec(&rt, "GRAPH NEIGHBORHOOD 'first' DEPTH 1")
            .result
            .records
            .len(),
        2
    );
    rt.checkpoint().expect("checkpoint");
    copy_db_with_wal(&path, &copy);

    let recovered = RedDBRuntime::with_options(RedDBOptions::persistent(&copy)).expect("recover");
    let store = recovered.db().store();
    assert!(store.get(col, edge).is_none());
    assert!(!store
        .get(col, source)
        .expect("src")
        .cross_refs()
        .iter()
        .any(|r| r.target == edge));
    assert!(!store
        .get_refs_from(source)
        .iter()
        .any(|(t, _, _)| *t == edge));
    assert_eq!(
        exec(&recovered, "GRAPH NEIGHBORHOOD 'first' DEPTH 1")
            .result
            .records
            .len(),
        1
    );
    exec(&rt, "ROLLBACK");
}

#[test]
fn graph_native_autocommit_edge_recovers_from_wal_before_checkpoint() {
    let _g = conn_scope(70027);
    let dir = tempfile::tempdir().expect("dir");
    let (path, copy, col) = (
        dir.path().join("graph-wal-live.rdb"),
        dir.path().join("graph-wal-copy.rdb"),
        "graph_wal_edge",
    );
    let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).expect("open");
    setup_versioned_graph(&rt, col);
    let (first, second) = (
        insert_node(&rt, col, "first", 1),
        insert_node(&rt, col, "second", 2),
    );
    rt.checkpoint().expect("checkpoint");
    let source = EntityId::new(first);
    let edge = create_native_edge(&rt, col, source, EntityId::new(second));
    copy_db_with_wal(&path, &copy);

    let recovered = RedDBRuntime::with_options(RedDBOptions::persistent(&copy)).expect("recover");
    let store = recovered.db().store();
    assert!(store.get(col, edge).is_some());
    assert!(!store
        .get(col, source)
        .expect("src")
        .cross_refs()
        .iter()
        .any(|r| r.target == edge));
    assert!(store
        .get_refs_from(edge)
        .iter()
        .any(|(t, _, _)| *t == source));
    assert_eq!(
        exec(&recovered, "GRAPH NEIGHBORHOOD 'first' DEPTH 1")
            .result
            .records
            .len(),
        2
    );
}

#[test]
fn graph_checkpoint_snapshot_survives_reopen() {
    let _g = conn_scope(70014);
    let dir = tempfile::tempdir().expect("dir");
    let (path, col) = (dir.path().join("graph-vcs.rdb"), "graph_reopen_snapshot");
    let (checkpoint, writer_xid);
    {
        let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).expect("open");
        setup_versioned_graph(&rt, col);
        insert_node(&rt, col, "existing", 1);
        commit(&rt, 70014, "base");
        set_current_connection_id(70015);
        exec(&rt, "BEGIN");
        writer_xid = rt.snapshot_manager().oldest_active_xid().expect("xid");
        update_score(&rt, col, "existing", 2);
        set_current_connection_id(70014);
        checkpoint = commit(&rt, 70014, "checkpoint");
        set_current_connection_id(70015);
        exec(&rt, "COMMIT");
    }
    let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).expect("reopen");
    set_current_connection_id(70014);
    assert!(rt.snapshot_manager().is_pinned(writer_xid));
    assert_eq!(
        (
            as_of_score(&rt, col, "existing", &checkpoint),
            live_score(&rt, col, "existing")
        ),
        (Some(1), Some(2))
    );
}

#[test]
fn graph_as_of_branch_observes_ref_changes_with_result_cache_enabled() {
    let (conn, col) = (70016, "graph_branch_cache");
    let _g = conn_scope(conn);
    let rt = rt();
    exec(&rt, "SET CONFIG runtime.result_cache.enabled = true");
    setup_versioned_graph(&rt, col);
    insert_node(&rt, col, "alice", 1);
    commit(&rt, conn, "base");
    update_score(&rt, col, "alice", 2);

    let q = "SELECT score FROM graph_branch_cache AS OF BRANCH 'main' WHERE label = 'alice'";
    assert_eq!(
        (read_single_score(&rt, q), read_single_score(&rt, q)),
        (Some(1), Some(1))
    );
    commit(&rt, conn, "advance main");
    assert_eq!(read_single_score(&rt, q), Some(2));
}

#[test]
fn graph_diff_reports_node_update_as_one_modified_item() {
    let (conn, col) = (70009, "graph_diff_update");
    let _g = conn_scope(conn);
    let rt = rt();
    setup_versioned_graph(&rt, col);
    let rid = insert_node(&rt, col, "alice", 1);
    let before = commit(&rt, conn, "before");
    update_score(&rt, col, "alice", 2);
    let after = commit(&rt, conn, "after");

    let diff = diff_col(&rt, &before, &after, col, false);
    assert_eq!(
        (diff.added, diff.removed, diff.modified, diff.entries.len()),
        (0, 0, 1, 1)
    );
    assert_eq!(diff.entries[0].entity_id, rid.to_string());
    let DiffChange::Modified { before, after } = &diff.entries[0].change else {
        panic!("expected modified node");
    };
    assert!(reddb::json::to_string(before)
        .expect("json")
        .contains("\"score\":1"));
    let after_s = reddb::json::to_string(after).expect("json");
    assert!(after_s.contains("\"score\":2") && after_s.contains("\"node_type\":\"person\""));
}

#[test]
fn graph_diff_reports_edge_update_as_one_modified_item() {
    let (conn, col) = (70010, "graph_edge_diff");
    let _g = conn_scope(conn);
    let rt = rt();
    setup_versioned_graph(&rt, col);
    let (alice, bob) = (
        insert_node(&rt, col, "alice", 1),
        insert_node(&rt, col, "bob", 1),
    );
    let rid = insert_edge(&rt, col, alice, bob);
    let before = commit(&rt, conn, "before");
    exec(
        &rt,
        &format!("UPDATE {col} EDGES SET weight = 2.0 WHERE label = 'knows'"),
    );
    let after = commit(&rt, conn, "after");

    let diff = diff_col(&rt, &before, &after, col, false);
    assert_eq!(
        (diff.added, diff.removed, diff.modified, diff.entries.len()),
        (0, 0, 1, 1)
    );
    assert_eq!(diff.entries[0].entity_id, rid.to_string());
    let DiffChange::Modified { before, after } = &diff.entries[0].change else {
        panic!("expected modified edge");
    };
    assert!(reddb::json::to_string(before)
        .expect("json")
        .contains("\"weight\":1"));
    let after_s = reddb::json::to_string(after).expect("json");
    assert!(
        after_s.contains("\"weight\":2")
            && after_s.contains("\"from_node\"")
            && after_s.contains("\"to_node\"")
    );
}

#[test]
fn graph_merge_detects_conflicting_updates_to_nodes_and_edges() {
    let (conn, col) = (70013, "graph_merge_conflict");
    let _g = conn_scope(conn);
    let rt = rt();
    setup_versioned_graph(&rt, col);
    let (rid, bob) = (
        insert_node(&rt, col, "alice", 1),
        insert_node(&rt, col, "bob", 1),
    );
    let edge_rid = insert_edge(&rt, col, rid, bob);
    commit(&rt, conn, "base");
    create_branch(&rt, conn, "agent");

    checkout(&rt, conn, "agent");
    update_score(&rt, col, "alice", 2);
    exec(
        &rt,
        &format!("UPDATE {col} NODES SET node_type = 'engineer' WHERE label = 'alice'"),
    );
    exec(
        &rt,
        &format!("UPDATE {col} EDGES SET weight = 2.0 WHERE label = 'knows'"),
    );
    commit(&rt, conn, "agent update");

    checkout(&rt, conn, "main");
    update_score(&rt, col, "alice", 3);
    exec(
        &rt,
        &format!("UPDATE {col} NODES SET node_type = 'manager' WHERE label = 'alice'"),
    );
    exec(
        &rt,
        &format!("UPDATE {col} EDGES SET weight = 3.0 WHERE label = 'knows'"),
    );
    let main_head = commit(&rt, conn, "main update");

    let outcome = merge_branch(&rt, conn, "agent");
    assert_eq!(outcome.conflicts.len(), 2);
    assert!(outcome.merge_commit.is_none());
    let nc = outcome
        .conflicts
        .iter()
        .find(|c| c.entity_id == rid.to_string())
        .expect("node conflict");
    assert_eq!(nc.conflicting_paths.len(), 2);
    assert!(
        nc.conflicting_paths.iter().any(|p| p == "properties.score")
            && nc.conflicting_paths.iter().any(|p| p == "node_type")
    );
    let ec = outcome
        .conflicts
        .iter()
        .find(|c| c.entity_id == edge_rid.to_string())
        .expect("edge conflict");
    assert_eq!(ec.conflicting_paths, ["weight"]);

    let st = vcs_status(&rt, conn);
    assert_eq!(
        (
            st.head_commit.as_deref(),
            st.merge_state_id,
            st.unresolved_conflicts
        ),
        (Some(main_head.as_str()), outcome.merge_state_id, 2)
    );

    let err = vcs(&rt)
        .conflict_resolve(&nc.id, reddb::json::Value::String("invalid choice".into()))
        .expect_err("invalid choice");
    assert!(err.to_string().contains("conflict retained"));
    assert_eq!(vcs_status(&rt, conn).unresolved_conflicts, 2);

    let err = vcs(&rt)
        .commit(CreateCommitInput {
            connection_id: conn,
            message: "must not advance".into(),
            author: author(),
            committer: None,
            amend: false,
            allow_empty: true,
        })
        .expect_err("pending merge");
    assert!(err.to_string().contains("pending"));
    let err = vcs(&rt)
        .checkout(CheckoutInput {
            connection_id: conn,
            target: CheckoutTarget::Branch("agent".into()),
            force: false,
        })
        .expect_err("pending checkout");
    assert!(err.to_string().contains("pending"));

    vcs(&rt)
        .conflict_resolve(&nc.id, reddb::json::Value::String("theirs".into()))
        .expect("resolve node");
    assert_eq!(vcs_status(&rt, conn).unresolved_conflicts, 1);
    vcs(&rt)
        .conflict_resolve(&ec.id, reddb::json::Value::String("ours".into()))
        .expect("resolve edge");
    assert_eq!(live_score(&rt, col, "alice"), Some(3));
    let merged = commit(&rt, conn, "resolve merge");
    assert_main_ref(&rt, &merged);
    assert_eq!(live_score(&rt, col, "alice"), Some(2));
    let done = vcs_status(&rt, conn);
    assert!(done.unresolved_conflicts == 0 && done.merge_state_id.is_none());
}

#[test]
fn pending_graph_merge_status_survives_reopen() {
    let (conn, col) = (70017, "graph_pending_merge");
    let _g = conn_scope(conn);
    let dir = tempfile::tempdir().expect("dir");
    let path = dir.path().join("graph-merge.rdb");
    let (merge_state_id, main_head);
    {
        let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).expect("open");
        setup_versioned_graph(&rt, col);
        insert_node(&rt, col, "alice", 1);
        commit(&rt, conn, "base");
        create_branch(&rt, conn, "agent");
        checkout(&rt, conn, "agent");
        update_score(&rt, col, "alice", 2);
        commit(&rt, conn, "agent update");
        checkout(&rt, conn, "main");
        update_score(&rt, col, "alice", 3);
        main_head = commit(&rt, conn, "main update");
        let outcome = merge_branch(&rt, conn, "agent");
        assert_eq!(outcome.conflicts.len(), 1);
        merge_state_id = outcome.merge_state_id.expect("merge state");
    }
    let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).expect("reopen");
    set_current_connection_id(conn);
    let st = vcs_status(&rt, conn);
    assert_eq!(
        (
            st.head_commit.as_deref(),
            st.merge_state_id.as_deref(),
            st.unresolved_conflicts
        ),
        (Some(main_head.as_str()), Some(merge_state_id.as_str()), 1)
    );
    let conflicts = vcs(&rt).conflicts_list(&merge_state_id).expect("conflicts");
    vcs(&rt)
        .conflict_resolve(
            &conflicts[0].id,
            reddb::json::Value::String("theirs".into()),
        )
        .expect("resolve");
    rt.checkpoint().expect("checkpoint");
    drop(rt);

    let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).expect("reopen resolved");
    assert_eq!(vcs_status(&rt, conn).unresolved_conflicts, 0);
    commit(&rt, conn, "finish recovered merge");
    assert_eq!(live_score(&rt, col, "alice"), Some(2));
}

#[test]
fn versioned_graph_node_update_retains_prior_version_for_as_of() {
    let _g = conn_scope(70001);
    let rt = rt();
    setup_versioned_graph(&rt, "vgraph_hist");
    insert_node(&rt, "vgraph_hist", "alice", 1);
    let p1 = commit(&rt, 70001, "p1");
    update_score(&rt, "vgraph_hist", "alice", 2);
    commit(&rt, 70001, "p2");
    assert_eq!(
        (
            live_score(&rt, "vgraph_hist", "alice"),
            as_of_score(&rt, "vgraph_hist", "alice", &p1)
        ),
        (Some(2), Some(1))
    );
}

#[test]
fn versioned_graph_node_delete_keeps_history_for_as_of() {
    let _g = conn_scope(70002);
    let rt = rt();
    setup_versioned_graph(&rt, "vgraph_del");
    insert_node(&rt, "vgraph_del", "alice", 1);
    let p1 = commit(&rt, 70002, "p1");
    exec(&rt, "DELETE FROM vgraph_del WHERE label = 'alice'");
    commit(&rt, 70002, "p2");
    assert_eq!(
        (
            live_score(&rt, "vgraph_del", "alice"),
            as_of_score(&rt, "vgraph_del", "alice", &p1)
        ),
        (None, Some(1))
    );
}

#[test]
fn concurrent_versioned_graph_node_update_conflicts_on_second_commit() {
    let _g = conn_scope(70003);
    let rt = rt();
    setup_versioned_graph(&rt, "vgraph_wc");
    insert_node(&rt, "vgraph_wc", "alice", 1);
    commit(&rt, 70003, "seed");

    set_current_connection_id(70004);
    exec(&rt, "BEGIN");
    set_current_connection_id(70005);
    exec(&rt, "BEGIN");
    set_current_connection_id(70004);
    update_score(&rt, "vgraph_wc", "alice", 2);
    set_current_connection_id(70005);
    update_score(&rt, "vgraph_wc", "alice", 3);
    set_current_connection_id(70004);
    exec(&rt, "COMMIT");
    set_current_connection_id(70005);
    let msg = format!("{:?}", rt.execute_query("COMMIT").expect_err("T2 conflict"));
    assert!(msg.contains("serialization conflict"), "{msg}");
    set_current_connection_id(70006);
    assert_eq!(live_score(&rt, "vgraph_wc", "alice"), Some(2));
}

#[test]
fn non_versioned_graph_node_is_last_writer_wins() {
    let _g = conn_scope(70007);
    let rt = rt();
    exec(&rt, "CREATE GRAPH plain_graph");
    insert_node(&rt, "plain_graph", "alice", 1);
    commit(&rt, 70007, "p1");
    update_score(&rt, "plain_graph", "alice", 2);
    update_score(&rt, "plain_graph", "alice", 3);
    commit(&rt, 70007, "p2");
    assert_eq!(live_score(&rt, "plain_graph", "alice"), Some(3));
    assert_eq!(
        exec(&rt, "SELECT score FROM plain_graph WHERE label = 'alice'")
            .result
            .records
            .len(),
        1
    );
}
