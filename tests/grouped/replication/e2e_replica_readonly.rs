//! W1 — public-mutation gate enforcement.
//!
//! Asserts that a runtime booted with `ReplicationRole::Replica { .. }`
//! rejects every public mutation surface, while still allowing the
//! privileged internal logical-WAL apply path used by replica catch-up
//! and PITR replay.
//!
//! Surfaces covered here:
//!   * SQL DDL via `execute_query("CREATE TABLE ...")`
//!   * SQL DML via `execute_query("INSERT ... / UPDATE ... / DELETE ...")`
//!   * Entity port `create_row` (path used by HTTP / native wire / gRPC
//!     `EntityUseCases`)
//!   * Entity port `delete_entity`
//!
//! gRPC- and PostgreSQL-wire-specific surfaces have their own integration
//! suites; their dispatch funnels into either `execute_query` or the
//! entity port below, so the shared chokepoints here demonstrate the
//! gate fires at the right layer.

#[allow(dead_code)]
#[path = "../../support/mod.rs"]
mod support;

use reddb::application::{CreateRowInput, DeleteEntityInput, EntityUseCases};
use reddb::replication::ReplicationConfig;
use reddb::storage::EntityId;
use reddb::{RedDBError, RedDBOptions, RedDBRuntime};

fn assert_read_only_err<T: std::fmt::Debug>(
    res: Result<T, RedDBError>,
    surface: &str,
    expected_token: &str,
) {
    match res {
        Ok(value) => panic!("{surface} accepted a mutation on a replica — got {value:?}"),
        Err(RedDBError::ReadOnly(msg)) => assert!(
            msg.contains(expected_token),
            "{surface} returned ReadOnly but message lacked '{expected_token}': {msg}"
        ),
        Err(other) => panic!("{surface} returned {other:?}, expected ReadOnly"),
    }
}

#[test]
fn replica_rejects_sql_ddl_and_dml_on_every_surface() {
    let primary_path = support::temp_db_file("replica-primary");

    // 1. Boot a standalone primary, create a table, insert one row.
    {
        let rt = RedDBRuntime::with_options(
            RedDBOptions::persistent(&primary_path).with_bounded_disk_residency(false),
        )
        .expect("primary open");
        rt.execute_query("CREATE TABLE accounts (id INT, name TEXT)")
            .expect("primary CREATE TABLE");
        rt.execute_query("INSERT INTO accounts (id, name) VALUES (1, 'alice')")
            .expect("primary INSERT");
    }

    // 2. Re-open the same data directory under a replica config. Public
    //    mutation surfaces must reject; reads must still work.
    let opts = RedDBOptions::persistent(&primary_path)
        .with_bounded_disk_residency(false)
        .with_replication(ReplicationConfig::replica("http://primary:55055"));
    let rt = RedDBRuntime::with_options(opts).expect("replica open");

    let read = rt
        .execute_query("SELECT id, name FROM accounts")
        .expect("replica reads still work");
    assert!(
        !read.result.records.is_empty(),
        "replica must serve reads from the existing table"
    );

    assert_read_only_err(
        rt.execute_query("CREATE TABLE other (id INT)"),
        "SQL DDL CREATE TABLE",
        "replica",
    );
    assert_read_only_err(
        rt.execute_query("DROP TABLE accounts"),
        "SQL DDL DROP TABLE",
        "replica",
    );
    assert_read_only_err(
        rt.execute_query("CREATE INDEX idx_n ON accounts (name) USING HASH"),
        "SQL DDL CREATE INDEX",
        "replica",
    );
    assert_read_only_err(
        rt.execute_query("INSERT INTO accounts (id, name) VALUES (2, 'bob')"),
        "SQL DML INSERT",
        "replica",
    );
    assert_read_only_err(
        rt.execute_query("UPDATE accounts SET name = 'mallory' WHERE id = 1"),
        "SQL DML UPDATE",
        "replica",
    );
    assert_read_only_err(
        rt.execute_query("UPDATE accounts SET name = 'claimed' CLAIM LIMIT 1 ORDER BY id"),
        "SQL DML UPDATE CLAIM",
        "replica",
    );
    assert_read_only_err(
        rt.execute_query("DELETE FROM accounts WHERE id = 1"),
        "SQL DML DELETE",
        "replica",
    );

    // 3. Entity port used by HTTP / native wire / gRPC EntityUseCases.
    let entity = EntityUseCases::new(&rt);
    assert_read_only_err(
        entity.create_row(CreateRowInput {
            collection: "accounts".into(),
            fields: vec![("id".into(), reddb_types::Value::Integer(99))],
            metadata: Vec::new(),
            node_links: Vec::new(),
            vector_links: Vec::new(),
        }),
        "EntityPort::create_row",
        "replica",
    );

    assert_read_only_err(
        entity.delete(DeleteEntityInput {
            collection: "accounts".into(),
            id: EntityId::new(1),
        }),
        "EntityUseCases::delete",
        "replica",
    );
}

/// B-593: a replica gets its rows from the primary. A checkpoint, a merge or a
/// reset of its own hides rows that arrive later, also after a takeover.
#[test]
fn replica_rejects_every_change_of_branches_and_checkpoints() {
    use reddb::application::{
        Author, CreateBranchInput, CreateCommitInput, CreateTagInput, MergeInput, MergeOpts,
        ResetInput, ResetMode, VcsUseCases,
    };
    const REFUSED: &str = "run it on the primary";
    let author = || Author {
        name: "test".into(),
        email: "test@reddb.io".into(),
    };
    let path = support::temp_db_file("replica-branches");
    let exec = |rt: &RedDBRuntime, sql: &str| {
        rt.execute_query(sql)
            .unwrap_or_else(|error| panic!("{sql}: {error}"))
    };
    let count = |rt: &RedDBRuntime, sql: &str| exec(rt, sql).result.records.len();
    let (first, second) = {
        let rt = RedDBRuntime::with_options(
            RedDBOptions::persistent(&path).with_bounded_disk_residency(false),
        )
        .expect("primary open");
        let checkpoint = |message: &str| {
            VcsUseCases::new(&rt)
                .commit(CreateCommitInput {
                    connection_id: 0,
                    message: message.into(),
                    author: author(),
                    committer: None,
                    amend: false,
                    allow_empty: true,
                })
                .expect("checkpoint")
                .hash
        };
        exec(&rt, "CREATE TABLE items (id INT)");
        exec(&rt, "ALTER TABLE items SET VERSIONED = true");
        exec(&rt, "INSERT INTO items (id) VALUES (1)");
        let first = checkpoint("first");
        exec(&rt, "CREATE BRANCH 'work'");
        exec(&rt, "CREATE TAG 'one'");
        exec(&rt, "INSERT INTO items (id) VALUES (2)");
        let second = checkpoint("second");
        (first, second)
    };
    let rt = RedDBRuntime::with_options(
        RedDBOptions::persistent(&path)
            .with_bounded_disk_residency(false)
            .with_replication(ReplicationConfig::replica("http://primary:55055")),
    )
    .expect("replica open");
    let vcs = VcsUseCases::new(&rt);
    let refs = || {
        let mut all = vcs.branch_list().expect("branches");
        all.extend(vcs.tag_list().expect("tags"));
        let mut all: Vec<_> = all.into_iter().map(|r| (r.name, r.target)).collect();
        all.sort();
        all
    };
    let before = refs();
    assert_eq!(before.len(), 3, "main, work and one: {before:?}");

    for sql in [
        "CHECKPOINT 'own'".to_string(),
        "MERGE work".to_string(),
        "MERGE ABORT".to_string(),
        format!("RESET SOFT TO {first}"),
        format!("RESET MIXED TO {first}"),
        format!("RESET HARD TO {first}"),
        format!("CHERRY PICK {second}"),
        format!("REVERT {second}"),
        "RESOLVE CONFLICT 'items/1' USING OURS".to_string(),
        "CREATE BRANCH 'own'".to_string(),
        "CREATE TAG 'own'".to_string(),
        "DROP BRANCH 'work'".to_string(),
        "DROP TAG 'one'".to_string(),
    ] {
        assert_read_only_err(rt.execute_query(&sql), &sql, REFUSED);
        assert_eq!(count(&rt, "SELECT id FROM items"), 2, "rows after {sql}");
        assert_eq!(refs(), before, "branches and tags after {sql}");
    }

    let commit = vcs.commit(CreateCommitInput {
        connection_id: 0,
        message: "own".into(),
        author: author(),
        committer: None,
        amend: false,
        allow_empty: true,
    });
    assert_read_only_err(commit, "commit", REFUSED);
    let branch = vcs.branch_create(CreateBranchInput {
        name: "own".into(),
        from: None,
        connection_id: 0,
    });
    assert_read_only_err(branch, "branch_create", REFUSED);
    let tag = vcs.tag(CreateTagInput {
        name: "own".into(),
        target: first.clone(),
        annotation: None,
    });
    assert_read_only_err(tag, "tag", REFUSED);
    let merge = vcs.merge(MergeInput {
        connection_id: 0,
        from: "work".into(),
        opts: MergeOpts::default(),
        author: author(),
    });
    assert_read_only_err(merge, "merge", REFUSED);
    let reset = vcs.reset(ResetInput {
        connection_id: 0,
        target: first.clone(),
        mode: ResetMode::Hard,
    });
    assert_read_only_err(reset, "reset", REFUSED);
    let pick = vcs.cherry_pick(0, &second, author());
    assert_read_only_err(pick, "cherry_pick", REFUSED);
    assert_read_only_err(vcs.revert(0, &second, author()), "revert", REFUSED);
    let resolve = vcs.conflict_resolve("items/1", reddb::json::Value::String("ours".into()));
    assert_read_only_err(resolve, "conflict_resolve", REFUSED);
    assert_read_only_err(vcs.branch_delete("work"), "branch_delete", REFUSED);
    assert_read_only_err(vcs.tag_delete("one"), "tag_delete", REFUSED);
    assert_eq!(refs(), before);

    // Reading a branch or an old checkpoint stays possible.
    let old = format!("SELECT id FROM items AS OF COMMIT '{first}'");
    assert_eq!(count(&rt, &old), 1);
    exec(&rt, "CHECKOUT work");
    assert_eq!(count(&rt, "SELECT id FROM items"), 1);
    exec(&rt, "CHECKOUT main");
    assert_eq!(count(&rt, "SELECT id FROM items"), 2);
}

#[test]
fn explicit_read_only_flag_rejects_writes_on_standalone() {
    let path = support::temp_db_file("readonly-flag");

    // Seed a table on a writable instance so the read-only re-open has
    // something to read.
    {
        let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).expect("seed open");
        rt.execute_query("CREATE TABLE flag_test (id INT)")
            .expect("seed CREATE");
        rt.execute_query("INSERT INTO flag_test (id) VALUES (1)")
            .expect("seed INSERT");
    }

    let opts = RedDBOptions::persistent(&path).with_read_only(true);
    let rt = RedDBRuntime::with_options(opts).expect("read-only open");

    assert_read_only_err(
        rt.execute_query("INSERT INTO flag_test (id) VALUES (2)"),
        "SQL INSERT under read_only flag",
        "read_only",
    );
    assert_read_only_err(
        rt.execute_query("CREATE TABLE another (id INT)"),
        "SQL CREATE TABLE under read_only flag",
        "read_only",
    );
}

#[test]
fn standalone_primary_default_is_writable() {
    let path = support::temp_db_file("primary-writable");

    let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).expect("primary open");
    rt.execute_query("CREATE TABLE writable (id INT)")
        .expect("CREATE TABLE on standalone");
    rt.execute_query("INSERT INTO writable (id) VALUES (1)")
        .expect("INSERT on standalone");

    let writable_gate = !rt.write_gate().is_read_only();
    assert!(
        writable_gate,
        "standalone primary must report a writable gate"
    );
}

#[test]
fn replica_internal_apply_path_remains_privileged() {
    // The replica gate rejects every PUBLIC mutation, but the privileged
    // internal apply path used by `LogicalChangeApplier::apply_record`
    // talks to the store directly and never calls `check_write`. This
    // test asserts that bypass by using the same low-level surface the
    // replica uses to ingest records from the primary, and verifying
    // it succeeds even after the gate has rejected client writes.
    use reddb::storage::{EntityData, EntityKind, RowData, UnifiedEntity};

    let path = support::temp_db_file("replica-privileged");
    {
        let rt = RedDBRuntime::with_options(
            RedDBOptions::persistent(&path).with_bounded_disk_residency(false),
        )
        .expect("primary open");
        rt.execute_query("CREATE TABLE shipped (id INT, payload TEXT)")
            .expect("primary CREATE TABLE");
    }

    let opts = RedDBOptions::persistent(&path)
        .with_bounded_disk_residency(false)
        .with_replication(ReplicationConfig::replica("http://primary:55055"));
    let rt = RedDBRuntime::with_options(opts).expect("replica open");

    // 1. Public surface is rejected.
    assert_read_only_err(
        rt.execute_query("INSERT INTO shipped (id, payload) VALUES (1, 'x')"),
        "SQL INSERT on replica",
        "replica",
    );

    // 2. Internal apply path: bypasses the gate by reaching the store
    //    directly. This mirrors what `LogicalChangeApplier::apply_record`
    //    does when ingesting WAL records from the primary.
    use std::sync::Arc;

    let store = rt.db().store();
    let table_arc: Arc<str> = Arc::from("shipped");
    let mut row = RowData::new(Vec::new());
    row.named = Some(Box::new(
        vec![
            ("id".to_string(), reddb_types::Value::Integer(7)),
            (
                "payload".to_string(),
                reddb_types::Value::text("from-primary"),
            ),
        ]
        .into_iter()
        .collect(),
    ));
    let entity = UnifiedEntity::new(
        store.next_entity_id(),
        EntityKind::TableRow {
            table: table_arc,
            row_id: 0,
        },
        EntityData::Row(row),
    );
    let _ = store
        .insert_auto("shipped", entity)
        .expect("privileged store insert must succeed on replica");

    // 3. Reads still see the privileged-apply row. This proves the gate
    //    only blocks the public surface, not internal replica catch-up.
    let read = rt
        .execute_query("SELECT id, payload FROM shipped WHERE id = 7")
        .expect("replica read");
    assert_eq!(
        read.result.records.len(),
        1,
        "privileged-applied row must be visible to readers"
    );
}
