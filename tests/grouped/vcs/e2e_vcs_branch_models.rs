use std::path::Path;

use reddb::application::{
    Author, CheckoutInput, CheckoutTarget, CreateBranchInput, CreateCommitInput, DiffInput,
    MergeInput, MergeOpts,
};
use reddb::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
use reddb::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;

use crate::support::{exec, in_memory_runtime as rt};

fn author() -> Author {
    Author {
        name: "test".into(),
        email: "test@reddb.io".into(),
    }
}

fn persistent_opts(path: &Path, paged: bool) -> RedDBOptions {
    let opts = RedDBOptions::persistent(path);
    if paged {
        opts.with_storage_profile(reddb::StorageDeployPreset::Serverless.selection())
            .expect("paged profile")
    } else {
        opts
    }
}

fn vcs_commit(rt: &RedDBRuntime, conn: u64, msg: &str) -> String {
    rt.vcs_commit(CreateCommitInput {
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

fn vcs_branch(rt: &RedDBRuntime, conn: u64, name: &str) {
    rt.vcs_branch_create(CreateBranchInput {
        connection_id: conn,
        name: name.into(),
        from: None,
    })
    .expect("branch");
}

fn vcs_checkout(rt: &RedDBRuntime, conn: u64, branch: &str) {
    set_current_connection_id(conn);
    rt.vcs_checkout(CheckoutInput {
        connection_id: conn,
        target: CheckoutTarget::Branch(branch.into()),
        force: false,
    })
    .expect("checkout");
}

fn vcs_merge_hash(rt: &RedDBRuntime, conn: u64, from: &str) -> String {
    rt.vcs_merge(MergeInput {
        connection_id: conn,
        from: from.into(),
        opts: MergeOpts::default(),
        author: author(),
    })
    .expect("merge")
    .merge_commit
    .expect("merge commit")
    .hash
}

#[test]
fn kv_rmw_and_tag_invalidation_preserve_branch_history() {
    use reddb::catalog::CollectionModel;
    use reddb::runtime::impl_kv::KvAtomicOps;
    let runtime = rt();
    set_current_connection_id(9002);
    exec(&runtime, "CREATE KV items");
    runtime.vcs_set_versioned("items", true).expect("versioned");
    let ops = KvAtomicOps::new(&runtime);
    ops.set_with_tags(
        "items",
        "count",
        Value::Integer(1),
        None,
        &["scope:counter".into()],
        false,
    )
    .expect("base");
    let base = vcs_commit(&runtime, 9002, "base");
    vcs_branch(&runtime, 9002, "source");

    vcs_checkout(&runtime, 9002, "source");
    assert_eq!(
        ops.incr(CollectionModel::Kv, "items", "count", 2, None)
            .expect("incr"),
        3
    );
    assert!(
        ops.cas(
            CollectionModel::Kv,
            "items",
            "count",
            Some(&Value::Integer(3)),
            Value::Integer(5),
            None
        )
        .expect("cas")
        .0
    );
    assert_eq!(
        ops.get(CollectionModel::Kv, "items", "count")
            .expect("source"),
        Some(Value::Integer(5))
    );
    assert_eq!(ops.tags_for_key("items", "count"), vec!["scope:counter"]);

    vcs_checkout(&runtime, 9002, "main");
    assert_eq!(
        ops.get(CollectionModel::Kv, "items", "count")
            .expect("base"),
        Some(Value::Integer(1))
    );

    vcs_checkout(&runtime, 9002, "source");
    assert_eq!(
        ops.invalidate_tags("items", &["scope:counter".into()])
            .expect("invalidate"),
        1
    );
    assert_eq!(
        ops.get(CollectionModel::Kv, "items", "count")
            .expect("deleted"),
        None
    );

    vcs_checkout(&runtime, 9002, "main");
    assert_eq!(
        ops.get(CollectionModel::Kv, "items", "count")
            .expect("main"),
        Some(Value::Integer(1))
    );
    let history = exec(
        &runtime,
        &format!("SELECT value FROM items AS OF COMMIT '{base}' WHERE key = 'count'"),
    );
    assert_eq!(history.result.records.len(), 1);
    assert_eq!(
        history.result.records[0].get("value"),
        Some(&Value::Integer(1))
    );
    clear_current_connection_id();
}

#[test]
fn timeseries_and_mixed_branch_merges_preserve_history_after_recovery() {
    for timeseries in [false, true] {
        for paged in [false, true] {
            let dir = tempfile::tempdir().expect("dir");
            let path = dir.path().join("branches.rdb");
            let count =
                |r: &RedDBRuntime| r.scan_collection("items", None, 20).expect("scan").total;
            set_current_connection_id(9003);
            let (base, source, target, merged);
            {
                let r = RedDBRuntime::with_options(persistent_opts(&path, paged)).expect("runtime");
                exec(
                    &r,
                    if timeseries {
                        "CREATE TIMESERIES items"
                    } else {
                        "CREATE TABLE items (name TEXT)"
                    },
                );
                if !timeseries {
                    let mut c = r.db().collection_contract("items").expect("contract");
                    c.declared_model = reddb::catalog::CollectionModel::Mixed;
                    r.db().save_collection_contract(c).expect("mixed model");
                }
                r.vcs_set_versioned("items", true).expect("versioned");
                exec(
                    &r,
                    if timeseries {
                        "INSERT INTO items (metric,value,timestamp) VALUES ('requests',1.0,1704067200000000000)"
                    } else {
                        "INSERT INTO items (name) VALUES ('base')"
                    },
                );
                let base_id = r.scan_collection("items", None, 20).expect("scan").items[0].id;
                base = vcs_commit(&r, 9003, "snapshot");
                vcs_branch(&r, 9003, "source");
                vcs_checkout(&r, 9003, "source");
                exec(
                    &r,
                    if timeseries {
                        "INSERT INTO items (metric,value,timestamp) VALUES ('requests',2.0,1704067200000000001)"
                    } else {
                        "INSERT INTO items NODE (label,node_type) VALUES ('agent','Person')"
                    },
                );
                let del =
                    r.execute_query(&format!("DELETE FROM items WHERE rid = {}", base_id.raw()));
                if timeseries {
                    assert!(del
                        .expect_err("ts delete")
                        .to_string()
                        .contains("APPEND ONLY"));
                } else {
                    del.expect("branch delete");
                }
                source = vcs_commit(&r, 9003, "snapshot");
                assert_eq!(count(&r), if timeseries { 2 } else { 1 });

                vcs_checkout(&r, 9003, "main");
                assert_eq!(count(&r), 1);
                exec(
                    &r,
                    if timeseries {
                        "INSERT INTO items (metric,value,timestamp) VALUES ('requests',3.0,1704067200000000002)"
                    } else {
                        "INSERT INTO items VECTOR (dense,content) VALUES ([1.0,0.0],'main')"
                    },
                );
                target = vcs_commit(&r, 9003, "snapshot");
                assert_eq!(count(&r), 2);
                merged = vcs_merge_hash(&r, 9003, "source");
                assert_eq!(count(&r), if timeseries { 3 } else { 2 });
                assert_eq!(
                    r.get_collection_entity("items", base_id)
                        .expect("vis")
                        .is_some(),
                    timeseries
                );
                r.checkpoint().expect("checkpoint");
            }
            let r = RedDBRuntime::with_options(persistent_opts(&path, paged)).expect("reopen");
            vcs_checkout(&r, 9003, "source");
            assert_eq!(count(&r), if timeseries { 2 } else { 1 });
            vcs_checkout(&r, 9003, "main");
            assert_eq!(count(&r), if timeseries { 3 } else { 2 });
            for (hash, expected) in [
                (base, 1),
                (source, if timeseries { 2 } else { 1 }),
                (target, 2),
                (merged, if timeseries { 3 } else { 2 }),
            ] {
                assert_eq!(
                    exec(&r, &format!("SELECT rid FROM items AS OF COMMIT '{hash}'"))
                        .result
                        .records
                        .len(),
                    expected
                );
            }
            clear_current_connection_id();
        }
    }
}

fn check_branch_history(
    create: &str,
    insert: &str,
    update_main: &str,
    update_agent: &str,
    field: &str,
) {
    for paged in [false, true] {
        let dir = tempfile::tempdir().expect("dir");
        let path = dir.path().join("branches.rdb");
        let read = |r: &RedDBRuntime, expected: &str| {
            let res = exec(r, &format!("SELECT {field} FROM items"));
            assert_eq!(res.result.records.len(), 1, "{create}, expected {expected}");
            assert_eq!(
                res.result.records[0].get(field),
                Some(&Value::text(expected)),
                "{create}"
            );
            let page = r.scan_collection("items", None, 10).expect("native scan");
            assert_eq!((page.total, page.items.len()), (1, 1), "{create}");
            if field == "value" {
                use reddb::application::RuntimeEntityPort;
                assert_eq!(
                    r.get_kv("items", "key").expect("kv").map(|(v, _)| v),
                    Some(Value::text(expected))
                );
            }
            if field == "content" {
                let s = exec(
                    r,
                    "VECTOR SEARCH items SIMILAR TO [1.0,0.0] MODE APPROXIMATE LIMIT 1",
                );
                assert_eq!(s.result.records.len(), 1);
                assert_eq!(
                    s.result.records[0].get("content"),
                    Some(&Value::text(expected))
                );
            }
        };
        let (base, main, agent);
        {
            let r = RedDBRuntime::with_options(persistent_opts(&path, paged)).expect("runtime");
            set_current_connection_id(8301);
            exec(&r, create);
            r.vcs_set_versioned("items", true).expect("versioned");
            exec(&r, insert);
            base = vcs_commit(&r, 8301, "base");
            vcs_branch(&r, 8301, "agent");
            mutate(&r, update_main, "main");
            main = vcs_commit(&r, 8301, "main");
            read(&r, "main");
            vcs_checkout(&r, 8302, "agent");
            read(&r, "base");
            mutate(&r, update_agent, "agent");
            read(&r, "agent");
            agent = vcs_commit(&r, 8302, "agent");
            vcs_checkout(&r, 8301, "main");
            read(&r, "main");
            let diff = r
                .vcs_diff(DiffInput {
                    from: base.clone(),
                    to: agent.clone(),
                    collection: Some("items".into()),
                    summary_only: false,
                })
                .expect("diff");
            assert_eq!(
                (diff.added, diff.removed, diff.modified),
                (0, 0, 1),
                "{create}"
            );
            r.checkpoint().expect("checkpoint");
        }
        let r = RedDBRuntime::with_options(persistent_opts(&path, paged)).expect("reopen");
        vcs_checkout(&r, 8301, "main");
        read(&r, "main");
        vcs_checkout(&r, 8302, "agent");
        read(&r, "agent");
        for (hash, expected) in [(base, "base"), (main, "main"), (agent, "agent")] {
            let res = exec(
                &r,
                &format!("SELECT {field} FROM items AS OF COMMIT '{hash}'"),
            );
            assert_eq!(res.result.records.len(), 1, "{create}");
            assert_eq!(
                res.result.records[0].get(field),
                Some(&Value::text(expected)),
                "{create}"
            );
        }
        clear_current_connection_id();
    }
}

fn mutate(runtime: &RedDBRuntime, sql: &str, value: &str) {
    if sql == "patch-vector" {
        use reddb::application::{
            PatchEntityInput, PatchEntityOperation, PatchEntityOperationType, RuntimeEntityPort,
        };
        let id = runtime
            .scan_collection("items", None, 10)
            .expect("scan")
            .items[0]
            .logical_id();
        runtime
            .patch_entity(PatchEntityInput {
                collection: "items".into(),
                id,
                payload: reddb::json::Value::Null,
                operations: vec![PatchEntityOperation {
                    op: PatchEntityOperationType::Set,
                    path: vec!["fields".into(), "content".into()],
                    value: Some(reddb::json::Value::String(value.into())),
                }],
            })
            .expect("vector patch");
    } else {
        exec(runtime, sql);
    }
}

#[test]
fn table_branch_history() {
    check_branch_history(
        "CREATE TABLE items (name TEXT)",
        "INSERT INTO items (name) VALUES ('base')",
        "UPDATE items SET name='main'",
        "UPDATE items SET name='agent'",
        "name",
    );
}

#[test]
fn document_branch_history() {
    check_branch_history(
        "CREATE DOCUMENT items",
        "INSERT INTO items DOCUMENT VALUES ({name:'base'})",
        "UPDATE items SET name='main'",
        "UPDATE items SET name='agent'",
        "name",
    );
}

#[test]
fn vector_branch_history() {
    check_branch_history(
        "CREATE VECTOR items DIM 2 METRIC cosine",
        "INSERT INTO items VECTOR (dense,content) VALUES ([1.0,0.0],'base')",
        "patch-vector",
        "patch-vector",
        "content",
    );
}

#[test]
fn kv_branch_history() {
    check_branch_history(
        "CREATE KV items",
        "KV PUT items.'key'='base'",
        "KV PUT items.'key'='main'",
        "KV PUT items.'key'='agent'",
        "value",
    );
}

#[test]
fn turbo_vector_branch_history() {
    check_branch_history(
        "CREATE COLLECTION items KIND vector.turbo DIM 2 METRIC cosine",
        "INSERT INTO items VECTOR (dense,content) VALUES ([1.0,0.0],'base')",
        "patch-vector",
        "patch-vector",
        "content",
    );
}

#[test]
fn vcs_typed_divergent_merge_delete_and_recovery() {
    for paged in [false, true] {
        let dir = tempfile::tempdir().expect("dir");
        let path = dir.path().join("merge.rdb");
        set_current_connection_id(9001);
        let (base, source, target, merged);
        {
            let r = RedDBRuntime::with_options(persistent_opts(&path, paged)).expect("runtime");
            exec(&r, "CREATE TABLE items (id INT, a BIGINT, b BIGINT)");
            exec(&r, "CREATE INDEX merge_a ON items (a) USING HASH");
            r.vcs_set_versioned("items", true).expect("versioned");
            exec(&r, "INSERT INTO items (id,a,b) VALUES (1,1,1),(3,3,3)");
            base = vcs_commit(&r, 9001, "snapshot");
            vcs_branch(&r, 9001, "source");
            vcs_checkout(&r, 9001, "source");
            exec(&r, "UPDATE items SET a = 9007199254740993 WHERE id = 1");
            exec(&r, "INSERT INTO items (id,a,b) VALUES (2,2,2)");
            source = vcs_commit(&r, 9001, "snapshot");
            vcs_checkout(&r, 9001, "main");
            exec(&r, "UPDATE items SET b = 42 WHERE id = 1");
            exec(&r, "DELETE FROM items WHERE id = 3");
            target = vcs_commit(&r, 9001, "snapshot");
            merged = vcs_merge_hash(&r, 9001, "source");

            let res = exec(&r, "SELECT a,b FROM items WHERE a = 9007199254740993")
                .result
                .records;
            assert_eq!(res.len(), 1);
            assert_eq!(res[0].get("a"), Some(&Value::BigInt(9007199254740993)));
            assert_eq!(res[0].get("b"), Some(&Value::BigInt(42)));
            assert_eq!(exec(&r, "SELECT id FROM items").result.records.len(), 2);
            r.checkpoint().expect("checkpoint");
        }
        let r = RedDBRuntime::with_options(persistent_opts(&path, paged)).expect("reopen");
        for (hash, a, b) in [
            (base, 1, 1),
            (source, 9007199254740993, 1),
            (target, 1, 42),
            (merged, 9007199254740993, 42),
        ] {
            let res = exec(
                &r,
                &format!("SELECT a,b FROM items AS OF COMMIT '{hash}' WHERE id = 1"),
            )
            .result
            .records;
            assert_eq!(res.len(), 1);
            assert_eq!(
                (res[0].get("a"), res[0].get("b")),
                (Some(&Value::BigInt(a)), Some(&Value::BigInt(b)))
            );
        }
        vcs_checkout(&r, 9001, "source");
        assert_eq!(exec(&r, "SELECT id FROM items").result.records.len(), 3);
        vcs_checkout(&r, 9001, "main");
        assert_eq!(exec(&r, "SELECT id FROM items").result.records.len(), 2);
        clear_current_connection_id();
    }
}

#[test]
fn timeseries_read_bridge_ignores_shared_chunks_after_branching() {
    for paged in [false, true] {
        let dir = tempfile::tempdir().expect("dir");
        let path = dir.path().join("chunk-branches.rdb");
        let opts = || persistent_opts(&path, paged).with_columnar_projection_size_floor_rows(1);
        let points = |r: &RedDBRuntime| {
            r.read_bridge_points("cpu", 0, u64::MAX)
                .expect("snapshot points")
        };
        let conn = 9018;
        {
            let r = RedDBRuntime::with_options(opts()).expect("runtime");
            set_current_connection_id(conn);
            exec(&r, "CREATE TIMESERIES cpu");
            exec(
                &r,
                "INSERT INTO cpu (metric, value, timestamp) VALUES ('load', 10.0, 1)",
            );
            assert_eq!(r.seal_hypertable_chunks("cpu").expect("seal"), 1);
            assert_eq!(
                r.columnar_chunk_points("cpu", 0, 0, u64::MAX)
                    .expect("block"),
                [(1, 10.0)]
            );
            r.vcs_set_versioned("cpu", true).expect("versioned");
            vcs_commit(&r, conn, "points");
            vcs_branch(&r, conn, "agent");
            vcs_checkout(&r, conn, "agent");
            exec(
                &r,
                "INSERT INTO cpu (metric, value, timestamp) VALUES ('load', 30.0, 2)",
            );
            vcs_commit(&r, conn, "points");
            assert_eq!(points(&r), [(1, 10.0), (2, 30.0)]);
            assert_eq!(r.seal_hypertable_chunks("cpu").expect("versioned seal"), 0);
            assert!(r.columnar_chunk_points("cpu", 0, 0, u64::MAX).is_none());
            assert!(r.columnar_chunk_range_scan("cpu", 0, 0, u64::MAX).is_none());
            assert!(r.columnar_chunk_value_eq_scan("cpu", 0, 10.0).is_none());

            vcs_checkout(&r, conn, "main");
            assert_eq!(points(&r), [(1, 10.0)]);
            exec(
                &r,
                "INSERT INTO cpu (metric, value, timestamp) VALUES ('load', 20.0, 3)",
            );
            vcs_commit(&r, conn, "points");
            assert_eq!(points(&r), [(1, 10.0), (3, 20.0)]);
            vcs_merge_hash(&r, conn, "agent");
            assert_eq!(points(&r), [(1, 10.0), (2, 30.0), (3, 20.0)]);

            exec(&r, "BEGIN");
            exec(
                &r,
                "INSERT INTO cpu (metric, value, timestamp) VALUES ('load', 40.0, 4)",
            );
            assert_eq!(points(&r).len(), 4);
            exec(&r, "ROLLBACK");
            assert_eq!(points(&r).len(), 3);
            r.checkpoint().expect("checkpoint");
        }
        let r = RedDBRuntime::with_options(opts()).expect("reopen");
        vcs_checkout(&r, conn, "main");
        assert_eq!(points(&r), [(1, 10.0), (2, 30.0), (3, 20.0)]);
        vcs_checkout(&r, conn, "agent");
        assert_eq!(points(&r), [(1, 10.0), (2, 30.0)]);
        clear_current_connection_id();
    }
}
