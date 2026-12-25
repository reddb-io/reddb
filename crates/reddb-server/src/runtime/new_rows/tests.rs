use crate::replication::cdc::{ChangeOperation, ChangeRecord};
use crate::{RedDBOptions, RedDBRuntime};
use std::sync::atomic::Ordering;

fn primary(directory: &tempfile::TempDir) -> RedDBRuntime {
    // The files of a server, not the single one of an embedded database.
    let options = RedDBOptions::persistent(directory.path().join("primary.rdb"))
        .with_storage_profile(crate::StorageDeployPreset::PrimaryReplicaDev.selection())
        .expect("profile")
        .with_replication(crate::replication::ReplicationConfig::primary());
    RedDBRuntime::with_options(options).expect("primary")
}

fn run(runtime: &RedDBRuntime, sql: &str) -> usize {
    let result = runtime.execute_query(sql);
    let result = result.unwrap_or_else(|error| panic!("{sql}: {error}"));
    result.result.records.len()
}

/// The new rows that replicas get after `from`.
fn sent_after(runtime: &RedDBRuntime, from: u64) -> Vec<(String, u64)> {
    let mut rows = changes_after(runtime, from);
    rows.retain(|record| record.operation == ChangeOperation::Insert);
    assert!(rows.iter().all(|record| record.entity_bytes.is_some()));
    let rows = rows.into_iter();
    rows.map(|record| (record.collection, record.entity_id))
        .collect()
}

/// The records of `t` that replicas get after `from`.
fn changes_after(runtime: &RedDBRuntime, from: u64) -> Vec<ChangeRecord> {
    let primary = runtime.primary_replication().expect("primary");
    primary.sync_durable_projections().expect("sent");
    let spool = primary.logical_wal_spool.as_ref().expect("records");
    let mut rows = Vec::new();
    let mut add = |record: ChangeRecord| {
        if record.collection == "t" {
            rows.push(record);
        }
    };
    for (_, bytes) in spool.read_since(from, 10_000).expect("records") {
        let record = ChangeRecord::decode(&bytes).expect("record");
        match &record.refresh_records {
            Some(members) => members
                .iter()
                .for_each(|member| add(ChangeRecord::decode(member).expect("member"))),
            None => add(record),
        }
    }
    rows
}

/// The setup of a table `t`, and a statement that adds rows to it.
const STATEMENTS: &[(&[&str], &str)] = &[
    (
        &["CREATE TABLE t (id INT, n INT)"],
        "INSERT INTO t (id, n) VALUES (1, 5), (2, 5), (3, 5)",
    ),
    (
        &[
            "CREATE TABLE t (id INT PRIMARY KEY, n INT UNIQUE)",
            "CREATE INDEX t_n ON t (n) USING BTREE",
        ],
        "INSERT INTO t (id, n) VALUES (1, 5), (2, 6), (3, 7)",
    ),
    (
        &["CREATE TABLE t (id INT, n INT)"],
        "INSERT INTO t (id, n) VALUES (1, 5), (2, 5) WITH EXPIRES AT 9999999999000",
    ),
    (
        &[
            "CREATE TABLE t (id INT, n INT)",
            "ALTER TABLE t SET VERSIONED = true",
        ],
        "INSERT INTO t (id, n) VALUES (1, 5), (2, 5)",
    ),
    (
        &[
            "CREATE TABLE t (id INT, n INT)",
            "ALTER TABLE t SET VERSIONED = true",
        ],
        "INSERT INTO t (id, n) VALUES (1, 5)",
    ),
    (
        &["CREATE TABLE t (id INT PRIMARY KEY, n INT)"],
        "INSERT INTO t (id, n) VALUES (1, 5) WITH EXPIRES AT 9999999999000",
    ),
];

#[test]
fn a_statement_whose_write_fails_leaves_nothing() {
    for (setup, statement) in STATEMENTS {
        let directory = tempfile::tempdir().expect("directory");
        let runtime = primary(&directory);
        for sql in *setup {
            run(&runtime, sql);
        }
        let from = runtime
            .primary_replication()
            .expect("primary")
            .current_logical_lsn();
        let nothing = |runtime: &RedDBRuntime, when: &str| {
            for question in ["SELECT id FROM t", "SELECT id FROM t WHERE n = 5"] {
                assert_eq!(run(runtime, question), 0, "{when}: {setup:?} {statement}");
            }
            assert_eq!(
                sent_after(runtime, from),
                [],
                "{when}: {setup:?} {statement}"
            );
        };
        let store = runtime.db().store();
        let fail = &store.test_fail_deferred_wal_append;
        fail.store(true, Ordering::Release);
        let error = runtime
            .execute_query(statement)
            .expect_err("a failed write")
            .to_string();
        assert!(error.contains("injected"), "{statement}: {error}");
        assert!(!fail.load(Ordering::Acquire));
        // The next start needs the lock of the files.
        drop(store);
        nothing(&runtime, "after the error");

        // The server goes on, and the same keys are free.
        run(&runtime, statement);
        let rows = run(&runtime, "SELECT id FROM t");
        assert_eq!(rows, statement.matches("), (").count() + 1, "{statement}");
        let sent = sent_after(&runtime, from);
        assert_eq!(sent.len(), rows, "{statement}: {sent:?}");
        drop(runtime);
        let runtime = primary(&directory);
        assert_eq!(run(&runtime, "SELECT id FROM t"), rows, "{statement}");
    }
}

#[test]
fn rows_of_a_transaction_reach_the_replicas_once() {
    let directory = tempfile::tempdir().expect("directory");
    let runtime = primary(&directory);
    run(&runtime, "CREATE TABLE t (id INT, n INT)");
    let from = runtime
        .primary_replication()
        .expect("primary")
        .current_logical_lsn();
    run(&runtime, "BEGIN");
    run(&runtime, "INSERT INTO t (id, n) VALUES (1, 1), (2, 1)");
    assert_eq!(sent_after(&runtime, from), []);
    run(&runtime, "COMMIT");
    run(&runtime, "BEGIN");
    run(&runtime, "INSERT INTO t (id, n) VALUES (3, 1), (4, 1)");
    run(&runtime, "ROLLBACK");
    let mut sent = sent_after(&runtime, from);
    sent.dedup();
    assert_eq!(sent.len(), 2, "{sent:?}");
    // More rows than are read at once for their records, in their order.
    let from = runtime
        .primary_replication()
        .expect("primary")
        .current_logical_lsn();
    let values: Vec<_> = (10..3010).map(|id| format!("({id}, 1)")).collect();
    let sql = format!("INSERT INTO t (id, n) VALUES {}", values.join(", "));
    run(&runtime, &sql);
    let sent = sent_after(&runtime, from);
    assert_eq!(sent.len(), 3000);
    assert!(sent.windows(2).all(|pair| pair[0].1 < pair[1].1));
}

/// A node that comes with edges to other nodes: a replica gets them all.
#[test]
fn the_edges_of_a_new_node_reach_the_replicas() {
    use crate::application::{CreateNodeGraphLinkInput, CreateNodeInput};
    use crate::storage::EntityId;
    let directory = tempfile::tempdir().expect("directory");
    let runtime = primary(&directory);
    run(&runtime, "CREATE GRAPH t");
    let position = || {
        let primary = runtime.primary_replication().expect("primary");
        primary.current_logical_lsn()
    };
    let node = |label: &str, links: &[EntityId]| {
        let node = runtime.create_node_unchecked(CreateNodeInput {
            collection: "t".into(),
            label: label.into(),
            node_type: None,
            properties: Vec::new(),
            metadata: Vec::new(),
            embeddings: Vec::new(),
            table_links: Vec::new(),
            node_links: links
                .iter()
                .map(|target| CreateNodeGraphLinkInput {
                    target: *target,
                    edge_label: "knows".into(),
                    weight: 1.0,
                })
                .collect(),
        });
        node.expect("node").id
    };
    let others = [node("a", &[]), node("b", &[])];
    let from = position();
    let linked = node("c", &others);
    let stored = || {
        let nodes = runtime.db().store().get_collection("t").expect("graph");
        let mut ids: Vec<_> = nodes
            .query_all(|entity| entity.xmax == 0)
            .iter()
            .map(|entity| entity.id.raw())
            .collect();
        ids.sort_unstable();
        ids
    };
    assert_eq!(stored().len(), 5);
    let mut sent: Vec<_> = sent_after(&runtime, from)
        .into_iter()
        .map(|(_, id)| id)
        .collect();
    sent.sort_unstable();
    let new: Vec<_> = stored()
        .into_iter()
        .filter(|id| others.iter().all(|other| other.raw() != *id))
        .collect();
    assert!(new.contains(&linked.raw()));
    assert_eq!(sent, new);

    let labelled = |label: &str| {
        let sql = format!("SELECT * FROM t WHERE label = '{label}'");
        run(&runtime, &sql)
    };
    let edges = labelled("knows");
    let store = runtime.db().store();
    store
        .test_fail_deferred_wal_append
        .store(true, Ordering::Release);
    let failed = runtime.create_node_unchecked(CreateNodeInput {
        collection: "t".into(),
        label: "d".into(),
        node_type: None,
        properties: Vec::new(),
        metadata: Vec::new(),
        embeddings: Vec::new(),
        table_links: Vec::new(),
        node_links: vec![CreateNodeGraphLinkInput {
            target: linked,
            edge_label: "knows".into(),
            weight: 1.0,
        }],
    });
    assert!(failed.is_err());
    assert_eq!((labelled("d"), labelled("knows")), (0, edges));
    assert_eq!((labelled("c"), edges), (1, 2));
}

/// Rows that leave for good, by each command that removes them itself.
#[test]
fn removed_rows_reach_the_replicas_once() {
    use crate::application::{DeleteEntityInput, RuntimeEntityPort};
    use crate::storage::EntityId;
    let ids = |runtime: &RedDBRuntime| -> std::collections::BTreeSet<u64> {
        let rows = runtime.db().store().get_collection("t").expect("rows");
        let rows = rows.query_all(|entity| entity.xmax == 0);
        rows.iter().map(|entity| entity.id.raw()).collect()
    };
    let remove_one = |runtime: &RedDBRuntime| {
        let id = EntityId::new(*ids(runtime).first().expect("a row"));
        let input = || DeleteEntityInput {
            collection: "t".into(),
            id,
        };
        assert!(runtime.delete_entity(input()).expect("delete").deleted);
        assert!(!runtime.delete_entity(input()).expect("again").deleted);
    };
    let drop_tree = |runtime: &RedDBRuntime| {
        run(runtime, "DROP TREE org IN t");
    };
    let change_a_setting = |runtime: &RedDBRuntime| {
        run(runtime, "PUT CONFIG t k = 100");
    };
    let settings: Vec<_> = (0..16).map(|n| format!("PUT CONFIG t k = {n}")).collect();
    let settings = settings.iter().map(String::as_str);
    type Command<'a> = &'a dyn Fn(&RedDBRuntime);
    let cases: [(Vec<&str>, Command, usize); 3] = [
        (
            vec![
                "CREATE TABLE t (id INT, n INT)",
                "CREATE INDEX t_n ON t (n) USING BTREE",
                "INSERT INTO t (id, n) VALUES (1, 5), (2, 5), (3, 5)",
            ],
            &remove_one,
            1,
        ),
        (
            vec![
                "CREATE GRAPH t",
                "INSERT INTO t NODE (label, n) VALUES ('other', 1)",
                "CREATE TREE org IN t ROOT LABEL top MAX_CHILDREN 10",
            ],
            &drop_tree,
            1,
        ),
        (
            std::iter::once("CREATE CONFIG t").chain(settings).collect(),
            &change_a_setting,
            1,
        ),
    ];
    for (setup, command, count) in cases {
        let directory = tempfile::tempdir().expect("directory");
        let runtime = primary(&directory);
        for sql in &setup {
            run(&runtime, sql);
        }
        let before = ids(&runtime);
        let from = runtime
            .primary_replication()
            .expect("primary")
            .current_logical_lsn();
        command(&runtime);
        let after = ids(&runtime);
        let gone: Vec<_> = before.difference(&after).copied().collect();
        assert_eq!(gone.len(), count, "{setup:?}");
        let mut sent = changes_after(&runtime, from);
        sent.retain(|record| record.operation == ChangeOperation::Delete);
        let sent: Vec<_> = sent.iter().map(|record| record.entity_id).collect();
        assert_eq!(sent, gone, "{setup:?}");
        drop(runtime);
        assert_eq!(ids(&primary(&directory)), after, "{setup:?}");
    }
}

fn copy_files(from: &std::path::Path, to: &std::path::Path) {
    std::fs::create_dir_all(to).expect("folder");
    for entry in std::fs::read_dir(from).expect("files") {
        let entry = entry.expect("file");
        let target = to.join(entry.file_name());
        if entry.file_type().expect("type").is_dir() {
            copy_files(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), target).expect("copy");
        }
    }
}

const THREE_POINTS: &str = "INSERT INTO t (metric, value, tags, timestamp) VALUES \
    ('a', 1.5, '{\"host\":\"x\"}', 1000), ('b', 1.5, '{\"host\":\"y\"}', 2000), \
    ('c', 1.5, '{\"host\":\"z\"}', 3000)";

/// A checkpoint between two points of a statement, and then a kill.
#[test]
fn a_kill_never_leaves_a_part_of_a_statement_with_points() {
    use crate::runtime::MutationTestPhase;
    use std::sync::{atomic::AtomicUsize, Arc};
    for replicated in [true, false] {
        let open = |directory: &tempfile::TempDir| {
            if replicated {
                return primary(directory);
            }
            let options = RedDBOptions::persistent(directory.path().join("primary.rdb"));
            RedDBRuntime::with_options(options).expect("server")
        };
        let directory = tempfile::tempdir().expect("directory");
        let killed = Arc::new(tempfile::tempdir().expect("directory"));
        let runtime = open(&directory);
        run(&runtime, "CREATE TIMESERIES t");
        let points = Arc::new(AtomicUsize::new(0));
        let hook = {
            let (runtime, points, killed) = (runtime.clone(), points.clone(), killed.clone());
            let from = directory.path().to_path_buf();
            move |table: &str, phase| {
                if table != "t"
                    || phase != MutationTestPhase::PointStored
                    || points.fetch_add(1, Ordering::AcqRel) != 1
                {
                    return;
                }
                let other = runtime.clone();
                std::thread::spawn(move || {
                    other.checkpoint().expect("checkpoint");
                    assert_eq!(run(&other, "SELECT metric FROM t"), 0);
                })
                .join()
                .expect("another connection");
                copy_files(&from, killed.path());
            }
        };
        let indexes = runtime.index_store_ref();
        indexes.set_mutation_test_hook(Some(Arc::new(hook)));
        run(&runtime, THREE_POINTS);
        runtime.index_store_ref().set_mutation_test_hook(None);
        assert_eq!(points.load(Ordering::Acquire), 3);
        assert_eq!(run(&runtime, "SELECT metric FROM t"), 3);
        let restarted = open(&killed);
        assert_eq!(run(&restarted, "SELECT metric FROM t"), 0, "{replicated}");
        drop(runtime);
        assert_eq!(run(&open(&directory), "SELECT metric FROM t"), 3);
    }
}

/// The first point of a refused statement goes too, but its series stays: a
/// later point uses it, and has its tags after a kill.
#[test]
fn a_refused_statement_leaves_no_points() {
    let directory = tempfile::tempdir().expect("directory");
    let killed = tempfile::tempdir().expect("directory");
    let runtime = primary(&directory);
    run(&runtime, "CREATE TIMESERIES t");
    let from = runtime
        .primary_replication()
        .expect("primary")
        .current_logical_lsn();
    let refused = "INSERT INTO t (metric, value, tags, timestamp) VALUES \
        ('a', 1.5, '{\"host\":\"x\"}', 1000), (NULL, 1.5, '{\"host\":\"y\"}', 2000)";
    runtime.execute_query(refused).expect_err("no metric");
    assert_eq!(run(&runtime, "SELECT metric FROM t"), 0);
    assert_eq!(sent_after(&runtime, from), []);
    let point = "INSERT INTO t (metric, value, tags, timestamp) VALUES \
        ('a', 2.5, '{\"host\":\"x\"}', 3000)";
    run(&runtime, point);
    copy_files(directory.path(), killed.path());
    let restarted = primary(&killed);
    let tagged = "SELECT metric FROM t WHERE tags.host = 'x'";
    assert_eq!(run(&runtime, tagged), 1);
    assert_eq!(run(&restarted, tagged), 1);
    assert_eq!(run(&restarted, "SELECT metric FROM t"), 1);
}

/// The rows of a refresh and what replicas get are one write.
#[test]
fn a_refresh_whose_write_fails_keeps_the_rows_from_before() {
    let directory = tempfile::tempdir().expect("directory");
    let runtime = primary(&directory);
    run(&runtime, "CREATE TABLE s (id INT, n INT)");
    run(&runtime, "INSERT INTO s (id, n) VALUES (1, 5)");
    run(
        &runtime,
        "CREATE MATERIALIZED VIEW t AS SELECT id, n FROM s",
    );
    run(&runtime, "REFRESH MATERIALIZED VIEW t");
    run(&runtime, "INSERT INTO s (id, n) VALUES (2, 6), (3, 6)");
    let from = runtime
        .primary_replication()
        .expect("primary")
        .current_logical_lsn();
    let refreshes = |runtime: &RedDBRuntime| {
        let primary = runtime.primary_replication().expect("primary");
        primary.sync_durable_projections().expect("sent");
        let spool = primary.logical_wal_spool.as_ref().expect("records");
        let records = spool.read_since(from, 10_000).expect("records");
        let records = records
            .iter()
            .map(|(_, bytes)| ChangeRecord::decode(bytes).expect("record"));
        let mut records: Vec<_> = records
            .filter(|record| record.operation == ChangeOperation::Refresh)
            .collect();
        records.retain(|record| record.collection == "t");
        assert!(records.iter().all(|record| record.metadata.is_some()));
        records
            .iter()
            .map(|record| record.refresh_records.as_ref().expect("rows").len())
            .collect::<Vec<_>>()
    };
    let store = runtime.db().store();
    let fail = &store.test_fail_deferred_wal_append;
    fail.store(true, Ordering::Release);
    runtime
        .execute_query("REFRESH MATERIALIZED VIEW t")
        .expect_err("a failed write");
    assert!(!fail.load(Ordering::Acquire));
    drop(store);
    assert_eq!(run(&runtime, "SELECT id FROM t"), 1);
    assert_eq!(refreshes(&runtime), []);

    run(&runtime, "REFRESH MATERIALIZED VIEW t");
    assert_eq!(run(&runtime, "SELECT id FROM t"), 3);
    assert_eq!(refreshes(&runtime), [3]);
    drop(runtime);
    assert_eq!(run(&primary(&directory), "SELECT id FROM t"), 3);
}
