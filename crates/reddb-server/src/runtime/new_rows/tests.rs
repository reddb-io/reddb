use crate::replication::cdc::{ChangeOperation, ChangeRecord};
use crate::{RedDBOptions, RedDBRuntime};
use std::sync::atomic::Ordering;

fn primary(directory: &tempfile::TempDir) -> RedDBRuntime {
    let options = RedDBOptions::persistent(directory.path().join("primary.rdb"))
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
    let primary = runtime.primary_replication().expect("primary");
    primary.sync_durable_projections().expect("sent");
    let spool = primary.logical_wal_spool.as_ref().expect("records");
    let mut rows = Vec::new();
    let mut add = |record: &ChangeRecord| {
        if record.operation == ChangeOperation::Insert && record.collection == "t" {
            assert!(record.entity_bytes.is_some(), "{record:?}");
            rows.push((record.collection.clone(), record.entity_id));
        }
    };
    for (_, bytes) in spool.read_since(from, 10_000).expect("records") {
        let record = ChangeRecord::decode(&bytes).expect("record");
        match &record.refresh_records {
            Some(members) => members
                .iter()
                .for_each(|member| add(&ChangeRecord::decode(member).expect("member"))),
            None => add(&record),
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
        let fail = &runtime.db().store().test_fail_deferred_wal_append;
        fail.store(true, Ordering::Release);
        let error = runtime
            .execute_query(statement)
            .expect_err("a failed write")
            .to_string();
        assert!(error.contains("injected"), "{statement}: {error}");
        assert!(!fail.load(Ordering::Acquire));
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
