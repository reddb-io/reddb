use crate::replication::cdc::{ChangeOperation, ChangeRecord};
use crate::{RedDBOptions, RedDBRuntime};
use std::sync::atomic::Ordering;

fn primary(directory: &tempfile::TempDir) -> RedDBRuntime {
    let options = RedDBOptions::persistent(directory.path().join("primary.rdb"))
        .with_storage_profile(crate::StorageDeployPreset::PrimaryReplicaDev.selection())
        .expect("")
        .with_replication(crate::replication::ReplicationConfig::primary());
    RedDBRuntime::with_options(options).expect("")
}

fn run(runtime: &RedDBRuntime, sql: &str) -> usize {
    let result = runtime.execute_query(sql);
    let result = result.unwrap_or_else(|error| panic!("{sql}: {error}"));
    result.result.records.len()
}

fn sent_after(runtime: &RedDBRuntime, from: u64) -> Vec<(String, u64)> {
    let mut rows = changes_after(runtime, from);
    rows.retain(|record| record.operation == ChangeOperation::Insert);
    assert!(rows.iter().all(|record| record.entity_bytes.is_some()));
    let rows = rows.into_iter();
    rows.map(|record| (record.collection, record.entity_id))
        .collect()
}

fn changes_after(runtime: &RedDBRuntime, from: u64) -> Vec<ChangeRecord> {
    let primary = runtime.primary_replication().expect("");
    primary.sync_durable_projections().expect("");
    let spool = primary.logical_wal_spool.as_ref().expect("");
    let mut rows = Vec::new();
    let mut add = |record: ChangeRecord| {
        if record.collection == "t" {
            rows.push(record);
        }
    };
    for (_, bytes) in spool.read_since(from, 10_000).expect("") {
        let record = ChangeRecord::decode(&bytes).expect("");
        match &record.refresh_records {
            Some(members) => members
                .iter()
                .for_each(|member| add(ChangeRecord::decode(member).expect(""))),
            None => add(record),
        }
    }
    rows
}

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
        let directory = tempfile::tempdir().expect("");
        let runtime = primary(&directory);
        for sql in *setup {
            run(&runtime, sql);
        }
        let from = runtime
            .primary_replication()
            .expect("")
            .current_logical_lsn();
        let nothing = |runtime: &RedDBRuntime, when: &str| {
            for question in ["SELECT id FROM t", "SELECT id FROM t WHERE n = 5"] {
                assert_eq!(run(runtime, question), 0);
            }
            assert_eq!(sent_after(runtime, from), []);
        };
        let store = runtime.db().store();
        let fail = &store.test_fail_deferred_wal_append;
        fail.store(true, Ordering::Release);
        let error = runtime.exec_err(statement).to_string();
        assert!(error.contains("injected"));
        assert!(!fail.load(Ordering::Acquire));
        drop(store);
        nothing(&runtime, "after the error");
        run(&runtime, statement);
        let rows = run(&runtime, "SELECT id FROM t");
        assert_eq!(rows, statement.matches("), (").count() + 1);
        let sent = sent_after(&runtime, from);
        assert_eq!(sent.len(), rows);
        drop(runtime);
        let runtime = primary(&directory);
        assert_eq!(run(&runtime, "SELECT id FROM t"), rows);
    }
}

#[test]
fn a_bulk_insert_logs_the_stored_bytes_in_statement_order() {
    use crate::storage::{EntityId, UnifiedStore};
    let directory = tempfile::tempdir().unwrap();
    let runtime = primary(&directory);
    run(&runtime, "CREATE TABLE t (note TEXT, id INT, amount INT)");
    run(&runtime, "CREATE INDEX t_id ON t USING HASH (id)");
    let from = runtime.primary_replication().unwrap().current_logical_lsn();
    let values = (0..1100)
        .map(|n| format!("({n}, 'row-{n}', {})", n % 17))
        .collect::<Vec<_>>()
        .join(",");
    run(
        &runtime,
        &format!("INSERT INTO t (amount, note, id) VALUES {values}"),
    );
    let records = changes_after(&runtime, from);
    assert_eq!(records.len(), 1100);
    let store = runtime.db().store();
    let ids: Vec<_> = records.iter().map(|r| EntityId::new(r.entity_id)).collect();
    let stored = store.get_batch("t", &ids);
    for (n, (record, row)) in records.iter().zip(stored).enumerate() {
        let row = row.unwrap();
        assert_eq!(record.operation, ChangeOperation::Insert);
        assert_eq!(
            row.data.as_row().unwrap().get_field("amount"),
            Some(&reddb_types::Value::Integer(n as i64))
        );
        assert_eq!(
            record.entity_bytes.as_deref(),
            Some(UnifiedStore::serialize_entity(&row, store.format_version()).as_slice())
        );
    }
}

#[test]
fn rows_of_a_transaction_reach_the_replicas_once() {
    let directory = tempfile::tempdir().expect("");
    let runtime = primary(&directory);
    run(&runtime, "CREATE TABLE t (id INT, n INT)");
    let from = runtime
        .primary_replication()
        .expect("")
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
    assert_eq!(sent.len(), 2);
    let from = runtime
        .primary_replication()
        .expect("")
        .current_logical_lsn();
    let values: Vec<_> = (10..3010).map(|id| format!("({id}, 1)")).collect();
    let sql = format!("INSERT INTO t (id, n) VALUES {}", values.join(", "));
    run(&runtime, &sql);
    let sent = sent_after(&runtime, from);
    assert_eq!(sent.len(), 3000);
    assert!(sent.windows(2).all(|pair| pair[0].1 < pair[1].1));
}

#[test]
fn the_edges_of_a_new_node_reach_the_replicas() {
    use crate::application::{CreateNodeGraphLinkInput, CreateNodeInput};
    use crate::storage::EntityId;
    let directory = tempfile::tempdir().expect("");
    let runtime = primary(&directory);
    run(&runtime, "CREATE GRAPH t");
    let position = || {
        let primary = runtime.primary_replication().expect("");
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
        node.expect("").id
    };
    let others = [node("a", &[]), node("b", &[])];
    let from = position();
    let linked = node("c", &others);
    let stored = || {
        let nodes = runtime.db().store().get_collection("t").expect("");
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
        node_links: vec![CreateNodeGraphLinkInput {
            target: linked,
            edge_label: "knows".into(),
            weight: 1.0,
        }],
        ..Default::default()
    });
    assert!(failed.is_err());
    assert_eq!((labelled("d"), labelled("knows")), (0, edges));
    assert_eq!((labelled("c"), edges), (1, 2));
}

#[test]
fn removed_rows_reach_the_replicas_once() {
    use crate::application::{DeleteEntityInput, RuntimeEntityPort};
    use crate::storage::EntityId;
    let ids = |runtime: &RedDBRuntime| -> std::collections::BTreeSet<u64> {
        let rows = runtime.db().store().get_collection("t").expect("");
        let rows = rows.query_all(|entity| entity.xmax == 0);
        rows.iter().map(|entity| entity.id.raw()).collect()
    };
    let remove_one = |runtime: &RedDBRuntime| {
        let id = EntityId::new(*ids(runtime).first().expect(""));
        let input = || DeleteEntityInput {
            collection: "t".into(),
            id,
        };
        assert!(runtime.delete_entity(input()).expect("").deleted);
        assert!(!runtime.delete_entity(input()).expect("").deleted);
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
        let directory = tempfile::tempdir().expect("");
        let runtime = primary(&directory);
        for sql in &setup {
            run(&runtime, sql);
        }
        let before = ids(&runtime);
        let from = runtime
            .primary_replication()
            .expect("")
            .current_logical_lsn();
        command(&runtime);
        let after = ids(&runtime);
        let gone: Vec<_> = before.difference(&after).copied().collect();
        assert_eq!(gone.len(), count);
        let mut sent = changes_after(&runtime, from);
        sent.retain(|record| record.operation == ChangeOperation::Delete);
        let sent: Vec<_> = sent.iter().map(|record| record.entity_id).collect();
        assert_eq!(sent, gone);
        drop(runtime);
        assert_eq!(ids(&primary(&directory)), after);
    }
}
