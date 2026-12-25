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

/// The entities of `t`, `g` and `stored` that readers see, and the values of `t`.
fn everything(runtime: &RedDBRuntime) -> Vec<String> {
    let mut found: Vec<String> = runtime
        .execute_query("SELECT id, n FROM t ORDER BY id")
        .expect("rows")
        .result
        .records
        .iter()
        .map(|row| {
            ["id", "n"]
                .map(|name| row.get(name).expect(name).display_string())
                .join("=")
        })
        .collect();
    for name in ["g", "stored"] {
        let rows = runtime.db().store().get_collection(name).expect("rows");
        let rows = rows.query_all(|entity| entity.xmax == 0);
        let mut ids: Vec<_> = rows.iter().map(|entity| entity.id.raw()).collect();
        ids.sort_unstable();
        found.extend(ids.iter().map(|id| format!("{name} {id}")));
    }
    found
}

/// Serves `primary` to replicas until the task is stopped.
fn serve(
    io: &tokio::runtime::Runtime,
    primary: &RedDBRuntime,
) -> (String, tokio::task::JoinHandle<()>) {
    use crate::auth::{AuthConfig, AuthStore};
    let _io = io.enter();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
    let address = listener.local_addr().expect("address").to_string();
    let options = crate::GrpcServerOptions {
        bind_addr: address.clone(),
        tls: None,
    };
    let auth = AuthStore::new(AuthConfig {
        enabled: false,
        ..AuthConfig::default()
    });
    let server = crate::RedDBGrpcServer::with_options(primary.clone(), options, auth.into());
    let task = io.spawn(async move {
        let _ = server.serve_on(listener).await;
    });
    (format!("http://{address}"), task)
}

/// Opens the replica and waits until it is connected.
fn follow(directory: &std::path::Path, address: &str) -> RedDBRuntime {
    std::fs::create_dir_all(directory).expect("directory");
    let mut config = crate::replication::ReplicationConfig::replica(address);
    config.poll_interval_ms = 20;
    let options = RedDBOptions::persistent(directory.join("replica.rdb"))
        .with_storage_profile(crate::StorageDeployPreset::PrimaryReplicaDev.selection())
        .expect("profile")
        .with_replication(config);
    let replica = RedDBRuntime::with_options(options).expect("replica");
    let started = std::time::Instant::now();
    let state = || replica.db().store().get_config("replication.state");
    while !matches!(state(), Some(reddb_types::Value::Text(state)) if &*state == "healthy") {
        assert!(started.elapsed().as_secs() < 60, "{:?}", state());
        std::thread::sleep(std::time::Duration::from_millis(5));
    }
    replica
}

/// Waits until the replica has what `primary` has.
fn catch_up(replica: &RedDBRuntime, primary: &RedDBRuntime) {
    replica
        .wait_for_lsn(
            primary.primary_logical_head_lsn(),
            std::time::Duration::from_secs(60),
        )
        .expect("wait")
        .unwrap_or_else(|error| {
            let state = |key: &str| replica.db().store().get_config(key);
            let (state, message) = (state("replication.state"), state("replication.last_error"));
            panic!("the replica gets every record: {error:?}, {state:?}, {message:?}")
        });
}

/// A statement answers before the background worker has written its records to
/// the files that replicas read. A primary that is killed in between has them
/// in its own log, and a replica gets them after the next start.
#[test]
fn a_killed_primary_sends_the_records_that_its_files_miss() {
    use std::io::BufRead;
    let io = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("tasks");
    // First the worker writes nothing after the answers. Then it runs as
    // always, and the kill comes at any moment, also inside one of its writes.
    let mut behind = 0;
    for round in 0..13 {
        let held = round == 0;
        let directory = tempfile::tempdir().expect("directory");
        let files = tempfile::tempdir().expect("directory");
        let replica = files.path().join("replica");
        let (log, sent_before) = {
            let primary = primary(&directory);
            // It follows before there is anything to copy.
            let (address, service) = serve(&io, &primary);
            let following = follow(&replica, &address);
            run(&primary, "CREATE TABLE t (id INT PRIMARY KEY, n INT)");
            run(&primary, "CREATE GRAPH g");
            run(&primary, "CREATE KV stored");
            for id in 1..=5 {
                run(
                    &primary,
                    &format!("INSERT INTO t (id, n) VALUES (-{id}, 0)"),
                );
            }
            catch_up(&following, &primary);
            assert_eq!(everything(&following), everything(&primary));
            drop(following);
            service.abort();
            let _ = io.block_on(service);
            let sent = primary.primary_replication().expect("primary");
            sent.sync_durable_projections().expect("sent");
            let plan = primary.primary_replica_file_plan().expect("files");
            (plan.wal_segment_path(1), primary.primary_logical_head_lsn())
        };

        let mut child = std::process::Command::new(std::env::current_exe().expect("tests"))
            .args([
                "--exact",
                "runtime::new_rows::tests::killed_primary_child",
                "--nocapture",
                "--test-threads=1",
            ])
            .env("REDDB_KILLED_PRIMARY", directory.path())
            .env("REDDB_KILLED_PRIMARY_HELD", if held { "1" } else { "0" })
            .stdout(std::process::Stdio::piped())
            .spawn()
            .expect("child");
        let mut lines = std::io::BufReader::new(child.stdout.take().expect("answers")).lines();
        let mut answered = std::collections::BTreeSet::new();
        let mut head = 0;
        let mut note = |line: std::io::Result<String>| {
            // The kill can cut the last line. It has no end mark then.
            let line = line.unwrap_or_default();
            let Some(line) = line.strip_suffix(" .") else {
                return;
            };
            if let Some((_, id)) = line.split_once("answered ") {
                answered.insert(id.parse::<i64>().expect("id"));
            } else if let Some((_, lsn)) = line.split_once("head ") {
                head = lsn.parse::<u64>().expect("lsn");
            }
        };
        let wanted = if held { 40 } else { 150 + round * 61 };
        let mut seen = 0;
        while seen < wanted {
            let line = lines.next().expect("the child stopped before the kill");
            seen += usize::from(line.as_ref().is_ok_and(|line| line.contains("answered ")));
            note(line);
        }
        if held {
            note(lines.next().expect("the last number"));
        }
        // SIGKILL: nothing of the process runs any more.
        child.kill().expect("kill");
        child.wait().expect("child");
        lines.for_each(&mut note);

        let written = reddb_file::PrimaryReplicaWalSegment::read_from_path(&log)
            .map(|segment| segment.records.last().map_or(0, |record| record.lsn));
        if held {
            let written = written.as_ref().expect("log");
            // The start of the child writes records too, before it is held.
            assert!(*written >= sent_before, "{written} before {sent_before}");
            assert!(head >= written + 9, "the files have {written} of {head}");
        }

        let primary = primary(&directory);
        let kept = everything(&primary);
        for id in &answered {
            // The child deletes every fourth row again.
            assert!(
                (*id > 1_000_000 && id % 4 == 2)
                    || kept.iter().any(|row| row.starts_with(&format!("{id}="))),
                "round {round}: the primary lost row {id}"
            );
        }
        let recovered = primary.primary_logical_head_lsn();
        assert!(recovered >= head, "round {round}: {recovered} of {head}");
        behind += usize::from(written.map_or(true, |lsn| lsn < recovered));
        // One after the other, each once.
        let sent = primary.primary_replication().expect("primary");
        let spool = sent.complete_logical_spool().expect("read").expect("log");
        let numbers: Vec<u64> = spool
            .read_since(sent_before, usize::MAX)
            .expect("records")
            .into_iter()
            .map(|(lsn, _)| lsn)
            .collect();
        assert_eq!(
            numbers,
            (sent_before + 1..=recovered).collect::<Vec<_>>(),
            "round {round}"
        );

        let (address, service) = serve(&io, &primary);
        let following = follow(&replica, &address);
        catch_up(&following, &primary);
        assert_eq!(everything(&following), kept, "round {round}");
        // It read the records, and not a new copy of the primary.
        assert_eq!(primary.replication_full_resync_count(), 0);
        drop(following);
        run(&primary, "INSERT INTO t (id, n) VALUES (-6, 0)");
        let following = follow(&replica, &address);
        catch_up(&following, &primary);
        assert_eq!(
            everything(&following),
            everything(&primary),
            "round {round}"
        );
        drop(following);
        service.abort();
        let _ = io.block_on(service);
    }
    println!("the files were behind the primary after {behind} of 13 kills");
}

/// Runs only inside the test above, which kills it.
#[test]
fn killed_primary_child() {
    let Some(path) = std::env::var_os("REDDB_KILLED_PRIMARY") else {
        return;
    };
    let options = RedDBOptions::persistent(std::path::Path::new(&path).join("primary.rdb"))
        .with_storage_profile(crate::StorageDeployPreset::PrimaryReplicaDev.selection())
        .expect("profile")
        .with_replication(crate::replication::ReplicationConfig::primary());
    let runtime = RedDBRuntime::with_options(options).expect("primary");
    let answered = |id: i64| println!("answered {id} .");
    if std::env::var("REDDB_KILLED_PRIMARY_HELD").as_deref() == Ok("1") {
        let sent = runtime.primary_replication().expect("primary");
        sent.sync_durable_projections().expect("sent");
        sent.break_projection_for_test(false);
        run(&runtime, "INSERT INTO g NODE (label, n) VALUES ('a', 1)");
        run(
            &runtime,
            "INSERT INTO stored KV (key, value) VALUES ('a', 1)",
        );
        run(&runtime, "UPDATE t SET n = 7 WHERE id = -1");
        run(&runtime, "DELETE FROM t WHERE id = -2");
        run(
            &runtime,
            "INSERT INTO t (id, n) VALUES (1, 1), (2, 1), (3, 1)",
        );
        (1..=3).for_each(answered);
        for id in 4..=40 {
            run(&runtime, &format!("INSERT INTO t (id, n) VALUES ({id}, 1)"));
            answered(id);
        }
        println!("head {} .", runtime.primary_logical_head_lsn());
        loop {
            std::thread::park();
        }
    }
    std::thread::scope(|scope| {
        for writer in 1..=8_i64 {
            let runtime = &runtime;
            scope.spawn(move || {
                for turn in 0..100_000_i64 {
                    let id = writer * 1_000_000 + turn;
                    run(runtime, &format!("INSERT INTO t (id, n) VALUES ({id}, 1)"));
                    answered(id);
                    if turn % 4 == 3 {
                        run(runtime, &format!("UPDATE t SET n = 2 WHERE id = {id}"));
                        run(runtime, &format!("DELETE FROM t WHERE id = {}", id - 1));
                    }
                }
            });
        }
    });
}
