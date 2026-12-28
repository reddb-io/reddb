use reddb_server::replication::ReplicationConfig;
use reddb_server::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
use reddb_server::{RedDBOptions, RedDBRuntime};

fn is_catalog_create_envelope(record: &reddb_server::replication::cdc::ChangeRecord) -> bool {
    use reddb_server::replication::cdc::ChangeOperation;
    record.operation == ChangeOperation::Transaction
        && record
            .metadata
            .as_ref()
            .and_then(|value| value.as_str())
            .and_then(ChangeOperation::from_wire_str)
            .is_some_and(ChangeOperation::is_catalog_create)
}

/// Closes the log file, so that a test can take it away. Records still on their
/// way would open it again, and later ones would go into the file taken away.
fn close_spool(replication: &reddb_server::replication::primary::PrimaryReplication) {
    replication
        .sync_durable_projections()
        .expect("the records reach the files");
    replication
        .logical_wal_spool
        .as_ref()
        .expect("logical WAL spool")
        .close_writer();
}

fn logical_records(runtime: &RedDBRuntime) -> Vec<reddb_server::replication::cdc::ChangeRecord> {
    let mut records = every_logical_record(runtime);
    records.retain(|record| !is_catalog_create_envelope(record));
    records
}

fn every_logical_record(
    runtime: &RedDBRuntime,
) -> Vec<reddb_server::replication::cdc::ChangeRecord> {
    let primary = runtime.primary_replication().expect("primary");
    primary
        .sync_durable_projections()
        .expect("the records reach the files");
    let plan = runtime.primary_replica_file_plan().expect("file plan");
    let path = plan.wal_segment_path(1);
    if !path.exists() {
        return Vec::new();
    }
    reddb_file::PrimaryReplicaWalSegment::read_from_path(path)
        .expect("logical WAL")
        .records
        .into_iter()
        .map(|record| {
            reddb_server::replication::cdc::ChangeRecord::decode(&record.payload).expect("record")
        })
        .collect()
}

#[test]
fn rollback_never_publishes_logical_changes() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let runtime = RedDBRuntime::with_options(
        RedDBOptions::persistent(directory.path().join("primary.rdb"))
            .with_replication(ReplicationConfig::primary()),
    )
    .expect("primary");
    runtime
        .execute_query("CREATE TABLE rollback_rows (id INT)")
        .expect("schema");
    let before = runtime.primary_logical_head_lsn();
    set_current_connection_id(9001);
    runtime.execute_query("BEGIN").expect("begin");
    runtime
        .execute_query("INSERT INTO rollback_rows (id) VALUES (42)")
        .expect("insert");
    let during = runtime.primary_logical_head_lsn();
    runtime.execute_query("ROLLBACK").expect("rollback");
    clear_current_connection_id();
    assert_eq!(during, before, "uncommitted changes must remain private");
    assert_eq!(runtime.primary_logical_head_lsn(), before);
    assert!(logical_records(&runtime).is_empty());
    assert!(runtime
        .execute_query("SELECT * FROM rollback_rows")
        .expect("query")
        .result
        .records
        .is_empty());
}

#[test]
fn approximate_search_on_a_replica_finds_vectors_that_arrive_later() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let primary = RedDBRuntime::with_options(
        RedDBOptions::persistent(directory.path().join("primary.rdb"))
            .with_replication(ReplicationConfig::primary()),
    )
    .expect("primary");
    let replica = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("replica store");
    for runtime in [&primary, &replica] {
        runtime
            .execute_query("CREATE VECTOR places DIM 2 METRIC cosine")
            .expect("schema");
    }
    let nearest = |runtime: &RedDBRuntime, point: &str| {
        let sql = format!("VECTOR SEARCH places SIMILAR TO {point} MODE APPROXIMATE LIMIT 1");
        let found = runtime.execute_query(&sql).expect("search").result.records;
        found
            .first()
            .and_then(|row| row.get("content"))
            .map(|name| match name {
                reddb_types::Value::Text(name) => name.to_string(),
                other => panic!("{other:?}"),
            })
    };
    let applier = reddb_server::replication::logical::LogicalChangeApplier::new(0);
    let mut applied = 0;
    let mut catch_up = || {
        let records = logical_records(&primary);
        for record in &records[applied..] {
            applier
                .apply(
                    replica.db().as_ref(),
                    record,
                    reddb_server::replication::logical::ApplyMode::Replica,
                )
                .expect("apply");
        }
        applied = records.len();
    };
    let insert = |rows: &str| {
        primary
            .execute_query(&format!(
                "INSERT INTO places VECTOR (embedding, content) VALUES {rows}"
            ))
            .expect("insert");
    };
    insert("([1, 0], 'east')");
    catch_up();
    assert_eq!(nearest(&replica, "[1, 0]").as_deref(), Some("east"));

    insert("([0, 1], 'north')");
    insert("([-1, 0], 'west'), ([0, -1], 'south')");
    catch_up();
    for (point, name) in [
        ("[1, 0]", "east"),
        ("[0, 1]", "north"),
        ("[-1, 0]", "west"),
        ("[0, -1]", "south"),
    ] {
        assert_eq!(nearest(&primary, point).as_deref(), Some(name), "primary");
        assert_eq!(nearest(&replica, point).as_deref(), Some(name), "replica");
    }
}

/// A new node can bring edges to other nodes along. A replica gets them too.
#[test]
fn a_replica_gets_the_edges_of_a_new_node() {
    use reddb_server::application::{CreateNodeGraphLinkInput, CreateNodeInput, EntityUseCases};
    use reddb_server::storage::EntityId;
    for versioned in [false, true] {
        let directory = tempfile::tempdir().expect("temporary directory");
        let primary = RedDBRuntime::with_options(
            RedDBOptions::persistent(directory.path().join("primary.rdb"))
                .with_replication(ReplicationConfig::primary()),
        )
        .expect("primary");
        let replica = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("replica store");
        for runtime in [&primary, &replica] {
            runtime.execute_query("CREATE GRAPH people").expect("graph");
        }
        if versioned {
            primary
                .execute_query("ALTER TABLE people SET VERSIONED = true")
                .expect("versioned");
        }
        let entities = EntityUseCases::new(&primary);
        let node = |label: &str, targets: &[EntityId]| {
            let links = targets.iter().map(|target| CreateNodeGraphLinkInput {
                target: *target,
                edge_label: "knows".into(),
                weight: 1.0,
            });
            let input = CreateNodeInput {
                collection: "people".into(),
                label: label.into(),
                node_type: None,
                properties: Vec::new(),
                metadata: Vec::new(),
                embeddings: Vec::new(),
                table_links: Vec::new(),
                node_links: links.collect(),
            };
            entities.create_node(input).expect("node").id
        };
        let first = node("ada", &[]);
        let second = node("bob", &[first]);
        node("eve", &[first, second]);

        let applier = reddb_server::replication::logical::LogicalChangeApplier::new(0);
        for record in logical_records(&primary) {
            applier
                .apply(
                    replica.db().as_ref(),
                    &record,
                    reddb_server::replication::logical::ApplyMode::Replica,
                )
                .expect("apply");
        }
        let edges = |runtime: &RedDBRuntime| {
            let found = runtime
                .execute_query("MATCH (a)-[e:knows]->(b) RETURN a.label AS a, b.label AS b")
                .expect("edges");
            let mut edges: Vec<_> = found
                .result
                .records
                .iter()
                .map(|row| format!("{:?} {:?}", row.get("a"), row.get("b")))
                .collect();
            edges.sort();
            edges
        };
        assert_eq!(edges(&primary).len(), 3, "versioned: {versioned}");
        assert_eq!(edges(&replica), edges(&primary), "versioned: {versioned}");
    }
}

#[test]
fn commit_publishes_only_surviving_savepoint_changes_in_commit_order() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let path = directory.path().join("primary.rdb");
    let options = RedDBOptions::persistent(&path).with_replication(ReplicationConfig::primary());
    let primary = RedDBRuntime::with_options(options.clone()).expect("primary");
    let replica = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("replica store");
    for runtime in [&primary, &replica] {
        runtime
            .execute_query("CREATE TABLE committed_rows (id INT)")
            .expect("schema");
    }
    let schema = primary.primary_logical_head_lsn();
    set_current_connection_id(9002);
    primary.execute_query("BEGIN").expect("begin");
    primary
        .execute_query("INSERT INTO committed_rows (id) VALUES (1)")
        .expect("insert");
    primary
        .execute_query("SAVEPOINT discarded")
        .expect("savepoint");
    primary
        .execute_query("INSERT INTO committed_rows (id) VALUES (2)")
        .expect("insert");
    primary
        .execute_query("ROLLBACK TO SAVEPOINT discarded")
        .expect("rollback savepoint");
    clear_current_connection_id();
    primary
        .execute_query("INSERT INTO committed_rows (id) VALUES (3)")
        .expect("autocommit");
    set_current_connection_id(9002);
    primary.execute_query("COMMIT").expect("commit");
    clear_current_connection_id();
    let records = logical_records(&primary);
    assert_eq!(records.len(), 2, "aborted savepoint must not be published");
    assert_eq!(
        records.iter().map(|record| record.lsn).collect::<Vec<_>>(),
        vec![schema + 1, schema + 2]
    );
    let applier = reddb_server::replication::logical::LogicalChangeApplier::new(0);
    for record in &records {
        applier
            .apply(
                replica.db().as_ref(),
                record,
                reddb_server::replication::logical::ApplyMode::Replica,
            )
            .expect("apply");
    }
    assert_eq!(
        replica
            .execute_query("SELECT * FROM committed_rows")
            .expect("query")
            .result
            .records
            .len(),
        2
    );
    assert!(replica
        .execute_query("SELECT * FROM committed_rows WHERE id = 2")
        .expect("query")
        .result
        .records
        .is_empty());
    drop(primary);
    let reopened = RedDBRuntime::with_options(options).expect("reopen");
    assert_eq!(
        logical_records(&reopened).len(),
        2,
        "restart does not duplicate projection"
    );
}

#[test]
#[cfg(debug_assertions)]
fn durable_transaction_recovers_projection_after_process_loss() {
    for point in ["before_wal", "after_wal", "after_projection"] {
        let directory = tempfile::tempdir().expect("temporary directory");
        let path = directory.path().join("primary.rdb");
        let options =
            RedDBOptions::persistent(&path).with_replication(ReplicationConfig::primary());
        {
            let runtime = RedDBRuntime::with_options(options.clone()).expect("primary");
            runtime
                .execute_query("CREATE TABLE crash_rows (id INT)")
                .expect("schema");
            runtime
                .execute_query("INSERT INTO crash_rows (id) VALUES (99)")
                .expect("seed deleted row");
            runtime.flush().expect("checkpoint schema");
        }
        let status = std::process::Command::new(std::env::current_exe().expect("test executable"))
            .args([
                "--exact",
                "transaction_projection_crash_child",
                "--nocapture",
            ])
            .env("REDDB_TRANSACTION_REPLICATION_CRASH_PATH", &path)
            .env("REDDB_TRANSACTION_REPLICATION_CRASH_TEST", point)
            .status()
            .expect("crash child");
        assert_eq!(status.code(), Some(173), "crash at {point}");
        assert!(
            path.with_extension("committing").exists(),
            "{point}: the process stopped before the commit"
        );
        let recovered = RedDBRuntime::with_options(options.clone()).expect("recover");
        let rows = recovered
            .execute_query("SELECT id FROM crash_rows ORDER BY id")
            .expect("query");
        let ids: Vec<String> = rows
            .result
            .records
            .iter()
            .map(|row| row.get("id").expect("id").display_string())
            .collect();
        let stored: &[&str] = if point == "before_wal" {
            &["99"]
        } else {
            &["1", "2"]
        };
        assert_eq!(ids, stored, "source after {point}");
        let expected = if point == "before_wal" { 1 } else { 2 };
        assert_eq!(
            logical_records(&recovered).len(),
            expected,
            "projection after {point}"
        );
        drop(recovered);
        let reopened = RedDBRuntime::with_options(options).expect("reopen recovered primary");
        assert_eq!(
            logical_records(&reopened).len(),
            expected,
            "idempotent recovery after {point}"
        );
    }
}

#[test]
#[cfg(debug_assertions)]
fn transaction_projection_crash_child() {
    let Ok(path) = std::env::var("REDDB_TRANSACTION_REPLICATION_CRASH_PATH") else {
        return;
    };
    let runtime = RedDBRuntime::with_options(
        RedDBOptions::persistent(&path).with_replication(ReplicationConfig::primary()),
    )
    .expect("primary");
    set_current_connection_id(9010);
    runtime.execute_query("BEGIN").expect("begin");
    runtime
        .execute_query("INSERT INTO crash_rows (id) VALUES (1), (2)")
        .expect("insert");
    runtime
        .execute_query("SAVEPOINT removed")
        .expect("savepoint");
    runtime
        .execute_query("INSERT INTO crash_rows (id) VALUES (3)")
        .expect("discarded insert");
    runtime
        .execute_query("ROLLBACK TO SAVEPOINT removed")
        .expect("rollback savepoint");
    runtime
        .execute_query("DELETE FROM crash_rows WHERE id = 99")
        .expect("delete");
    // Opening the store publishes records too. Only this commit may stop there.
    let point = std::env::var("REDDB_TRANSACTION_REPLICATION_CRASH_TEST").expect("crash point");
    let marker = std::path::Path::new(&path).with_extension("committing");
    std::fs::write(marker, b"").expect("marker");
    std::env::set_var("REDDB_TRANSACTION_REPLICATION_CRASH_AT", point);
    runtime.execute_query("COMMIT").expect("commit");
    panic!("expected crash point");
}

/// Statements of one crash test: the collections, then the change.
#[cfg(debug_assertions)]
const STATEMENTS_AT_A_CRASH: &[(&str, &[&str], &str)] = &[
    (
        "update of one row",
        &["CREATE TABLE changed (id INT, n INT)"],
        "UPDATE changed SET n = 1 WHERE id = 7",
    ),
    (
        "update of one row by key",
        &["CREATE TABLE changed (id INT PRIMARY KEY, n INT)"],
        "UPDATE changed SET n = 1 WHERE id = 7",
    ),
    (
        "update of every row",
        &["CREATE TABLE changed (id INT, n INT)"],
        "UPDATE changed SET n = 1",
    ),
    (
        "delete of one row",
        &["CREATE TABLE changed (id INT, n INT)"],
        "DELETE FROM changed WHERE id = 7",
    ),
    (
        "delete of many rows",
        &["CREATE TABLE changed (id INT PRIMARY KEY, n INT)"],
        "DELETE FROM changed WHERE id <= 30",
    ),
    (
        "insert",
        &["CREATE TABLE changed (id INT, n INT)"],
        "INSERT INTO changed (id, n) VALUES (100, 1)",
    ),
    (
        "insert of a row that expires",
        &["CREATE TABLE changed (id INT, n INT)"],
        "INSERT INTO changed (id, n) VALUES (100, 1) WITH EXPIRES AT 9999999999000",
    ),
    (
        "insert of a row with history",
        &[
            "CREATE TABLE changed (id INT, n INT)",
            "ALTER TABLE changed SET VERSIONED = true",
        ],
        "INSERT INTO changed (id, n) VALUES (100, 1)",
    ),
    (
        "insert of a row with a foreign key",
        &[
            "CREATE TABLE upper (id INT PRIMARY KEY)",
            "CREATE TABLE changed (id INT, n INT, up INT, FOREIGN KEY (up) REFERENCES upper (id))",
        ],
        "INSERT INTO changed (id, n) VALUES (100, 1)",
    ),
    (
        "insert of several rows",
        &["CREATE TABLE changed (id INT, n INT)"],
        "INSERT INTO changed (id, n) VALUES (100, 1), (101, 1), (102, 1)",
    ),
    (
        "insert of several rows with a key and an index",
        &[
            "CREATE TABLE changed (id INT PRIMARY KEY, n INT)",
            "CREATE INDEX changed_n ON changed (n) USING BTREE",
        ],
        "INSERT INTO changed (id, n) VALUES (100, 1), (101, 1), (102, 1)",
    ),
    (
        "insert of several rows that expire",
        &["CREATE TABLE changed (id INT, n INT)"],
        "INSERT INTO changed (id, n) VALUES (100, 1), (101, 1) WITH EXPIRES AT 9999999999000",
    ),
    (
        "insert of several rows with history",
        &[
            "CREATE TABLE changed (id INT, n INT)",
            "ALTER TABLE changed SET VERSIONED = true",
        ],
        "INSERT INTO changed (id, n) VALUES (100, 1), (101, 1)",
    ),
    (
        "insert of selected rows",
        &["CREATE TABLE changed (id INT, n INT)"],
        "INSERT INTO changed (id, n) SELECT id, n FROM changed",
    ),
    (
        "insert with events",
        &["CREATE TABLE changed (id INT, n INT) WITH EVENTS TO sent"],
        "INSERT INTO changed (id, n) VALUES (100, 1)",
    ),
    (
        "insert of several rows with events",
        &["CREATE TABLE changed (id INT, n INT) WITH EVENTS TO sent"],
        "INSERT INTO changed (id, n) VALUES (100, 1), (101, 1)",
    ),
    (
        "update with events",
        &["CREATE TABLE changed (id INT, n INT) WITH EVENTS TO sent"],
        "UPDATE changed SET n = 1 WHERE id <= 3",
    ),
    (
        "delete with events",
        &["CREATE TABLE changed (id INT, n INT) WITH EVENTS TO sent"],
        "DELETE FROM changed WHERE id <= 3",
    ),
    (
        "a new counter",
        &["CREATE KV changed"],
        "KV INCR changed.new",
    ),
    (
        "a known counter",
        &["CREATE KV changed"],
        "KV INCR changed.k7",
    ),
    (
        "a known counter that expires",
        &["CREATE KV changed"],
        "KV INCR changed.k7 EXPIRE 1 h",
    ),
    (
        "new keys",
        &["CREATE KV changed"],
        "INSERT INTO changed KV (key, value) VALUES ('a', 1), ('b', 1)",
    ),
    (
        "new and known keys",
        &["CREATE KV changed"],
        "INSERT INTO changed KV (key, value) VALUES ('k7', 1), ('b', 1)",
    ),
    (
        "a node",
        &["CREATE GRAPH changed"],
        "INSERT INTO changed NODE (label, n) VALUES ('a', 1)",
    ),
    (
        "nodes that expire",
        &["CREATE GRAPH changed"],
        "INSERT INTO changed NODE (label, n) VALUES ('a', 1), ('b', 1) WITH EXPIRES AT 9999999999000",
    ),
    (
        "an edge",
        &["CREATE GRAPH changed"],
        "INSERT INTO changed EDGE (label, from, to) VALUES ('knows', 'k1', 'k2')",
    ),
    (
        "a vector",
        &["CREATE VECTOR changed DIM 2 METRIC cosine"],
        "INSERT INTO changed VECTOR (dense, content) VALUES ([0, 1], 'a')",
    ),
    (
        "vectors",
        &["CREATE VECTOR changed DIM 2 METRIC cosine"],
        "INSERT INTO changed VECTOR (dense, content) VALUES ([0, 1], 'a'), ([1, 1], 'b')",
    ),
    (
        "a point in time",
        &["CREATE TIMESERIES changed RETENTION 90 d"],
        "INSERT INTO changed (metric, value) VALUES ('m', 1.0)",
    ),
    (
        "a setting",
        &["CREATE CONFIG changed"],
        "PUT CONFIG changed k7 = 1",
    ),
];

/// A primary that stops at any moment of a statement must not keep a change
/// that its replicas never get, and must not send one that it lost (B-452).
#[test]
#[cfg(debug_assertions)]
fn a_statement_and_its_records_survive_a_crash_together() {
    let run = |runtime: &RedDBRuntime, sql: &str| {
        runtime
            .execute_query(sql)
            .unwrap_or_else(|error| panic!("{sql}: {error}"))
    };
    let rows_of_table = |runtime: &RedDBRuntime| -> Vec<String> {
        run(runtime, "SELECT id, n FROM changed ORDER BY id")
            .result
            .records
            .iter()
            .map(|row| {
                ["id", "n"]
                    .map(|name| row.get(name).expect(name).display_string())
                    .join("=")
            })
            .collect()
    };
    // The numbers of the entities. A replica keeps a removed one for its older
    // readers.
    let entities = |runtime: &RedDBRuntime| -> Vec<String> {
        let store = runtime.db().store();
        let collection = store.get_collection("changed").expect("collection");
        let mut ids: Vec<u64> = collection
            .query_all(|entity| entity.xmax == 0)
            .into_iter()
            .map(|entity| entity.id.raw())
            .collect();
        ids.sort_unstable();
        ids.iter().map(u64::to_string).collect()
    };
    // The numbers of the change events, as a subscriber reads them.
    let events = |runtime: &RedDBRuntime| -> Vec<u64> {
        run(runtime, "SELECT payload FROM QUEUE sent LIMIT 1000")
            .result
            .records
            .iter()
            .map(|row| {
                let Some(reddb_types::Value::Json(payload)) = row.get("payload") else {
                    panic!("no JSON payload: {row:?}");
                };
                let payload: serde_json::Value =
                    serde_json::from_slice(payload).expect("JSON payload");
                payload["lsn"].as_f64().expect("number of the event") as u64
            })
            .collect()
    };
    let mut wrong = Vec::new();
    for (name, setup, statement) in STATEMENTS_AT_A_CRASH {
        for point in ["before_wal", "after_wal", "after_projection"] {
            let directory = tempfile::tempdir().expect("temporary directory");
            let path = directory.path().join("primary.rdb");
            let options =
                RedDBOptions::persistent(&path).with_replication(ReplicationConfig::primary());
            let with_events = setup[0].contains("EVENTS");
            let kind = setup[0].split(' ').nth(1).expect("kind");
            let rows = |runtime: &RedDBRuntime| match kind {
                "TABLE" => rows_of_table(runtime),
                _ => entities(runtime),
            };
            let (before, events_before) = {
                let primary = RedDBRuntime::with_options(options.clone()).expect("primary");
                for sql in *setup {
                    run(&primary, sql);
                }
                for id in 1..=60 {
                    let sql = match kind {
                        "TABLE" => format!("INSERT INTO changed (id, n) VALUES ({id}, 0)"),
                        "KV" => format!("KV PUT changed.k{id} = 0"),
                        "CONFIG" => format!("PUT CONFIG changed k{id} = 0"),
                        "GRAPH" => {
                            format!("INSERT INTO changed NODE (label, n) VALUES ('k{id}', 0)")
                        }
                        "VECTOR" => format!(
                            "INSERT INTO changed VECTOR (dense, content) VALUES ([1, 0], 'k{id}')"
                        ),
                        "TIMESERIES" => {
                            format!("INSERT INTO changed (metric, value) VALUES ('m', {id}.5)")
                        }
                        other => panic!("{other}"),
                    };
                    run(&primary, &sql);
                }
                let events = if with_events {
                    events(&primary)
                } else {
                    Vec::new()
                };
                (rows(&primary), events)
            };
            let status =
                std::process::Command::new(std::env::current_exe().expect("test executable"))
                    .args(["--exact", "statement_crash_child", "--nocapture"])
                    .env("REDDB_STATEMENT_CRASH_PATH", &path)
                    .env("REDDB_STATEMENT_CRASH_SQL", statement)
                    .env("REDDB_STATEMENT_CRASH_POINT", point)
                    .status()
                    .expect("crash child");
            assert_eq!(status.code(), Some(173), "{name}: crash at {point}");
            assert!(
                path.with_extension("running").exists(),
                "{name}, {point}: the process stopped before the statement"
            );

            let primary = RedDBRuntime::with_options(options.clone()).expect("recover");
            let replica =
                RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("replica store");
            for sql in *setup {
                run(&replica, sql);
            }
            let mut applier = reddb_server::replication::logical::LogicalChangeApplier::new(0);
            for record in every_logical_record(&primary) {
                if is_catalog_create_envelope(&record) {
                    // The replica has these collections already.
                    let last = applier.last_applied_lsn();
                    assert!(
                        last == 0 || record.lsn == last + 1,
                        "{name}, {point}: record {} after {last}",
                        record.lsn
                    );
                    applier =
                        reddb_server::replication::logical::LogicalChangeApplier::new(record.lsn);
                    continue;
                }
                applier
                    .apply(
                        replica.db().as_ref(),
                        &record,
                        reddb_server::replication::logical::ApplyMode::Replica,
                    )
                    .expect("apply");
            }
            let (here, there) = (rows(&primary), rows(&replica));
            if here != there {
                wrong.push(format!(
                    "{name}, {point}: primary {} rows, replica {} rows, only here {:?}, only there {:?}",
                    here.len(),
                    there.len(),
                    here.iter().filter(|row| !there.contains(row)).take(3).collect::<Vec<_>>(),
                    there.iter().filter(|row| !here.contains(row)).take(3).collect::<Vec<_>>(),
                ));
            }
            let kept = here != before;
            if kept != (point != "before_wal") {
                wrong.push(format!(
                    "{name}, {point}: the primary has the change: {kept}"
                ));
            }
            if with_events {
                let (sent, received) = (events(&primary), events(&replica));
                if sent != received {
                    wrong.push(format!(
                        "{name}, {point}: {} events on the primary, {} on the replica",
                        sent.len(),
                        received.len()
                    ));
                }
                if (sent.len() > events_before.len()) != kept {
                    wrong.push(format!(
                        "{name}, {point}: the primary has the change: {kept}, new events: {}",
                        sent.len() - events_before.len()
                    ));
                }
                // The next event may not repeat a number.
                run(&primary, "INSERT INTO changed (id, n) VALUES (200, 0)");
                let all = events(&primary);
                let last = sent.iter().max().copied().unwrap_or(0);
                if all.len() != sent.len() + 1 || all.iter().max().copied().unwrap_or(0) <= last {
                    wrong.push(format!(
                        "{name}, {point}: event numbers before {last}, after {:?}",
                        all.iter().max()
                    ));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[test]
#[cfg(debug_assertions)]
fn statement_crash_child() {
    let Ok(path) = std::env::var("REDDB_STATEMENT_CRASH_PATH") else {
        return;
    };
    let sql = std::env::var("REDDB_STATEMENT_CRASH_SQL").expect("statement");
    let runtime = RedDBRuntime::with_options(
        RedDBOptions::persistent(&path).with_replication(ReplicationConfig::primary()),
    )
    .expect("primary");
    // Opening the store publishes records too. Only this statement may stop there.
    let marker = std::path::Path::new(&path).with_extension("running");
    std::fs::write(marker, b"").expect("marker");
    let point = std::env::var("REDDB_STATEMENT_CRASH_POINT").expect("crash point");
    std::env::set_var("REDDB_TRANSACTION_REPLICATION_CRASH_AT", point);
    runtime.execute_query(&sql).expect("statement");
    panic!("expected crash point");
}

/// The rows of the queues `jobs` and `other`, and of their deliveries.
#[cfg(debug_assertions)]
fn queue_rows(runtime: &RedDBRuntime) -> [std::collections::BTreeSet<u64>; 3] {
    ["jobs", "other", "red.queue.meta"].map(|name| {
        let store = runtime.db().store();
        let Some(rows) = store.get_collection(name) else {
            return Default::default();
        };
        // A replica keeps a removed row for its older readers.
        rows.query_all(|row| row.xmax == 0)
            .into_iter()
            .map(|row| row.id.raw())
            .collect()
    })
}

/// As for statements: after a crash, both servers have the change of a queue
/// command, or neither has it (B-452).
#[test]
#[cfg(debug_assertions)]
fn a_queue_command_and_its_records_survive_a_crash_together() {
    queue_commands_at_a_crash(false);
}

/// The same for queues with history, which keep their rows in another way.
#[test]
#[cfg(debug_assertions)]
fn a_command_on_a_versioned_queue_and_its_records_survive_a_crash_together() {
    queue_commands_at_a_crash(true);
}

#[cfg(debug_assertions)]
fn queue_commands_at_a_crash(versioned: bool) {
    let mut wrong = Vec::new();
    for (name, command) in [
        ("push", "QUEUE PUSH jobs 'new'"),
        ("push with a key", "QUEUE PUSH jobs 'new' DEDUP 'k'"),
        ("push of two", "QUEUE PUSH jobs BATCH ('new', 'newer')"),
        ("pop", "QUEUE POP jobs COUNT 1"),
        ("read", "QUEUE READ jobs GROUP workers CONSUMER w COUNT 1"),
        ("ack", "QUEUE ACK jobs GROUP workers '{delivered}'"),
        ("move", "QUEUE MOVE FROM jobs TO other LIMIT 3"),
        ("group", "QUEUE GROUP CREATE jobs others"),
        ("settings", "ALTER QUEUE jobs SET MAX_ATTEMPTS 7"),
    ] {
        for point in ["before_wal", "after_wal", "after_projection"] {
            let directory = tempfile::tempdir().expect("temporary directory");
            let path = directory.path().join("primary.rdb");
            let options =
                RedDBOptions::persistent(&path).with_replication(ReplicationConfig::primary());
            let (before, command) = {
                let primary = RedDBRuntime::with_options(options.clone()).expect("primary");
                let run = |sql: &str| {
                    primary
                        .execute_query(sql)
                        .unwrap_or_else(|error| panic!("{sql}: {error}"))
                };
                run("CREATE QUEUE other");
                run("CREATE QUEUE jobs");
                if versioned {
                    run("ALTER TABLE jobs SET VERSIONED = true");
                }
                run("QUEUE GROUP CREATE jobs workers");
                for message in ["one", "two", "three", "four"] {
                    run(&format!("QUEUE PUSH jobs '{message}'"));
                }
                let delivered = run("QUEUE READ jobs GROUP workers CONSUMER w COUNT 1");
                let delivered = delivered.result.records[0]
                    .get("message_id")
                    .and_then(|value| value.as_text())
                    .expect("message id");
                (
                    queue_rows(&primary),
                    command.replace("{delivered}", delivered),
                )
            };
            let status =
                std::process::Command::new(std::env::current_exe().expect("test executable"))
                    .args(["--exact", "statement_crash_child", "--nocapture"])
                    .env("REDDB_STATEMENT_CRASH_PATH", &path)
                    .env("REDDB_STATEMENT_CRASH_SQL", &command)
                    .env("REDDB_STATEMENT_CRASH_POINT", point)
                    .status()
                    .expect("crash child");
            assert_eq!(status.code(), Some(173), "{name}: crash at {point}");
            assert!(
                path.with_extension("running").exists(),
                "{name}, {point}: the process stopped before the command"
            );

            let primary = RedDBRuntime::with_options(options.clone()).expect("recover");
            let replica =
                RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("replica store");
            for record in logical_records(&primary) {
                reddb_server::replication::logical::LogicalChangeApplier::apply_record(
                    replica.db().as_ref(),
                    &record,
                    reddb_server::replication::logical::ApplyMode::Replica,
                )
                .expect("apply");
            }
            let (here, there) = (queue_rows(&primary), queue_rows(&replica));
            if here != there {
                wrong.push(format!(
                    "{name}, {point}: primary {here:?}, replica {there:?}"
                ));
            }
            let kept = here != before;
            if kept != (point != "before_wal") {
                wrong.push(format!(
                    "{name}, {point}: the primary has the change: {kept}"
                ));
            }
            // On both servers, a message is in one of the two queues.
            if name == "move" && here[0].len() + here[1].len() != 4 {
                wrong.push(format!("{name}, {point}: messages {here:?}"));
            }
            if name == "push with a key" {
                primary.execute_query(&command).expect("the same PUSH");
                let messages = queue_rows(&primary)[0].len();
                if messages != 5 {
                    wrong.push(format!("{name}, {point}: {messages} messages, not 5"));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// PUSHes that share one write still see each other.
#[test]
fn pushes_at_the_same_time_respect_their_key_and_the_size_of_the_queue() {
    const CLIENTS: usize = 16;
    for replication in [None, Some(ReplicationConfig::primary())] {
        let directory = tempfile::tempdir().expect("temporary directory");
        let mut options = RedDBOptions::persistent(directory.path().join("queues.rdb"));
        if let Some(replication) = replication {
            options = options.with_replication(replication);
        }
        let runtime = RedDBRuntime::with_options(options).expect("runtime");
        runtime
            .execute_query("CREATE QUEUE jobs")
            .expect("first queue");
        runtime
            .execute_query("CREATE QUEUE small MAX_SIZE 5")
            .expect("second queue");
        let start = std::sync::Barrier::new(CLIENTS);
        let answers: Vec<_> = std::thread::scope(|scope| {
            let clients: Vec<_> = (0..CLIENTS)
                .map(|client| {
                    let (runtime, start) = (&runtime, &start);
                    scope.spawn(move || {
                        set_current_connection_id(7_000 + client as u64);
                        start.wait();
                        let same_key = runtime
                            .execute_query("QUEUE PUSH jobs 'once' DEDUP 'k'")
                            .expect("PUSH with a key");
                        let id = same_key.result.records[0]
                            .get("message_id")
                            .and_then(|value| value.as_text())
                            .expect("message id")
                            .to_string();
                        let fits = runtime
                            .execute_query(&format!("QUEUE PUSH small 'm{client}'"))
                            .is_ok();
                        clear_current_connection_id();
                        (id, fits)
                    })
                })
                .collect();
            clients
                .into_iter()
                .map(|client| client.join().expect("client"))
                .collect()
        });
        assert!(
            answers.iter().all(|(id, _)| *id == answers[0].0),
            "one message for one key: {answers:?}"
        );
        assert_eq!(answers.iter().filter(|(_, fits)| *fits).count(), 5);
        let length = |queue: &str| {
            let store = runtime.db().store();
            store.get_collection(queue).expect("queue").count()
        };
        assert_eq!((length("jobs"), length("small")), (1, 5));
    }
}

#[test]
fn projection_io_failure_retains_ordered_commits_without_reusing_lsns() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let path = directory.path().join("primary.rdb");
    let options = RedDBOptions::persistent(&path).with_replication(ReplicationConfig::primary());
    let primary = RedDBRuntime::with_options(options.clone()).expect("primary");
    primary
        .execute_query("CREATE TABLE durable_rows (id INT)")
        .expect("schema");
    let schema = primary.primary_logical_head_lsn();
    let spool = reddb_server::replication::primary::LogicalWalSpool::path_for(&path);
    close_spool(&primary.primary_replication().expect("primary replication"));
    let saved = directory.path().join("saved.spool");
    std::fs::rename(&spool, &saved).expect("retain original spool");
    std::fs::create_dir(&spool).expect("make spool append fail");
    set_current_connection_id(9020);
    primary.execute_query("BEGIN").expect("begin");
    primary
        .execute_query("INSERT INTO durable_rows (id) VALUES (1)")
        .expect("insert");
    // The records are safe in the log, so this doesn't wait for the files.
    primary.execute_query("COMMIT").expect("stored");
    clear_current_connection_id();
    // The error is counted without a later statement.
    let replication = primary.primary_replication().expect("primary replication");
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    while replication.projection_failures_total() == 0 {
        assert!(std::time::Instant::now() < deadline, "no error is counted");
        std::thread::sleep(std::time::Duration::from_millis(5));
    }
    let insert_error = primary
        .execute_query("INSERT INTO durable_rows (id) VALUES (2)")
        .expect_err("publication failed");
    // B-571: the client learns that the write is stored. The cause, which can
    // name files, stays in the server's log.
    let lsn = schema + 2;
    assert_eq!(
        reddb_server::api::client_facing_message(&insert_error),
        format!("commit_uncertain: the write at lsn {lsn} is stored on this server, but not confirmed for replicas: the replication log could not be written; see the server log; do not simply repeat it"),
    );
    assert_eq!(
        primary
            .execute_query("SELECT * FROM durable_rows")
            .expect("local rows")
            .result
            .records
            .len(),
        2
    );
    std::fs::remove_dir(&spool).expect("remove injected failure");
    std::fs::rename(&saved, &spool).expect("restore original spool");
    // Recovery must also work without a restart. A third commit drains the
    // retained prefix before publishing its own record.
    primary
        .execute_query("INSERT INTO durable_rows (id) VALUES (3)")
        .expect("recover and publish");
    let records = logical_records(&primary);
    assert_eq!(
        records.iter().map(|record| record.lsn).collect::<Vec<_>>(),
        vec![schema + 1, schema + 2, schema + 3]
    );
    let replica = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("replica store");
    replica
        .execute_query("CREATE TABLE durable_rows (id INT)")
        .expect("replica schema");
    let applier = reddb_server::replication::logical::LogicalChangeApplier::new(0);
    for record in &records {
        applier
            .apply(
                replica.db().as_ref(),
                record,
                reddb_server::replication::logical::ApplyMode::Replica,
            )
            .expect("apply ordered commits");
    }
    assert_eq!(
        replica
            .execute_query("SELECT * FROM durable_rows")
            .expect("replica rows")
            .result
            .records
            .len(),
        3
    );
    drop(primary);
    let reopened = RedDBRuntime::with_options(options).expect("reopen");
    assert_eq!(logical_records(&reopened).len(), 3);
}

#[test]
fn queue_messages_are_delivered_and_acknowledged_while_projection_fails() {
    use reddb_server::replication::cdc::ChangeOperation;
    let directory = tempfile::tempdir().expect("temporary directory");
    let path = directory.path().join("primary.rdb");
    let primary = RedDBRuntime::with_options(
        RedDBOptions::persistent(&path).with_replication(ReplicationConfig::primary()),
    )
    .expect("primary");
    let run = |sql: &str| {
        primary
            .execute_query(sql)
            .unwrap_or_else(|error| panic!("{sql}: {error}"))
    };
    let read = "QUEUE READ jobs GROUP workers CONSUMER w COUNT 2";
    run("CREATE QUEUE jobs WORK MAX_ATTEMPTS 1");
    run("QUEUE GROUP CREATE jobs workers");
    run("QUEUE PUSH jobs BATCH ('one', 'two', 'three')");
    let before = primary.primary_logical_head_lsn();
    let spool = reddb_server::replication::primary::LogicalWalSpool::path_for(&path);
    close_spool(&primary.primary_replication().expect("primary replication"));
    let saved = directory.path().join("saved.spool");
    std::fs::rename(&spool, &saved).expect("retain original spool");
    std::fs::create_dir(&spool).expect("make spool append fail");

    // The delivery counts as an attempt, so the consumer must get the messages.
    let delivered = run(read).result.records;
    assert_eq!(delivered.len(), 2);
    let mut acknowledged = Vec::new();
    for record in &delivered {
        let id = record
            .get("message_id")
            .and_then(|value| value.as_text())
            .expect("message id");
        run(&format!("QUEUE ACK jobs GROUP workers '{id}'"));
        acknowledged.push(id.parse::<u64>().expect("numeric message id"));
    }
    // The files are written after the answer, so a later statement gets the
    // error, not always the next one.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    let mut pushed = 0;
    let push_error = loop {
        pushed += 3;
        match primary.execute_query("QUEUE PUSH jobs BATCH ('four', 'five', 'six')") {
            Err(error) => break error,
            Ok(_) => assert!(std::time::Instant::now() < deadline, "publication fails"),
        }
        std::thread::sleep(std::time::Duration::from_millis(5));
    };
    assert!(matches!(
        push_error,
        reddb_server::RedDBError::CommitUncertain { .. }
    ));

    std::fs::remove_dir(&spool).expect("remove injected failure");
    std::fs::rename(&saved, &spool).expect("restore original spool");
    run("QUEUE PUSH jobs 'seven'");
    let records: Vec<_> = logical_records(&primary)
        .into_iter()
        .filter(|record| record.lsn > before && record.collection == "jobs")
        .collect();
    let ids = |operation| {
        records
            .iter()
            .filter(|record| record.operation == operation)
            .map(|record| record.entity_id)
            .collect::<Vec<_>>()
    };
    assert_eq!(ids(ChangeOperation::Delete), acknowledged);
    assert_eq!(ids(ChangeOperation::Insert).len(), pushed + 1);
}

#[test]
fn transaction_batch_is_one_record_and_cdc_cursor_survives_reopen() {
    let directory = tempfile::tempdir().expect("temporary directory should be created");
    let options = RedDBOptions::persistent(directory.path().join("primary.rdb"))
        .with_replication(ReplicationConfig::primary());
    let primary = RedDBRuntime::with_options(options.clone()).expect("primary runtime should open");
    primary
        .execute_query("CREATE TABLE batched (id INT)")
        .expect("batched table should be created");
    set_current_connection_id(9030);
    primary
        .execute_query("BEGIN")
        .expect("transaction should begin");
    primary
        .execute_query("INSERT INTO batched (id) VALUES (1), (2), (3)")
        .expect("batched insert should succeed");
    primary
        .execute_query("COMMIT")
        .expect("insert transaction should commit");
    clear_current_connection_id();
    let records = logical_records(&primary);
    assert_eq!(records.len(), 1);
    assert_eq!(
        records[0].operation,
        reddb_server::replication::cdc::ChangeOperation::Transaction
    );
    set_current_connection_id(9030);
    primary
        .execute_query("BEGIN")
        .expect("transaction should begin");
    primary
        .execute_query("DELETE FROM batched")
        .expect("batched delete should succeed");
    primary
        .execute_query("COMMIT")
        .expect("delete transaction should commit");
    clear_current_connection_id();
    let before = primary.cdc_current_lsn();
    assert!(before >= 6);
    drop(primary);
    let reopened = RedDBRuntime::with_options(options).expect("primary runtime should reopen");
    reopened
        .execute_query("INSERT INTO batched (id) VALUES (4)")
        .expect("post-reopen insert should succeed");
    assert!(reopened.cdc_current_lsn() > before);
    assert_eq!(logical_records(&reopened).len(), 3);
}

#[test]
fn oversized_transaction_cannot_commit_a_partial_source_or_projection() {
    let directory = tempfile::tempdir().expect("temporary directory should be created");
    let options = RedDBOptions::persistent(directory.path().join("primary.rdb"))
        .with_replication(ReplicationConfig::primary());
    let primary = RedDBRuntime::with_options(options.clone()).expect("primary runtime should open");
    primary
        .execute_query("CREATE TABLE bounded (id INT, payload BLOB)")
        .expect("bounded table should be created");
    set_current_connection_id(9040);
    primary
        .execute_query("BEGIN")
        .expect("transaction should begin");
    // Incompressible bytes exercise the encoded-record limit (MAX_PENDING_BYTES = 4 MiB),
    // not the value compressor's best case for a repeated string. With M-07 Part 6A `RCB1`
    // compact binary encoding (zero 2x hex expansion), 5 MiB raw exceeds the 4 MiB ceiling.
    let mut seed = 1u64;
    let bytes = (0..5 * 1024 * 1024)
        .map(|_| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed as u8
        })
        .collect();
    let payload = reddb_types::Value::Blob(bytes);
    let error = primary
        .execute_query_with_params(
            "INSERT INTO bounded (id, payload) VALUES (1, $1)",
            &[payload],
        )
        .unwrap_err();
    assert!(
        error.to_string().contains("replication buffer limit"),
        "{error}"
    );
    assert!(primary.execute_query("COMMIT").is_err());
    clear_current_connection_id();
    assert!(primary
        .execute_query("SELECT id FROM bounded")
        .expect("bounded table should remain queryable")
        .result
        .records
        .is_empty());
    assert!(logical_records(&primary).is_empty());
    drop(primary);
    let reopened = RedDBRuntime::with_options(options).expect("primary runtime should reopen");
    assert!(reopened
        .execute_query("SELECT id FROM bounded")
        .expect("bounded table should remain queryable after reopen")
        .result
        .records
        .is_empty());
    assert!(logical_records(&reopened).is_empty());
}

#[test]
fn autocommit_multi_row_insert_publishes_batched_outbox_and_retires_prior_frontier() {
    let directory = tempfile::tempdir().expect("temporary directory should be created");
    let options = RedDBOptions::persistent(directory.path().join("primary_batch.rdb"))
        .with_replication(ReplicationConfig::primary());
    let primary = RedDBRuntime::with_options(options.clone()).expect("primary runtime should open");
    primary
        .execute_query("CREATE TABLE bulk_items (id INT, note TEXT)")
        .expect("table should be created");
    let schema = primary.primary_logical_head_lsn();

    let values = (1..=50)
        .map(|i| format!("({i}, 'row-{i}')"))
        .collect::<Vec<_>>()
        .join(", ");
    primary
        .execute_query(&format!(
            "INSERT INTO bulk_items (id, note) VALUES {values}"
        ))
        .expect("50-row autocommit insert should succeed");

    // Advance durable projection frontier (automatic syncs are amortized every
    // 256 records) so the follow-up insert can safely retire the 50-row outbox
    // atomically in its replacement WAL batch.
    primary
        .primary_replication()
        .expect("primary replication")
        .sync_durable_projections()
        .expect("sync durable projections");

    // Follow with a single-row autocommit insert and verify outbox stays at 1 retained frontier row.
    primary
        .execute_query("INSERT INTO bulk_items (id, note) VALUES (51, 'row-51')")
        .expect("single-row follow-up insert should succeed");

    let mut outbox_rows = 0usize;
    if let Some(manager) = primary.db().store().get_collection("red.storage.metadata") {
        let _ = manager.try_for_each_entity(
            usize::MAX,
            &mut |entity: &reddb_server::storage::UnifiedEntity| {
                if let reddb_server::storage::EntityData::Row(row) = &entity.data {
                    if row.get_field("key").and_then(|v| v.as_text())
                        == Some("replication.transaction_outbox")
                    {
                        outbox_rows += 1;
                    }
                }
                true
            },
        );
    }
    assert_eq!(
        outbox_rows, 1,
        "already-published outbox rows must be retired atomically in the replacement WAL batch"
    );

    let records = logical_records(&primary);
    let lsns: Vec<u64> = records.iter().map(|r| r.lsn).collect();
    assert_eq!(lsns, (schema + 1..=schema + 51).collect::<Vec<_>>());

    // Reopen must preserve all 51 DML records and continue allocating without a gap.
    drop(primary);
    let reopened = RedDBRuntime::with_options(options).expect("reopen primary");
    // A start adds the definition of the vault, which `logical_records` leaves out.
    let started = reopened.primary_logical_head_lsn();
    assert!(started <= schema + 52);
    reopened
        .execute_query("INSERT INTO bulk_items (id, note) VALUES (52, 'row-52')")
        .expect("post-reopen insert should succeed");
    let after_reopen = logical_records(&reopened);
    assert_eq!(after_reopen.len(), 52);
    assert_eq!(after_reopen.last().map(|r| r.lsn), Some(started + 1));
}

#[test]
fn outbox_backed_projection_amortizes_syncs_and_recovers_cleanly() {
    let directory = tempfile::tempdir().expect("temporary directory should be created");
    let options = RedDBOptions::persistent(directory.path().join("primary_proj.rdb"))
        .with_replication(ReplicationConfig::primary());
    let primary = RedDBRuntime::with_options(options.clone()).expect("primary runtime should open");
    primary
        .execute_query("CREATE TABLE proj_items (id INT, note TEXT)")
        .expect("table should be created");

    for i in 1..=20 {
        primary
            .execute_query(&format!(
                "INSERT INTO proj_items (id, note) VALUES ({i}, 'row-{i}')"
            ))
            .expect("single-row insert should succeed");
    }

    let repl = primary.primary_replication().expect("primary replication");
    let (current_lsn, durable_lsn, syncs_total, _) = repl.projection_stats();
    assert!(
        current_lsn >= 20,
        "expected at least 20 logical records, got {current_lsn}"
    );
    assert!(
        syncs_total <= 2,
        "expected amortized projection syncs <= 2 for 20 single-row commits, got {syncs_total}"
    );
    assert!(
        durable_lsn <= current_lsn,
        "durable_projection_lsn ({durable_lsn}) must never exceed current_lsn ({current_lsn})"
    );

    // Explicit flush must advance durable_projection_lsn to current_lsn.
    primary.flush().expect("flush should sync projections");
    let (after_cur, after_dur, _, records_total) = repl.projection_stats();
    assert_eq!(after_dur, after_cur);
    // Counted when a worker has written them, a moment after each INSERT.
    assert!(
        records_total >= 20,
        "expected projection_records_total >= 20, got {records_total}"
    );

    // Clean drop + reopen must preserve every record in both WAL segment and spool.
    drop(primary);
    let reopened = RedDBRuntime::with_options(options).expect("reopen primary");
    assert_eq!(logical_records(&reopened).len(), 20);
    let plan = reopened.primary_replica_file_plan().expect("file plan");
    let seg = reddb_file::PrimaryReplicaWalSegment::read_from_path(plan.wal_segment_path(1))
        .expect("segment should be readable after reopen");
    assert!(
        seg.records.len() >= 20,
        "expected >= 20 WAL segment records after reopen, got {}",
        seg.records.len()
    );
}

#[test]
fn async_projection_worker_io_failure_latches_and_recovers_in_order() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let path = directory.path().join("primary_async_err.rdb");
    let options = RedDBOptions::persistent(&path).with_replication(ReplicationConfig::primary());
    let primary = RedDBRuntime::with_options(options.clone()).expect("primary");
    primary
        .execute_query("CREATE TABLE async_rows (id INT)")
        .expect("schema");
    let schema = primary.primary_logical_head_lsn();
    let repl = primary.primary_replication().expect("primary replication");
    // Simulate a live StreamWalBidi subscriber so PrimaryProjectionWorker runs
    // on the asynchronous background offload path.
    let _stream_guard = repl.register_active_wal_stream();
    let spool = reddb_server::replication::primary::LogicalWalSpool::path_for(&path);
    close_spool(&repl);
    let saved = directory.path().join("saved.spool");
    std::fs::rename(&spool, &saved).expect("retain original spool");
    std::fs::create_dir(&spool).expect("make spool append fail");

    // Enqueue an async projection write whose background disk write will fail.
    let _ = primary.execute_query("INSERT INTO async_rows (id) VALUES (1)");
    // Draining projections MUST surface the latched background I/O error and
    // leave reconciliation armed rather than silently dropping the record.
    let sync_err = repl
        .sync_durable_projections()
        .expect_err("background projection I/O failure must surface");
    assert!(!sync_err.to_string().is_empty());

    // Restore the spool and commit a second row: recovery must replay row 1
    // from the durable `.rdb` outbox before publishing row 2 with zero gaps.
    std::fs::remove_dir(&spool).expect("remove injected failure");
    std::fs::rename(&saved, &spool).expect("restore original spool");
    primary
        .execute_query("INSERT INTO async_rows (id) VALUES (2)")
        .expect("recovery commit should succeed");
    repl.sync_durable_projections()
        .expect("projections should sync cleanly after recovery");
    let records = logical_records(&primary);
    assert_eq!(
        records.iter().map(|record| record.lsn).collect::<Vec<_>>(),
        vec![schema + 1, schema + 2],
        "failed async projection must be replayed in exact LSN order on recovery"
    );
}

#[test]
fn b48_primary_kv_fused_outbox_survives_reopen_in_grouped_and_strict_modes() {
    use reddb_server::api::DurabilityMode;
    use reddb_server::replication::cdc::ChangeOperation;
    use reddb_server::storage::profile::StorageDeployPreset;
    use reddb_types::Value;

    let directory = tempfile::tempdir().expect("tempdir");
    let path = directory.path().join("b48_primary_kv.rdb");
    let options = RedDBOptions::persistent(&path)
        .with_storage_profile(StorageDeployPreset::PrimaryReplicaProductionHa.selection())
        .expect("ha profile")
        .with_durability_mode(DurabilityMode::WalDurableGrouped)
        .with_replication(ReplicationConfig::primary());
    let primary = RedDBRuntime::with_options(options.clone()).expect("open primary");

    primary
        .execute_query("CREATE KV kv_b48")
        .expect("create kv catalog");

    // Seed 10 keys with TTL metadata, then overwrite them 30 times, plus INCR & CAS.
    for i in 0..10usize {
        primary
            .execute_query(&format!("KV PUT kv_b48.k{i} = 'seed-{i}' EXPIRE 600s"))
            .expect("seed kv");
    }
    for round in 1..=30usize {
        let i = round % 10;
        primary
            .execute_query(&format!("KV PUT kv_b48.k{i} = 'val-{round}'"))
            .expect("overwrite kv");
    }
    for _ in 0..10usize {
        primary
            .execute_query("KV INCR kv_b48.hits")
            .expect("kv incr");
    }
    primary
        .execute_query("KV PUT kv_b48.guard = 'keep-me' EXPIRE 600s")
        .expect("seed guard");
    primary
        .execute_query("KV CAS kv_b48.guard EXPECT 'keep-me' SET 'swapped'")
        .expect("kv cas");

    // Verify Strict mode also fuses cleanly on WAL-backed stores without
    // losing data across restart.
    primary
        .execute_query("SET CONFIG durability.mode = 'strict'")
        .expect("set strict");
    primary
        .execute_query("KV PUT kv_b48.guard = 'strict-ok'")
        .expect("strict overwrite");
    assert_eq!(
        primary
            .execute_query("KV GET kv_b48.guard")
            .expect("read strict guard")
            .result
            .records[0]
            .get("value"),
        Some(&Value::text("strict-ok"))
    );

    // Outbox rows must be retired atomically rather than accumulating per KV op.
    let mut outbox_rows = 0usize;
    if let Some(manager) = primary.db().store().get_collection("red.config") {
        let _ = manager.try_for_each_entity(
            usize::MAX,
            &mut |entity: &reddb_server::storage::UnifiedEntity| {
                if let reddb_server::storage::EntityData::Row(row) = &entity.data {
                    if row.get_field("key").and_then(|v| v.as_text())
                        == Some("replication.transaction_outbox")
                    {
                        outbox_rows += 1;
                    }
                }
                true
            },
        );
    }
    assert!(
        outbox_rows <= 2,
        "already-published KV outbox rows must be retired atomically, found {outbox_rows}"
    );

    // Verify logical WAL records decode cleanly including compact inner
    // Transaction members for overwrites.
    primary.flush().expect("flush projections");
    let records = logical_records(&primary);
    let tx_count = records
        .iter()
        .filter(|r| {
            r.operation == ChangeOperation::Transaction
                && r.metadata.is_none()
                && r.refresh_records.as_ref().is_some_and(|inner| {
                    inner.len() == 2
                        && inner.iter().all(|b| {
                            reddb_server::replication::cdc::ChangeRecord::decode(b).is_ok()
                        })
                })
        })
        .count();
    assert!(
        tx_count >= 40,
        "expected >= 40 compact KV replacement Transaction records, got {tx_count}"
    );

    // Reopen Primary from disk and confirm all values & logical LSN continuity survive.
    let head_before_drop = primary.primary_logical_head_lsn();
    drop(primary);
    let reopened = RedDBRuntime::with_options(options).expect("reopen primary");
    assert_eq!(
        reopened
            .execute_query("KV GET kv_b48.guard")
            .expect("guard after reopen")
            .result
            .records[0]
            .get("value"),
        Some(&Value::text("strict-ok"))
    );
    assert_eq!(
        reopened
            .execute_query("KV GET kv_b48.k0")
            .expect("k0 after reopen")
            .result
            .records[0]
            .get("value"),
        Some(&Value::text("val-30"))
    );
    assert_eq!(
        reopened
            .execute_query("KV GET kv_b48.hits")
            .expect("hits after reopen")
            .result
            .records[0]
            .get("value"),
        Some(&Value::Integer(10))
    );
    reopened
        .execute_query("KV PUT kv_b48.after = 'reopened'")
        .expect("post-reopen kv put");
    assert!(reopened.primary_logical_head_lsn() > head_before_drop);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn b86b_1p1r_fanout_durable_and_volatile_group_create_ack_holes_seek_and_reopen() {
    use reddb_server::auth::{AuthConfig, AuthStore};
    use reddb_server::grpc::RedDBGrpcServer;
    use reddb_server::storage::profile::StorageDeployPreset;
    use reddb_server::GrpcServerOptions;
    use std::net::TcpListener;
    use std::sync::Arc;
    use std::time::Duration;

    async fn spawn_grpc(runtime: RedDBRuntime) -> (String, tokio::task::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind test primary");
        let port = listener.local_addr().expect("bound primary addr").port();
        let auth = Arc::new(AuthStore::new(AuthConfig {
            enabled: false,
            ..AuthConfig::default()
        }));
        let server = RedDBGrpcServer::with_options(
            runtime,
            GrpcServerOptions {
                bind_addr: format!("127.0.0.1:{port}"),
                tls: None,
            },
            auth,
        );
        let handle = tokio::spawn(async move {
            let _ = server.serve_on(listener).await;
        });
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while tokio::time::Instant::now() < deadline {
            if tokio::net::TcpStream::connect(("127.0.0.1", port))
                .await
                .is_ok()
            {
                return (format!("http://127.0.0.1:{port}"), handle);
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
        panic!("gRPC server did not listen on port {port}");
    }

    async fn wait_replica_lsn(replica: &RedDBRuntime, target_lsn: u64, label: &str) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        loop {
            let applied = match replica
                .db()
                .store()
                .get_config("replication.last_applied_lsn")
            {
                Some(reddb_types::Value::UnsignedInteger(v)) => v,
                Some(reddb_types::Value::Integer(v)) if v >= 0 => v as u64,
                _ => 0,
            };
            if applied >= target_lsn {
                return;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "{label}: replica last_applied_lsn={applied} never reached target_lsn={target_lsn} (health={:?})",
                replica.replica_apply_health()
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    fn extract_payloads(res: &reddb_server::RuntimeQueryResult) -> Vec<String> {
        res.result
            .records
            .iter()
            .filter_map(|r| {
                r.get("payload")
                    .and_then(|v| v.as_text())
                    .map(str::to_string)
            })
            .collect()
    }

    fn copy_dir_all(src: &std::path::Path, dst: &std::path::Path) {
        std::fs::create_dir_all(dst).expect("create verify dir");
        for entry in std::fs::read_dir(src).expect("read dir") {
            let entry = entry.expect("dir entry");
            let ty = entry.file_type().expect("file type");
            let target = dst.join(entry.file_name());
            if ty.is_dir() {
                copy_dir_all(&entry.path(), &target);
            } else {
                std::fs::copy(entry.path(), target).expect("copy file");
            }
        }
    }

    // Cover BOTH groups created after follower connects AND pre-seeded groups
    // created before follower connects, across BOTH DURABLE and VOLATILE FANOUT.
    for (lease_mode, is_volatile, preseed_groups) in [
        ("DURABLE", false, false),
        ("VOLATILE", true, false),
        ("VOLATILE", true, true),
    ] {
        let directory = tempfile::tempdir().expect("tempdir");
        let primary_dir = directory.path().join("primary");
        let replica_dir = directory.path().join("replica");
        std::fs::create_dir_all(&primary_dir).expect("create primary dir");
        std::fs::create_dir_all(&replica_dir).expect("create replica dir");
        let primary_path = primary_dir.join("primary.rdb");
        let replica_path = replica_dir.join("replica.rdb");

        let primary_opts = RedDBOptions::persistent(&primary_path)
            .with_storage_profile(StorageDeployPreset::PrimaryReplicaSmall.selection())
            .expect("primary profile")
            .with_replication(ReplicationConfig::primary().with_term(1));
        let replica_base_opts = RedDBOptions::persistent(&replica_path)
            .with_storage_profile(StorageDeployPreset::PrimaryReplicaSmall.selection())
            .expect("replica profile");

        let primary = tokio::task::spawn_blocking(move || {
            RedDBRuntime::with_options(primary_opts).expect("open primary")
        })
        .await
        .expect("join open primary");

        let (endpoint, service) = spawn_grpc(primary.clone()).await;
        let mut replica_cfg = ReplicationConfig::replica(endpoint).with_term(1);
        replica_cfg.poll_interval_ms = 20;
        let replica_opts = replica_base_opts.clone().with_replication(replica_cfg);

        // Seed beacon table + FANOUT queue before follower connects.
        let p_seed = primary.clone();
        let seed_lsn = tokio::task::spawn_blocking(move || {
            p_seed
                .execute_query("CREATE TABLE beacon (id INT PRIMARY KEY)")
                .expect("create beacon");
            p_seed
                .execute_query(&format!(
                    "CREATE QUEUE events FANOUT LEASE_DURABILITY {lease_mode}"
                ))
                .expect("create fanout queue");
            if preseed_groups {
                p_seed
                    .execute_query("QUEUE GROUP CREATE events grp")
                    .expect("preseed grp");
                p_seed
                    .execute_query("QUEUE GROUP CREATE events untouched")
                    .expect("preseed untouched");
            }
            p_seed
                .execute_query("INSERT INTO beacon (id) VALUES (1)")
                .expect("seed beacon");
            p_seed.primary_logical_head_lsn()
        })
        .await
        .expect("join seed");

        let replica = tokio::task::spawn_blocking(move || {
            RedDBRuntime::with_options(replica_opts).expect("open replica")
        })
        .await
        .expect("join open replica");
        wait_replica_lsn(&replica, seed_lsn, &format!("{lease_mode}:seed")).await;

        // 1. GROUP CREATE for both `grp` and `untouched` must advance logical head & reach replica.
        let p_ops = primary.clone();
        let (mid_p0, mid_p1, after_ack_lsn) = tokio::task::spawn_blocking(move || {
            if !preseed_groups {
                let lsn_before_groups = p_ops.primary_logical_head_lsn();
                p_ops
                    .execute_query("QUEUE GROUP CREATE events grp")
                    .expect("create grp");
                let lsn_after_grp = p_ops.primary_logical_head_lsn();
                assert!(
                    lsn_after_grp > lsn_before_groups,
                    "{lease_mode}: GROUP CREATE grp must advance primary logical head"
                );
                p_ops
                    .execute_query("QUEUE GROUP CREATE events untouched")
                    .expect("create untouched");
                let lsn_after_untouched = p_ops.primary_logical_head_lsn();
                assert!(
                    lsn_after_untouched > lsn_after_grp,
                    "{lease_mode}: GROUP CREATE untouched must advance primary logical head"
                );
            }

            for payload in ["p0", "p1", "p2", "p3"] {
                p_ops
                    .execute_query(&format!("QUEUE PUSH events '{payload}'"))
                    .expect("push msg");
            }

            let lsn_before_read = p_ops.primary_logical_head_lsn();
            let read_res = p_ops
                .execute_query("QUEUE READ events GROUP grp CONSUMER alice COUNT 2")
                .expect("read p0,p1");
            assert_eq!(extract_payloads(&read_res), vec!["p0", "p1"]);
            let lsn_after_read = p_ops.primary_logical_head_lsn();
            if is_volatile {
                assert_eq!(
                    lsn_after_read, lsn_before_read,
                    "VOLATILE FANOUT READ must remain RAM-only and not emit red.queue.meta WAL"
                );
            } else {
                assert!(
                    lsn_after_read > lsn_before_read,
                    "DURABLE FANOUT READ must replicate queue_pending_lc to primary outbox"
                );
            }

            let mid_p0 = read_res.result.records[0]
                .get("message_id")
                .and_then(|v| v.as_text())
                .expect("p0 id")
                .to_string();
            let mid_p1 = read_res.result.records[1]
                .get("message_id")
                .and_then(|v| v.as_text())
                .expect("p1 id")
                .to_string();

            // Out-of-order hole: ACK ONLY `p1` (leaving `p0` unacked!).
            let lsn_before_ack = p_ops.primary_logical_head_lsn();
            p_ops
                .execute_query(&format!("QUEUE ACK events GROUP grp '{mid_p1}'"))
                .expect("ack p1 out-of-order");
            let lsn_after_ack = p_ops.primary_logical_head_lsn();
            assert!(
                lsn_after_ack > lsn_before_ack,
                "{lease_mode}: FANOUT out-of-order ACK must advance primary logical head"
            );

            // Witness write to confirm full barrier.
            p_ops
                .execute_query("INSERT INTO beacon (id) VALUES (2)")
                .expect("witness write");
            (mid_p0, mid_p1, p_ops.primary_logical_head_lsn())
        })
        .await
        .expect("join primary ops");

        wait_replica_lsn(&replica, after_ack_lsn, &format!("{lease_mode}:after_ack")).await;

        // Live follower MUST know BOTH groups (zero NotFound!) and match pending count.
        let r_check = replica.clone();
        let mid_p0_chk = mid_p0.clone();
        let mid_p1_chk = mid_p1.clone();
        tokio::task::spawn_blocking(move || {
            let pending_grp = r_check
                .execute_query("QUEUE PENDING events GROUP grp")
                .expect("replica must know group 'grp' without NotFound");
            let pending_untouched = r_check
                .execute_query("QUEUE PENDING events GROUP untouched")
                .expect("replica must know group 'untouched' without NotFound");
            assert!(pending_untouched.result.records.is_empty());
            if !is_volatile {
                let pending_ids: Vec<String> = pending_grp
                    .result
                    .records
                    .iter()
                    .filter_map(|r| {
                        r.get("message_id")
                            .and_then(|v| v.as_text())
                            .map(str::to_string)
                    })
                    .collect();
                assert_eq!(
                    pending_ids,
                    vec![mid_p0_chk],
                    "DURABLE replica must have only p0 pending after p1 ACK (not {mid_p1_chk})"
                );
            }
            r_check.flush().expect("checkpoint replica");
        })
        .await
        .expect("join replica live check");

        let p_flush = primary.clone();
        tokio::task::spawn_blocking(move || {
            p_flush.flush().expect("checkpoint primary");
        })
        .await
        .expect("join primary flush");

        // Clean shutdown + independent cold reopen of BOTH .rdb files on isolated
        // copies (so destructive DURABLE `QUEUE READ` verification never mutates
        // the live 1P+1R files before Phase 2).
        service.abort();
        drop(replica);
        drop(primary);

        let verify_p1_primary = directory.path().join("verify_p1_primary");
        let verify_p1_replica = directory.path().join("verify_p1_replica");
        copy_dir_all(&primary_dir, &verify_p1_primary);
        copy_dir_all(&replica_dir, &verify_p1_replica);
        let p_path = verify_p1_primary.join("primary.rdb");
        let r_path = verify_p1_replica.join("replica.rdb");
        let expected_grp: Vec<&str> = if is_volatile {
            vec!["p0", "p2", "p3"]
        } else {
            vec!["p2", "p3"]
        };
        let expected_grp_owned: Vec<String> =
            expected_grp.into_iter().map(str::to_string).collect();
        tokio::task::spawn_blocking(move || {
            for (role, path) in [("primary", &p_path), ("replica", &r_path)] {
                let reopened = RedDBRuntime::with_options(
                    RedDBOptions::persistent(path)
                        .with_storage_profile(StorageDeployPreset::PrimaryReplicaSmall.selection())
                        .expect("reopen profile"),
                )
                .expect("cold reopen");
                let grp_read = reopened
                    .execute_query("QUEUE READ events GROUP grp CONSUMER verifier COUNT 10")
                    .unwrap_or_else(|e| panic!("{lease_mode} {role} cold grp read failed: {e}"));
                assert_eq!(
                    extract_payloads(&grp_read),
                    expected_grp_owned,
                    "{lease_mode} {role} cold reopen grp payloads mismatch"
                );
                let untouched_read = reopened
                    .execute_query("QUEUE READ events GROUP untouched CONSUMER verifier COUNT 10")
                    .unwrap_or_else(|e| {
                        panic!("{lease_mode} {role} cold untouched read failed: {e}")
                    });
                assert_eq!(
                    extract_payloads(&untouched_read),
                    vec!["p0", "p1", "p2", "p3"],
                    "{lease_mode} {role} cold reopen untouched group must stay independent"
                );
            }
        })
        .await
        .expect("join cold reopen parity check");

        // Phase 2: Reopen as 1P+1R again, close the hole (ACK p0) + GROUP SEEK TO EARLIEST,
        // and verify replica stays 100% in parity after a second cold reopen.
        let p_path2 = primary_path.clone();
        let r_path2 = replica_path.clone();
        let primary2 = tokio::task::spawn_blocking(move || {
            RedDBRuntime::with_options(
                RedDBOptions::persistent(&p_path2)
                    .with_storage_profile(StorageDeployPreset::PrimaryReplicaSmall.selection())
                    .expect("primary2 profile")
                    .with_replication(ReplicationConfig::primary().with_term(1)),
            )
            .expect("reopen primary2")
        })
        .await
        .expect("join primary2");
        let (endpoint2, svc2) = spawn_grpc(primary2.clone()).await;
        let mut replica2_cfg = ReplicationConfig::replica(endpoint2).with_term(1);
        replica2_cfg.poll_interval_ms = 20;
        let replica2 = tokio::task::spawn_blocking(move || {
            RedDBRuntime::with_options(
                RedDBOptions::persistent(&r_path2)
                    .with_storage_profile(StorageDeployPreset::PrimaryReplicaSmall.selection())
                    .expect("replica2 profile")
                    .with_replication(replica2_cfg),
            )
            .expect("reopen replica2")
        })
        .await
        .expect("join replica2");

        let p2_ops = primary2.clone();
        let mid_p0_close = mid_p0.clone();
        let seek_lsn = tokio::task::spawn_blocking(move || {
            // Close the out-of-order hole (`ACK p0`) before seeking to earliest.
            if is_volatile {
                let rr = p2_ops
                    .execute_query("QUEUE READ events GROUP grp CONSUMER alice2 COUNT 1")
                    .expect("re-read p0");
                assert_eq!(extract_payloads(&rr), vec!["p0"]);
            }
            let before_close = p2_ops.primary_logical_head_lsn();
            p2_ops
                .execute_query(&format!("QUEUE ACK events GROUP grp '{mid_p0_close}'"))
                .expect("ack p0 to close hole");
            assert!(
                p2_ops.primary_logical_head_lsn() > before_close,
                "{lease_mode}: closing out-of-order hole must advance primary logical head"
            );

            let before_seek = p2_ops.primary_logical_head_lsn();
            p2_ops
                .execute_query("QUEUE GROUP SEEK events grp TO EARLIEST")
                .expect("seek grp to earliest");
            let after_seek = p2_ops.primary_logical_head_lsn();
            assert!(
                after_seek > before_seek,
                "{lease_mode}: GROUP SEEK must advance primary logical head"
            );
            p2_ops
                .execute_query("INSERT INTO beacon (id) VALUES (3)")
                .expect("witness 3");
            p2_ops.flush().expect("flush p2");
            p2_ops.primary_logical_head_lsn()
        })
        .await
        .expect("join p2 seek");

        wait_replica_lsn(&replica2, seek_lsn, &format!("{lease_mode}:after_seek")).await;
        let r2_flush = replica2.clone();
        tokio::task::spawn_blocking(move || {
            r2_flush.flush().expect("flush r2");
        })
        .await
        .expect("join r2 flush");

        svc2.abort();
        drop(replica2);
        drop(primary2);

        let p_path3 = primary_path.clone();
        let r_path3 = replica_path.clone();
        tokio::task::spawn_blocking(move || {
            for (role, path) in [("primary", &p_path3), ("replica", &r_path3)] {
                let reopened = RedDBRuntime::with_options(
                    RedDBOptions::persistent(path)
                        .with_storage_profile(StorageDeployPreset::PrimaryReplicaSmall.selection())
                        .expect("reopen profile 3"),
                )
                .expect("cold reopen 3");
                let grp_read = reopened
                    .execute_query("QUEUE READ events GROUP grp CONSUMER verifier2 COUNT 10")
                    .expect("post-seek grp read");
                assert_eq!(
                    extract_payloads(&grp_read),
                    vec!["p0", "p1", "p2", "p3"],
                    "{lease_mode} {role} post-seek cold reopen must deliver all 4 messages"
                );
            }
        })
        .await
        .expect("join post-seek cold reopen");
    }
}

/// Bytes that do not compress, so a value keeps its size in the record.
fn incompressible(bytes: usize, mut seed: u64) -> reddb_types::Value {
    reddb_types::Value::Blob(
        (0..bytes)
            .map(|_| {
                seed ^= seed << 13;
                seed ^= seed >> 7;
                seed ^= seed << 17;
                seed as u8
            })
            .collect(),
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_large_row_reaches_the_replica_and_one_that_cannot_be_sent_is_refused() {
    use reddb_server::auth::{AuthConfig, AuthStore};
    use reddb_server::{GrpcServerOptions, RedDBGrpcServer};
    use reddb_types::Value;
    use std::time::Duration;

    let directory = tempfile::tempdir().expect("temporary directory");
    for name in ["primary", "replica"] {
        std::fs::create_dir(directory.path().join(name)).expect("data directory");
    }
    let primary = RedDBRuntime::with_options(
        RedDBOptions::persistent(directory.path().join("primary/primary.rdb"))
            .with_replication(ReplicationConfig::primary()),
    )
    .expect("open primary");
    primary
        .execute_query("CREATE TABLE files (id INT PRIMARY KEY, body BLOB)")
        .expect("create table");

    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind primary");
    let address = listener.local_addr().expect("primary address").to_string();
    let server = RedDBGrpcServer::with_options(
        primary.clone(),
        GrpcServerOptions {
            bind_addr: address.clone(),
            tls: None,
        },
        std::sync::Arc::new(AuthStore::new(AuthConfig {
            enabled: false,
            ..AuthConfig::default()
        })),
    );
    let service = tokio::spawn(async move {
        let _ = server.serve_on(listener).await;
    });
    let mut config = ReplicationConfig::replica(format!("http://{address}"));
    config.poll_interval_ms = 20;
    let replica = tokio::task::spawn_blocking({
        let path = directory.path().join("replica/replica.rdb");
        move || {
            RedDBRuntime::with_options(RedDBOptions::persistent(path).with_replication(config))
                .expect("open replica")
        }
    })
    .await
    .expect("join replica start");

    let write = |sql: &'static str, body: Value| {
        let primary = primary.clone();
        tokio::task::spawn_blocking(move || primary.execute_query_with_params(sql, &[body]))
    };
    // Larger than one replication batch (1 MiB), smaller than a gRPC message.
    let large = incompressible(3 * 1024 * 1024, 1);
    write("INSERT INTO files (id, body) VALUES (1, $1)", large.clone())
        .await
        .expect("join insert")
        .expect("insert a large row");
    write(
        "INSERT INTO files (id, body) VALUES (2, $1)",
        incompressible(8, 2),
    )
    .await
    .expect("join insert")
    .expect("insert a small row after it");

    // Larger than a gRPC message: refused, and nothing changes.
    for sql in [
        "INSERT INTO files (id, body) VALUES (3, $1)",
        "UPDATE files SET body = $1 WHERE id = 2",
        "UPDATE files SET body = $1 WHERE id >= 1",
    ] {
        let error = write(sql, incompressible(32 * 1024 * 1024, 3))
            .await
            .expect("join refused write")
            .expect_err(sql);
        assert!(
            error.to_string().contains("REDDB_GRPC_MAX_MESSAGE_BYTES"),
            "{sql}: {error}"
        );
    }
    write(
        "INSERT INTO files (id, body) VALUES (4, $1)",
        incompressible(8, 4),
    )
    .await
    .expect("join insert")
    .expect("insert after the refused writes");

    let expected = vec![
        (1, large),
        (2, incompressible(8, 2)),
        (4, incompressible(8, 4)),
    ];
    let rows = |runtime: &RedDBRuntime| -> Vec<(i64, Value)> {
        runtime
            .execute_query("SELECT id, body FROM files ORDER BY id")
            .map(|result| result.result.records)
            .unwrap_or_default()
            .iter()
            .map(|record| {
                let id = match record.get("id") {
                    Some(Value::Integer(id) | Value::BigInt(id)) => *id,
                    other => panic!("unexpected id {other:?}"),
                };
                (id, record.get("body").cloned().expect("body"))
            })
            .collect()
    };
    assert!(
        rows(&primary) == expected,
        "the primary kept a refused write"
    );
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    while rows(&replica) != expected {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the replica never got every row: {:?}",
            replica.db().store().get_config("replication.last_error")
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    service.abort();
}

#[test]
fn b86c_fanout_ack_and_seek_inside_explicit_txn_fail_closed_without_leaking_meta() {
    use reddb_server::storage::profile::StorageDeployPreset;

    for (lease_mode, is_volatile) in [("DURABLE", false), ("VOLATILE", true)] {
        let directory = tempfile::tempdir().expect("tempdir");
        let path = directory.path().join("primary_b86c.rdb");
        let opts = RedDBOptions::persistent(&path)
            .with_storage_profile(StorageDeployPreset::PrimaryReplicaSmall.selection())
            .expect("profile")
            .with_replication(ReplicationConfig::primary().with_term(1));
        let primary = RedDBRuntime::with_options(opts.clone()).expect("open primary");

        primary
            .execute_query(&format!(
                "CREATE QUEUE events FANOUT LEASE_DURABILITY {lease_mode}"
            ))
            .expect("create fanout queue");
        primary
            .execute_query("QUEUE GROUP CREATE events grp")
            .expect("create grp");
        for payload in ["p0", "p1", "p2"] {
            primary
                .execute_query(&format!("QUEUE PUSH events '{payload}'"))
                .expect("push");
        }
        let read_res = primary
            .execute_query("QUEUE READ events GROUP grp CONSUMER alice COUNT 2")
            .expect("read p0,p1");
        let mid_p1 = read_res.result.records[1]
            .get("message_id")
            .and_then(|v| v.as_text())
            .expect("p1 id")
            .to_string();

        let lsn_before_txn = primary.primary_logical_head_lsn();
        set_current_connection_id(9860 + u64::from(is_volatile));
        primary.execute_query("BEGIN").expect("begin");

        let ack_err = primary
            .execute_query(&format!("QUEUE ACK events GROUP grp '{mid_p1}'"))
            .expect_err("FANOUT QUEUE ACK inside BEGIN must fail closed");
        assert!(
            ack_err.to_string().contains("autocommit-only"),
            "{lease_mode}: unexpected ACK error: {ack_err}"
        );

        let batch_err = primary
            .execute_query(&format!("QUEUE ACK events BATCH GROUP grp ('{mid_p1}')"))
            .expect_err("FANOUT QUEUE ACK BATCH inside BEGIN must fail closed");
        assert!(
            batch_err.to_string().contains("autocommit-only"),
            "{lease_mode}: unexpected ACK BATCH error: {batch_err}"
        );

        let seek_err = primary
            .execute_query("QUEUE GROUP SEEK events grp TO LATEST")
            .expect_err("FANOUT QUEUE GROUP SEEK inside BEGIN must fail closed");
        assert!(
            seek_err.to_string().contains("autocommit-only"),
            "{lease_mode}: unexpected GROUP SEEK error: {seek_err}"
        );

        primary.execute_query("ROLLBACK").expect("rollback");
        clear_current_connection_id();

        assert_eq!(
            primary.primary_logical_head_lsn(),
            lsn_before_txn,
            "{lease_mode}: rejected FANOUT txn ops must not advance primary logical head"
        );

        // Verify ZERO `queue_acked_lc` or `queue_group_offset_lc` rows leaked into `red.queue.meta`.
        let mut leaked_rows = 0usize;
        if let Some(manager) = primary.db().store().get_collection("red.queue.meta") {
            let _ = manager.try_for_each_entity(
                usize::MAX,
                &mut |entity: &reddb_server::storage::UnifiedEntity| {
                    if let reddb_server::storage::EntityData::Row(row) = &entity.data {
                        if matches!(
                            row.get_field("kind").and_then(|v| v.as_text()),
                            Some("queue_acked_lc" | "queue_group_offset_lc")
                        ) {
                            leaked_rows += 1;
                        }
                    }
                    true
                },
            );
        }
        assert_eq!(
            leaked_rows, 0,
            "{lease_mode}: rejected FANOUT ACK/SEEK must leave zero queue_acked_lc/watermark rows"
        );

        // Clean flush + cold reopen must still preserve untouched pre-txn state.
        primary.flush().expect("flush");
        drop(primary);
        let reopened = RedDBRuntime::with_options(
            RedDBOptions::persistent(&path)
                .with_storage_profile(StorageDeployPreset::PrimaryReplicaSmall.selection())
                .expect("reopen profile"),
        )
        .expect("reopen");
        if is_volatile {
            let reread = reopened
                .execute_query("QUEUE READ events GROUP grp CONSUMER verifier COUNT 10")
                .expect("volatile cold read");
            let payloads: Vec<String> = reread
                .result
                .records
                .iter()
                .filter_map(|r| {
                    r.get("payload")
                        .and_then(|v| v.as_text())
                        .map(str::to_string)
                })
                .collect();
            assert_eq!(payloads, vec!["p0", "p1", "p2"]);
        } else {
            let pending = reopened
                .execute_query("QUEUE PENDING events GROUP grp")
                .expect("durable cold pending");
            assert_eq!(
                pending.result.records.len(),
                2,
                "DURABLE cold reopen must retain both p0 and p1 pending after rejected txn ACK"
            );
        }
    }
}

#[cfg(debug_assertions)]
#[derive(Debug, Eq, Ord, PartialEq, PartialOrd)]
enum ReplicatedEntry {
    Item(i64, i64),
    Key(String, i64),
}

#[cfg(debug_assertions)]
fn items_and_keys(runtime: &RedDBRuntime) -> Vec<ReplicatedEntry> {
    let mut all = Vec::new();
    let items = runtime
        .execute_query("SELECT id, n FROM items")
        .expect("items");
    for row in &items.result.records {
        let [id, n] = ["id", "n"].map(|name| row.get(name).expect(name).as_integer().expect(name));
        all.push(ReplicatedEntry::Item(id, n));
    }
    let cache = runtime
        .execute_query("SELECT key, value FROM cache")
        .expect("cache");
    for row in &cache.result.records {
        let key = row.get("key").expect("key").as_text().expect("key text");
        let value = row
            .get("value")
            .expect("value")
            .as_integer()
            .expect("value integer");
        all.push(ReplicatedEntry::Key(key.to_owned(), value));
    }
    all.sort();
    all
}

#[cfg(debug_assertions)]
async fn follow_until_level(
    primary: &RedDBRuntime,
    path: std::path::PathBuf,
) -> Vec<ReplicatedEntry> {
    use reddb_server::auth::{AuthConfig, AuthStore};
    use reddb_server::{GrpcServerOptions, RedDBGrpcServer};
    use reddb_types::Value;
    use std::time::Duration;

    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind primary");
    let address = listener.local_addr().expect("primary address").to_string();
    let server = RedDBGrpcServer::with_options(
        primary.clone(),
        GrpcServerOptions {
            bind_addr: address.clone(),
            tls: None,
        },
        std::sync::Arc::new(AuthStore::new(AuthConfig {
            enabled: false,
            ..AuthConfig::default()
        })),
    );
    let service = tokio::spawn(async move {
        let _ = server.serve_on(listener).await;
    });
    let mut config = ReplicationConfig::replica(format!("http://{address}"));
    config.poll_interval_ms = 20;
    let options = RedDBOptions::persistent(path).with_replication(config);
    let replica = tokio::task::spawn_blocking(|| RedDBRuntime::with_options(options))
        .await
        .expect("join replica start")
        .expect("open replica");
    let head = primary.primary_logical_head_lsn();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        let store = replica.db().store();
        let applied = match store.get_config("replication.last_applied_lsn") {
            Some(Value::UnsignedInteger(lsn)) => lsn,
            Some(Value::Integer(lsn)) => lsn as u64,
            _ => 0,
        };
        if applied >= head {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the replica stays at {applied} of {head}: {:?}",
            store.get_config("replication.last_error")
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let found = items_and_keys(&replica);
    service.abort();
    found
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[cfg(debug_assertions)]
async fn a_replica_that_was_away_gets_the_commits_before_a_restart() {
    use ReplicatedEntry::{Item, Key};

    for point in ["after_wal", "after_projection"] {
        let directory = tempfile::tempdir().expect("temporary directory");
        for name in ["primary", "replica"] {
            std::fs::create_dir(directory.path().join(name)).expect("data directory");
        }
        let path = directory.path().join("primary/primary.rdb");
        let replica = directory.path().join("replica/replica.rdb");
        let options =
            RedDBOptions::persistent(&path).with_replication(ReplicationConfig::primary());
        {
            let primary = RedDBRuntime::with_options(options.clone()).expect("primary");
            for sql in [
                "CREATE TABLE items (id INT PRIMARY KEY, n INT)",
                "CREATE KV cache",
                "INSERT INTO items (id, n) VALUES (0, 0)",
                "KV PUT cache.'first' = 0",
            ] {
                primary.execute_query(sql).expect(sql);
            }
            let there = follow_until_level(&primary, replica.clone()).await;
            assert_eq!(there, [Item(0, 0), Key("first".into(), 0)]);
        }
        let status = std::process::Command::new(std::env::current_exe().expect("test executable"))
            .args(["--exact", "commits_without_a_replica_child", "--nocapture"])
            .env("REDDB_COMMITS_WITHOUT_A_REPLICA_PATH", &path)
            .env("REDDB_COMMITS_WITHOUT_A_REPLICA_POINT", point)
            .status()
            .expect("primary that stops");
        assert_eq!(status.code(), Some(173), "stop at {point}");
        assert!(
            path.with_extension("committing").exists(),
            "{point}: the process stopped before the last commit"
        );

        let primary = RedDBRuntime::with_options(options).expect("primary after the stop");
        let here = items_and_keys(&primary);
        let mut expected = vec![
            Item(0, 50),
            Key("first".into(), 0),
            Key("counted".into(), 50),
        ];
        expected.extend((1..=50).map(|id| Item(id, id)));
        expected.extend((2..=50).step_by(2).map(|id| Key(format!("k{id}"), id)));
        expected.sort();
        assert_eq!(here, expected, "primary after {point}");
        let records = every_logical_record(&primary);
        let numbers: Vec<_> = records.iter().map(|record| record.lsn).collect();
        let gap = numbers.windows(2).find(|pair| pair[1] != pair[0] + 1);
        assert_eq!(gap, None, "{point}: a record is missing or twice");
        assert_eq!(numbers.last(), Some(&primary.primary_logical_head_lsn()));
        let there = follow_until_level(&primary, replica).await;
        assert_eq!(there, here, "{point}");
        assert_eq!(primary.replication_full_resync_count(), 0, "{point}");
    }
}

#[test]
#[cfg(debug_assertions)]
fn commits_without_a_replica_child() {
    let Ok(path) = std::env::var("REDDB_COMMITS_WITHOUT_A_REPLICA_PATH") else {
        return;
    };
    let point = std::env::var("REDDB_COMMITS_WITHOUT_A_REPLICA_POINT").expect("point");
    let runtime = RedDBRuntime::with_options(
        RedDBOptions::persistent(&path).with_replication(ReplicationConfig::primary()),
    )
    .expect("primary");
    set_current_connection_id(9031);
    for id in 1..=50 {
        for sql in [
            "KV INCR cache.counted",
            &format!("KV PUT cache.k{id} = {id}"),
            "BEGIN",
            &format!("INSERT INTO items (id, n) VALUES ({id}, {id})"),
            &format!("UPDATE items SET n = {id} WHERE id = 0"),
        ] {
            runtime.execute_query(sql).expect(sql);
        }
        if id == 50 {
            let marker = std::path::Path::new(&path).with_extension("committing");
            std::fs::write(marker, b"").expect("marker");
            std::env::set_var("REDDB_TRANSACTION_REPLICATION_CRASH_AT", &point);
        }
        runtime.execute_query("COMMIT").expect("commit");
        if id % 2 == 1 {
            let delete = format!("KV DELETE cache.k{id}");
            runtime.execute_query(&delete).expect("delete a key");
        }
    }
    panic!("the last commit did not stop");
}
