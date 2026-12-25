//! A replica follows `main` only, whatever happens to branches on the primary
//! (B-576).

use super::*;
use crate::replication::cdc::ChangeRecord;
use crate::replication::logical::{ApplyMode, LogicalChangeApplier};
use crate::replication::ReplicationConfig;
use crate::runtime::impl_replica_loop::sync_replicated_change_aux_state;
use crate::{RedDBOptions, StorageDeployPreset};
use std::path::Path;

fn open(path: &Path, replication: ReplicationConfig) -> RedDBRuntime {
    let options = RedDBOptions::persistent(path)
        .with_storage_profile(StorageDeployPreset::PrimaryReplicaSmall.selection())
        .expect("profile")
        .with_replication(replication);
    RedDBRuntime::with_options(options).expect("runtime")
}

fn run(runtime: &RedDBRuntime, statements: &[&str]) {
    for sql in statements {
        runtime
            .execute_query(sql)
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
    }
}

/// Everything the primary sent since the applier's position.
fn sent(primary: &RedDBRuntime, applier: &LogicalChangeApplier) -> Vec<ChangeRecord> {
    let log = primary.primary_replication().expect("primary");
    let after = applier.last_applied_lsn();
    let records = log.wal_buffer.read_since(after, usize::MAX);
    let decode = |bytes: Vec<u8>| ChangeRecord::decode(&bytes).expect("record");
    records
        .into_iter()
        .map(|(_, bytes)| decode(bytes))
        .collect()
}

fn follow(primary: &RedDBRuntime, replica: &RedDBRuntime, applier: &LogicalChangeApplier) {
    for record in sent(primary, applier) {
        applier
            .apply(&replica.db(), &record, ApplyMode::Replica)
            .expect("apply");
        sync_replicated_change_aux_state(replica, &record);
    }
}

fn rows(runtime: &RedDBRuntime, table: &str) -> Vec<String> {
    let sql = format!("SELECT id, v FROM {table} ORDER BY id");
    let result = runtime.execute_query(&sql).expect(&sql).result;
    let cell = |value: Option<&Value>| value.map_or("-".into(), Value::display_string);
    let row = |row: &crate::storage::query::unified::UnifiedRecord| {
        format!("{}={}", cell(row.get("id")), cell(row.get("v")))
    };
    result.records.iter().map(row).collect()
}

const START: [&str; 6] = [
    "CREATE TABLE sales (id INT, v INT)",
    "CREATE TABLE plain (id INT, v INT)",
    "ALTER TABLE sales SET VERSIONED = true",
    "INSERT INTO sales (id, v) VALUES (1, 10), (2, 20), (3, 30), (4, 40)",
    "INSERT INTO plain (id, v) VALUES (1, 10), (2, 20)",
    "CHECKPOINT 'first'",
];

#[test]
fn work_on_a_branch_stays_on_the_primary() {
    let directory = tempfile::tempdir().expect("directory");
    let primary = open(
        &directory.path().join("primary.rdb"),
        ReplicationConfig::primary(),
    );
    let replica = open(
        &directory.path().join("replica.rdb"),
        ReplicationConfig::standalone(),
    );
    let applier = LogicalChangeApplier::new(0);
    run(&primary, &START);
    follow(&primary, &replica, &applier);
    let main = rows(&primary, "sales");
    assert_eq!(rows(&replica, "sales"), main);

    run(
        &primary,
        &[
            "CREATE BRANCH 'draft'",
            "CHECKOUT draft",
            "INSERT INTO sales (id, v) VALUES (5, 50)",
            "INSERT INTO sales (id, v) VALUES (6, 60), (7, 70)",
            "UPDATE sales SET v = 21 WHERE id = 2",
            "DELETE FROM sales WHERE id = 3",
            "BEGIN",
            "INSERT INTO sales (id, v) VALUES (8, 80)",
            "UPDATE sales SET v = 11 WHERE id = 1",
            // Not versioned: the same on every branch, so it is sent.
            "UPDATE plain SET v = 11 WHERE id = 1",
            "COMMIT",
        ],
    );
    follow(&primary, &replica, &applier);
    assert_eq!(rows(&replica, "sales"), main);
    assert_eq!(rows(&replica, "plain"), rows(&primary, "plain"));

    run(
        &primary,
        &[
            "CHECKPOINT 'second'",
            "CHECKOUT main",
            "DELETE FROM sales WHERE id = 4",
            "UPDATE sales SET v = 12 WHERE id = 1",
            "INSERT INTO sales (id, v) VALUES (9, 90)",
        ],
    );
    follow(&primary, &replica, &applier);
    assert_eq!(rows(&primary, "sales"), ["1=12", "2=20", "3=30", "9=90"]);
    assert_eq!(rows(&replica, "sales"), rows(&primary, "sales"));
}

/// MERGE and RESET give `main` a new epoch. A replica copied after that has
/// rows of the old one, and changes to them must still arrive.
#[test]
fn a_replica_copied_after_a_merge_follows_changes_of_older_rows() {
    let directory = tempfile::tempdir().expect("directory");
    let path = directory.path().join("primary.rdb");
    let primary = open(&path, ReplicationConfig::primary());
    run(&primary, &START);
    run(
        &primary,
        &[
            "CREATE BRANCH 'draft'",
            "CHECKOUT draft",
            "UPDATE sales SET v = 21 WHERE id = 2",
            "CHECKPOINT 'second'",
            "CHECKOUT main",
            "MERGE 'draft'",
        ],
    );
    primary.checkpoint().expect("checkpoint");
    let log = primary.primary_replication().expect("primary");
    let applier = LogicalChangeApplier::new(log.wal_buffer.current_lsn());
    let copy = directory.path().join("copy");
    std::fs::create_dir(&copy).expect("folder");
    for file in std::fs::read_dir(directory.path()).expect("folder") {
        let file = file.expect("file");
        if file.path().is_file() {
            std::fs::copy(file.path(), copy.join(file.file_name())).expect("copy");
        }
    }
    let replica = open(&copy.join("primary.rdb"), ReplicationConfig::standalone());
    assert_eq!(rows(&replica, "sales"), rows(&primary, "sales"));

    run(
        &primary,
        &[
            "DELETE FROM sales WHERE id = 1",
            "UPDATE sales SET v = 31 WHERE id = 3",
            "UPDATE sales SET v = 22 WHERE id = 2",
            "INSERT INTO sales (id, v) VALUES (5, 50)",
        ],
    );
    follow(&primary, &replica, &applier);
    assert_eq!(rows(&primary, "sales"), ["2=22", "3=31", "4=40", "5=50"]);
    assert_eq!(rows(&replica, "sales"), rows(&primary, "sales"));
}

/// A primary and a replica that has everything of it.
struct Pair {
    primary: RedDBRuntime,
    replica: RedDBRuntime,
    applier: LogicalChangeApplier,
    directory: tempfile::TempDir,
}

impl Pair {
    fn new(start: &[&str]) -> Self {
        let directory = tempfile::tempdir().expect("directory");
        let path = |name: &str| directory.path().join(name);
        let pair = Self {
            primary: open(&path("primary.rdb"), ReplicationConfig::primary()),
            replica: open(&path("replica.rdb"), ReplicationConfig::standalone()),
            applier: LogicalChangeApplier::new(0),
            directory,
        };
        run(&pair.primary, start);
        follow(&pair.primary, &pair.replica, &pair.applier);
        pair
    }

    /// Runs the statements on the primary. Then the replica has the same rows.
    fn step(&self, name: &str, statements: &[&str], expected: &[&str]) {
        run(&self.primary, statements);
        follow(&self.primary, &self.replica, &self.applier);
        assert_eq!(rows(&self.primary, "sales"), expected, "primary, {name}");
        assert_eq!(rows(&self.replica, "sales"), expected, "replica, {name}");
    }

    fn head(&self, branch: &str) -> String {
        let store = self.primary.db().store();
        let head = load_ref(&store, &normalize_branch_name(branch)).expect("ref");
        head.expect("branch").target
    }
}

#[test]
fn a_replica_follows_every_way_to_change_main() {
    let pair = Pair::new(&START);
    let first = pair.head("main");
    pair.step(
        "a branch",
        &[
            "CREATE BRANCH 'draft'",
            "CHECKOUT draft",
            "INSERT INTO sales (id, v) VALUES (5, 50)",
            "UPDATE sales SET v = 21 WHERE id = 2",
            // The same content as before in a new version.
            "UPDATE sales SET v = 41 WHERE id = 4",
            "UPDATE sales SET v = 40 WHERE id = 4",
            "DELETE FROM sales WHERE id = 3",
            "CHECKPOINT 'second'",
            "CHECKOUT main",
        ],
        &["1=10", "2=20", "3=30", "4=40"],
    );
    let second = pair.head("draft");
    run(&pair.primary, &["MERGE 'draft'"]);
    assert_eq!(pair.head("main"), second, "the head only moves");
    assert_eq!(sent(&pair.primary, &pair.applier).len(), 1, "one record");
    let merged = ["1=10", "2=21", "4=40", "5=50"];
    pair.step("MERGE that moves the head", &[], &merged);
    pair.step(
        "changes of merged rows",
        &[
            "DELETE FROM sales WHERE id = 4",
            "UPDATE sales SET v = 22 WHERE id = 2",
            "INSERT INTO sales (id, v) VALUES (6, 60)",
            "CHECKPOINT 'third'",
        ],
        &["1=10", "2=22", "5=50", "6=60"],
    );
    let third = pair.head("main");
    let to_first = format!("RESET HARD TO '{first}'");
    let at_first = ["1=10", "2=20", "3=30", "4=40"];
    pair.step("RESET", &[&to_first], &at_first);
    // The commit is clean, although its rows have new versions on `main`.
    pair.step("MERGE after RESET", &["MERGE 'draft'"], &merged);
    pair.step("RESET again", &[&to_first], &at_first);
    pair.step(
        "changes of rows that came back",
        &[
            "DELETE FROM sales WHERE id = 3",
            "UPDATE sales SET v = 11 WHERE id = 1",
            "CHECKPOINT 'fourth'",
        ],
        &["1=11", "2=20", "4=40"],
    );
    let fourth = pair.head("main");
    pair.step(
        "MERGE of two histories",
        &["MERGE 'draft'"],
        &["1=11", "2=21", "4=40", "5=50"],
    );
    // Row 3 comes back: the reverted commit had deleted it.
    pair.step(
        "REVERT",
        &[&format!("REVERT '{fourth}'")],
        &["1=10", "2=21", "3=30", "4=40", "5=50"],
    );
    pair.step(
        "CHERRY PICK",
        &[&format!("CHERRY PICK '{fourth}'")],
        &["1=11", "2=21", "4=40", "5=50"],
    );
    let at_third = ["1=10", "2=22", "5=50", "6=60"];
    pair.step(
        "RESET over all of it",
        &[&format!("RESET HARD TO '{third}'")],
        &at_third,
    );
    pair.step(
        "RESET SOFT keeps the rows",
        &[&format!("RESET SOFT TO '{first}'")],
        &at_third,
    );
    let last = ["1=10", "2=23", "6=60", "7=70"];
    pair.step(
        "work after all of it",
        &[
            "DELETE FROM sales WHERE id = 5",
            "UPDATE sales SET v = 23 WHERE id = 2",
            "INSERT INTO sales (id, v) VALUES (7, 70)",
        ],
        &last,
    );

    // Both keep it over a restart, and the replica goes on as a primary.
    let Pair {
        primary,
        replica,
        directory,
        ..
    } = pair;
    for runtime in [primary, replica] {
        runtime.checkpoint().expect("checkpoint");
    }
    for name in ["primary.rdb", "replica.rdb"] {
        let runtime = open(&directory.path().join(name), ReplicationConfig::primary());
        assert_eq!(rows(&runtime, "sales"), last, "{name}");
        run(
            &runtime,
            &[
                "UPDATE sales SET v = 12 WHERE id = 1",
                "DELETE FROM sales WHERE id = 6",
            ],
        );
        assert_eq!(rows(&runtime, "sales"), ["1=12", "2=23", "7=70"], "{name}");
    }
}

#[test]
fn a_replica_gets_a_merge_that_waited_for_a_decision() {
    let pair = Pair::new(&START);
    pair.step(
        "a conflict",
        &[
            "CREATE BRANCH 'draft'",
            "CHECKOUT draft",
            "UPDATE sales SET v = 21 WHERE id = 2",
            "INSERT INTO sales (id, v) VALUES (5, 50)",
            "CHECKPOINT 'second'",
            "CHECKOUT main",
            "UPDATE sales SET v = 22 WHERE id = 2",
            "CHECKPOINT 'third'",
            "MERGE 'draft'",
        ],
        &["1=10", "2=22", "3=30", "4=40"],
    );
    let connection = crate::runtime::request_connection::lasting_connection_id();
    let store = pair.primary.db().store();
    let (_, _, state) = load_workset_state(&store, connection)
        .expect("workset")
        .expect("checked out");
    let conflicts = pair
        .primary
        .pending_conflicts(&state.expect("a waiting merge"))
        .expect("conflicts");
    let [conflict] = conflicts.as_slice() else {
        panic!("{} conflicts", conflicts.len());
    };
    pair.step(
        "decided",
        &[
            &format!("RESOLVE CONFLICT '{}' USING THEIRS", conflict.id),
            "CHECKPOINT 'merged'",
        ],
        &["1=10", "2=21", "3=30", "4=40", "5=50"],
    );
}

/// What a reader sees of a collection, without the numbers of its versions.
fn content(runtime: &RedDBRuntime, collection: &str) -> Vec<String> {
    let page = runtime
        .scan_collection(collection, None, 100)
        .expect("collection");
    let show = |entity: &UnifiedEntity| {
        let mut fields: Vec<String> = match &entity.data {
            EntityData::Row(row) => row
                .iter_fields()
                .map(|(name, value)| format!("{name}={}", value.display_string()))
                .collect(),
            EntityData::Node(node) => node
                .properties
                .iter()
                .map(|(name, value)| format!("{name}={}", value.display_string()))
                .collect(),
            EntityData::QueueMessage(message) => vec![message.payload.display_string()],
            _ => panic!("unexpected {:?}", entity.kind),
        };
        fields.sort();
        fields.join(" ")
    };
    let mut content: Vec<_> = page.items.iter().map(show).collect();
    content.sort();
    content
}

#[test]
fn every_kind_of_collection_follows_main() {
    let pair = Pair::new(&[
        "CREATE DOCUMENT notes",
        "CREATE KV settings",
        "CREATE GRAPH people",
        "CREATE QUEUE jobs",
    ]);
    let kinds = ["notes", "settings", "people", "jobs"];
    for kind in kinds {
        pair.primary.vcs_set_versioned(kind, true).expect(kind);
    }
    run(
        &pair.primary,
        &[
            r#"INSERT INTO notes DOCUMENT VALUES ({"name": "a"})"#,
            r#"INSERT INTO notes DOCUMENT VALUES ({"name": "b"})"#,
            "KV PUT settings.a = 'a'",
            "KV PUT settings.b = 'b'",
            "INSERT INTO people NODE (label, name) VALUES ('p', 'a')",
            "INSERT INTO people NODE (label, name) VALUES ('p', 'b')",
            "QUEUE PUSH jobs 'a'",
            "QUEUE PUSH jobs 'b'",
            "CHECKPOINT 'first'",
        ],
    );
    let compare = |step: &str| -> Vec<Vec<String>> {
        follow(&pair.primary, &pair.replica, &pair.applier);
        let compare = |kind: &str| {
            let primary = content(&pair.primary, kind);
            assert_eq!(content(&pair.replica, kind), primary, "{kind}, {step}");
            primary
        };
        kinds.map(compare).to_vec()
    };
    let first = pair.head("main");
    let before = compare("start");
    assert!(before.iter().all(|rows| rows.len() == 2), "{before:?}");
    run(
        &pair.primary,
        &[
            "CREATE BRANCH 'draft'",
            "CHECKOUT draft",
            "UPDATE notes SET name = 'b2' WHERE name = 'b'",
            "DELETE FROM notes WHERE name = 'a'",
            "KV PUT settings.b = 'b2'",
            "KV DELETE settings.a",
            "UPDATE people NODES SET name = 'b2' WHERE name = 'b'",
            "DELETE FROM people WHERE name = 'a'",
            "INSERT INTO people NODE (label, name) VALUES ('p', 'c')",
            "QUEUE PUSH jobs 'c'",
            "CHECKPOINT 'second'",
            "CHECKOUT main",
        ],
    );
    assert_eq!(compare("a branch"), before);
    run(&pair.primary, &["MERGE 'draft'"]);
    let merged = compare("MERGE");
    let changed = merged.iter().zip(&before).all(|(new, old)| new != old);
    assert!(changed, "{merged:?}");
    run(&pair.primary, &[&format!("RESET HARD TO '{first}'")]);
    assert_eq!(compare("RESET"), before);
    // What came back can be removed again.
    run(
        &pair.primary,
        &[
            "DELETE FROM notes WHERE name = 'a'",
            "KV DELETE settings.a",
            "DELETE FROM people WHERE name = 'a'",
        ],
    );
    let removed = compare("after RESET");
    let removed: Vec<_> = removed.iter().map(Vec::len).collect();
    assert_eq!(removed, [1, 1, 1, 2]);
}

/// Replicas get a MERGE as one transaction, and that has a limit.
#[test]
fn a_merge_that_replicas_cannot_get_is_refused() {
    let work = |primary: &RedDBRuntime| {
        run(primary, &START);
        run(
            primary,
            &[
                "CREATE TABLE files (id INT, body TEXT)",
                "ALTER TABLE files SET VERSIONED = true",
                "CREATE BRANCH 'draft'",
                "CHECKOUT draft",
            ],
        );
        let body = "x".repeat(3 * 1024 * 1024);
        for id in 0..7 {
            let insert = format!("INSERT INTO files (id, body) VALUES ({id}, '{body}')");
            run(primary, &[&insert]);
        }
        run(primary, &["CHECKPOINT 'second'", "CHECKOUT main"]);
    };
    let count = |primary: &RedDBRuntime| {
        let page = primary.scan_collection("files", None, 100);
        page.expect("files").items.len()
    };
    let directory = tempfile::tempdir().expect("directory");
    let path = |name: &str| directory.path().join(name);

    let primary = open(&path("with.rdb"), ReplicationConfig::primary());
    work(&primary);
    let log = primary.primary_replication().expect("primary");
    log.ensure_replica_registered("one", log.current_logical_lsn());
    let error = primary
        .execute_query("MERGE 'draft'")
        .expect_err("too large")
        .to_string();
    assert!(
        error.contains("MiB of `main`") && error.contains("smaller steps"),
        "{error}"
    );
    assert_eq!(count(&primary), 0);
    run(&primary, &["INSERT INTO files (id, body) VALUES (9, 'y')"]);
    assert_eq!(count(&primary), 1, "the server goes on");

    let alone = open(&path("alone.rdb"), ReplicationConfig::primary());
    work(&alone);
    run(&alone, &["MERGE 'draft'"]);
    assert_eq!(count(&alone), 7);
}
