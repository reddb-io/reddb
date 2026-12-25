//! What one session defines while the transaction of another is open. The
//! definitions of all sessions are one record, and the log is read again in
//! the order in which it was written (B-1006).

use super::mvcc::{clear_current_connection_id, set_current_connection_id};
use crate::api::DurabilityMode;
use crate::replication::ReplicationConfig;
use crate::{RedDBOptions, RedDBRuntime, StorageDeployPreset};
use reddb_types::Value;
use std::path::Path;

/// Between the `BEGIN` and the end of the first session. `{t}` is a graph of
/// its own with the tree `old`, `{root}` the root of this tree and `{new}` a
/// collection that nobody has written to.
const OPEN: [&[&str]; 9] = [
    &["CREATE TREE mine IN {t} ROOT LABEL a MAX_CHILDREN 3"],
    &["TREE INSERT INTO {t}.old PARENT {root} LABEL b"],
    &["TREE DELETE {t}.old NODE {root}"],
    &["DROP TREE old IN {t}"],
    &[
        "DROP TREE old IN {t}",
        "CREATE TREE old IN {t} ROOT LABEL a MAX_CHILDREN 3",
    ],
    &["INSERT INTO {new} DOCUMENT VALUES ({\"id\": 1})"],
    &["INSERT INTO {new} NODE (label, name) VALUES ('a', 'A')"],
    &["KV PUT {new}.a = 1"],
    &[
        "INSERT INTO {new} DOCUMENT VALUES ({\"id\": 1})",
        "CREATE TREE mine IN {t} ROOT LABEL a MAX_CHILDREN 3",
    ],
];

#[derive(Clone, Copy, Debug, PartialEq)]
enum Server {
    Paged,
    /// One file that is read into memory. It keeps the definitions of tables
    /// in another place (B-1015).
    OneFile,
    /// It logs rows together with their records for the replicas.
    Primary,
}

fn open(path: &Path, server: Server) -> RedDBRuntime {
    let mut options =
        RedDBOptions::persistent(path).with_durability_mode(DurabilityMode::WalDurableGrouped);
    match server {
        Server::Paged => {}
        Server::OneFile => options = options.with_bounded_disk_residency(false),
        Server::Primary => {
            options = options
                .with_storage_profile(StorageDeployPreset::PrimaryReplicaSmall.selection())
                .expect("profile")
                .with_replication(ReplicationConfig::primary());
        }
    }
    let runtime = RedDBRuntime::with_options(options).expect("runtime");
    if server != Server::Primary {
        assert_eq!(runtime.db().store().is_paged(), server == Server::Paged);
    }
    runtime
}

fn on(
    rt: &RedDBRuntime,
    connection: u64,
    sql: &str,
) -> Result<crate::runtime::RuntimeQueryResult, String> {
    set_current_connection_id(connection);
    let answer = rt.execute_query(sql).map_err(|error| error.to_string());
    clear_current_connection_id();
    answer
}

fn run(rt: &RedDBRuntime, connection: u64, sql: &str) -> crate::runtime::RuntimeQueryResult {
    on(rt, connection, sql).unwrap_or_else(|error| panic!("{sql}: {error}"))
}

/// The files as a server leaves them that is killed now.
fn copy(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).expect("directory");
    for entry in std::fs::read_dir(from).expect("directory") {
        let entry = entry.expect("entry");
        let target = to.join(entry.file_name());
        if entry.file_type().expect("type").is_dir() {
            copy(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), target).expect("copy");
        }
    }
}

fn is_tree(rt: &RedDBRuntime, graph: &str, tree: &str) -> bool {
    match on(rt, 9, &format!("TREE VALIDATE {graph}.{tree}")) {
        Ok(answer) => {
            let row = &answer.result.records[0];
            assert_eq!(row.get("ok"), Some(&Value::Boolean(true)), "{row:?}");
            true
        }
        Err(error) => {
            assert!(error.contains("not found"), "{error}");
            false
        }
    }
}

#[test]
fn an_open_transaction_takes_back_no_definition_of_another_session() {
    open_transactions_beside_definitions(Server::Paged);
}

#[test]
fn an_open_transaction_takes_back_no_definition_in_a_file_without_pages() {
    open_transactions_beside_definitions(Server::OneFile);
}

#[test]
fn an_open_transaction_on_a_primary_takes_back_no_definition() {
    open_transactions_beside_definitions(Server::Primary);
}

fn open_transactions_beside_definitions(server: Server) {
    let directory = tempfile::tempdir().expect("directory");
    let files = directory.path().join("server");
    std::fs::create_dir(&files).expect("directory");
    let rt = open(&files.join("order.rdb"), server);
    let mut expected = Vec::new();
    for (number, statements) in OPEN.iter().enumerate() {
        for end in ["COMMIT", "ROLLBACK", "still open"] {
            let name = format!("{}_{number}", end.split(' ').next().unwrap().to_lowercase());
            let (graph, new, table) = (
                format!("g_{name}"),
                format!("new_{name}"),
                format!("t_{name}"),
            );
            run(&rt, 2, &format!("CREATE GRAPH {graph}"));
            let old = run(
                &rt,
                2,
                &format!("CREATE TREE old IN {graph} ROOT LABEL a MAX_CHILDREN 3"),
            );
            let Some(Value::UnsignedInteger(root)) = old.result.records[0].get("root_id") else {
                panic!("{old:?}")
            };
            run(&rt, 2, &format!("CREATE TABLE {table} (id INTEGER)"));

            // Each of these transactions has a connection of its own.
            let first = 100 + expected.len() as u64;
            run(&rt, first, "BEGIN");
            for sql in *statements {
                let sql = sql
                    .replace("{t}", &graph)
                    .replace("{root}", &root.to_string())
                    .replace("{new}", &new);
                run(&rt, first, &sql);
            }
            run(
                &rt,
                2,
                &format!("ALTER TABLE {table} ADD COLUMN extra INTEGER"),
            );
            run(
                &rt,
                2,
                &format!("CREATE TABLE more_{table} (id INTEGER PRIMARY KEY, name TEXT NOT NULL)"),
            );
            run(
                &rt,
                2,
                &format!("CREATE TREE theirs IN {graph} ROOT LABEL a MAX_CHILDREN 3"),
            );
            // A tree of a transaction changes the record in its place, a new
            // one would win over an older copy that is written behind it.
            let third = 1000 + first;
            run(&rt, third, "BEGIN");
            run(
                &rt,
                third,
                &format!("CREATE TREE third IN {graph} ROOT LABEL a MAX_CHILDREN 3"),
            );
            run(&rt, third, "COMMIT");
            if end != "still open" {
                run(&rt, first, end);
            }
            // As soon as the transaction has ended: nothing newer of another
            // session may be needed to put the definitions right.
            let killed = directory.path().join(format!("killed_{name}"));
            copy(&files, &killed);
            expected.push((statements, end, name, killed));
        }
    }
    drop(rt);

    for (statements, end, name, killed) in expected {
        let what = format!("{statements:?}, {end}");
        let rt = open(&killed.join("order.rdb"), server);
        for tree in ["theirs", "third"] {
            assert!(
                is_tree(&rt, &format!("g_{name}"), tree),
                "{what}: {tree} is gone"
            );
        }
        for (table, columns) in [
            (format!("t_{name}"), vec!["id", "extra"]),
            (format!("more_t_{name}"), vec!["id", "name"]),
        ] {
            let contract = rt.db().collection_contract(&table);
            let contract = contract.unwrap_or_else(|| panic!("{what}: {table} is gone"));
            let found: Vec<_> = contract.declared_columns.iter().map(|c| &c.name).collect();
            assert_eq!(found, columns, "{what}: {table}");
        }
        run(
            &rt,
            2,
            &format!("INSERT INTO t_{name} (id, extra) VALUES (1, 2)"),
        );

        // And the transaction itself did all or nothing.
        let committed = end == "COMMIT";
        let has = |part: &str| statements.iter().any(|sql| sql.contains(part));
        if has("CREATE TREE mine") {
            assert_eq!(
                is_tree(&rt, &format!("g_{name}"), "mine"),
                committed,
                "{what}"
            );
        }
        let old_ended = has("TREE DELETE") || (has("DROP TREE") && !has("CREATE TREE old"));
        assert_eq!(
            is_tree(&rt, &format!("g_{name}"), "old"),
            !(committed && old_ended),
            "{what}"
        );
        if has("{new}") {
            let new = format!("new_{name}");
            let contract = rt.db().collection_contract(&new);
            assert!(contract.is_some(), "{what}: {new} has no definition");
            let rows = rt.db().store().get_collection(&new).map_or(0, |manager| {
                let mut rows = 0;
                manager
                    .try_for_each_entity(usize::MAX, |_| {
                        rows += 1;
                        true
                    })
                    .expect("rows");
                rows
            });
            assert_eq!(rows, usize::from(committed), "{what}: rows of {new}");
        }
    }
}

/// The definition of a collection that began in a transaction is there for
/// everybody at once, so the rows of others keep it after a `ROLLBACK`.
#[test]
fn a_rollback_leaves_the_definition_for_the_rows_of_others() {
    for server in [Server::Paged, Server::OneFile, Server::Primary] {
        a_rollback_beside_rows_of_others(server);
    }
}

fn a_rollback_beside_rows_of_others(server: Server) {
    let directory = tempfile::tempdir().expect("directory");
    let files = directory.path().join("server");
    std::fs::create_dir(&files).expect("directory");
    let rt = open(&files.join("others.rdb"), server);
    run(&rt, 1, "BEGIN");
    run(&rt, 1, "INSERT INTO fresh DOCUMENT VALUES ({\"id\": 1})");
    run(&rt, 2, "INSERT INTO fresh DOCUMENT VALUES ({\"id\": 2})");
    run(&rt, 1, "ROLLBACK");
    let model = |rt: &RedDBRuntime| {
        let contract = rt.db().collection_contract("fresh").expect("definition");
        contract.declared_model
    };
    let before = model(&rt);
    let killed = directory.path().join("killed");
    copy(&files, &killed);
    let rt = open(&killed.join("others.rdb"), server);
    assert_eq!(model(&rt), before);
    let rows = run(&rt, 2, "SELECT id FROM fresh").result.records;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].get("id"), Some(&Value::Integer(2)));
}

/// The log of one file without pages has a fixed size. When it is full, the
/// file gets a snapshot, and the definition that found it full is in there.
#[test]
fn a_full_log_loses_no_definition_in_a_file_without_pages() {
    let directory = tempfile::tempdir().expect("directory");
    let files = directory.path().join("server");
    std::fs::create_dir(&files).expect("directory");
    let rt = open(&files.join("full.rdb"), Server::OneFile);
    let snapshots = || rt.db().store().embedded_wal_overflow_checkpoint_count();
    let columns = |rt: &RedDBRuntime, table: &str| {
        let contract = rt.db().collection_contract(table);
        contract.map(|contract| contract.declared_columns.len())
    };
    run(&rt, 1, "CREATE TABLE filled (id INTEGER)");
    run(&rt, 1, "INSERT INTO filled (id) VALUES (1)");
    let mut found_full = [0, 0];
    for number in 0..2_000 {
        for (kind, table, sql) in [
            (
                0,
                format!("t{number}"),
                format!("CREATE TABLE t{number} (id INTEGER, name TEXT NOT NULL)"),
            ),
            (
                1,
                "filled".to_string(),
                format!("ALTER TABLE filled ADD COLUMN c{number} INTEGER DEFAULT 1"),
            ),
        ] {
            let before = snapshots();
            run(&rt, 1, &sql);
            if snapshots() == before {
                continue;
            }
            found_full[kind] += 1;
            let killed = directory.path().join(format!("killed_{kind}_{number}"));
            copy(&files, &killed);
            let again = open(&killed.join("full.rdb"), Server::OneFile);
            let expected = columns(&rt, &table);
            assert!(expected.is_some(), "{sql}");
            assert_eq!(columns(&again, &table), expected, "{sql}");
        }
        if found_full.iter().all(|times| *times > 0) {
            return;
        }
    }
    panic!("the log was full {found_full:?} times");
}

/// The first opening makes one file without pages, a later one gives it pages.
#[test]
fn a_new_file_of_a_client_library_has_trees() {
    let directory = tempfile::tempdir().expect("directory");
    let files = directory.path().join("client");
    std::fs::create_dir(&files).expect("directory");
    let open = |files: &Path| {
        let options = RedDBOptions::embedded_single_file(files.join("trees.rdb")).expect("options");
        RedDBRuntime::with_options(options).expect("runtime")
    };
    let rt = open(&files);
    assert!(!rt.db().store().is_paged());
    run(&rt, 1, "CREATE TABLE before (id INT, name TEXT NOT NULL)");
    run(&rt, 1, "CREATE GRAPH g");
    let made = run(&rt, 1, "CREATE TREE org IN g ROOT LABEL a MAX_CHILDREN 9");
    let Some(Value::UnsignedInteger(root)) = made.result.records[0].get("root_id") else {
        panic!("{made:?}")
    };
    let insert = format!("TREE INSERT INTO g.org PARENT {root} LABEL b");
    run(&rt, 1, &insert);
    run(&rt, 1, "CREATE TABLE after (id INT, name TEXT NOT NULL)");
    run(&rt, 1, "INSERT INTO after (id, name) VALUES (1, 'a')");
    let check = |rt: &RedDBRuntime, nodes: usize, when: &str| {
        assert!(is_tree(rt, "g", "org"), "{when}");
        let subtree = run(rt, 1, "SELECT label FROM g WHERE label = 'b'");
        assert_eq!(subtree.result.records.len(), nodes, "{when}");
        for table in ["before", "after"] {
            let sql = format!("INSERT INTO {table} (id) VALUES (2)");
            let error = on(rt, 1, &sql).expect_err(when);
            assert!(error.contains("name"), "{when}: {error}");
        }
        let rows = run(rt, 1, "SELECT id FROM after").result.records;
        assert_eq!(rows.len(), 1, "{when}");
    };
    check(&rt, 1, "new");
    let killed = directory.path().join("killed");
    copy(&files, &killed);
    check(&open(&killed), 1, "after a kill");

    run(&rt, 1, "DROP TABLE before");
    run(&rt, 1, "CREATE TABLE before (id INT, name TEXT NOT NULL)");
    rt.checkpoint().expect("checkpoint");
    run(&rt, 1, &insert);
    check(&rt, 2, "after a checkpoint");
    drop(rt);
    for nodes in 3..6 {
        let rt = open(&files);
        run(&rt, 1, &insert);
        check(&rt, nodes, "opened again");
    }
    let rt = open(&files);
    run(&rt, 1, "DROP TREE org IN g");
    drop(rt);
    assert!(!is_tree(&open(&files), "g", "org"));
}
