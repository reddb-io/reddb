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

fn open(path: &Path, primary: bool) -> RedDBRuntime {
    let mut options =
        RedDBOptions::persistent(path).with_durability_mode(DurabilityMode::WalDurableGrouped);
    if primary {
        options = options
            .with_storage_profile(StorageDeployPreset::PrimaryReplicaSmall.selection())
            .expect("profile")
            .with_replication(ReplicationConfig::primary());
    }
    RedDBRuntime::with_options(options).expect("runtime")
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
    open_transactions_beside_definitions(false);
}

/// A primary logs rows together with their records for the replicas. The
/// definitions still do not wait for them.
#[test]
fn an_open_transaction_on_a_primary_takes_back_no_definition() {
    open_transactions_beside_definitions(true);
}

fn open_transactions_beside_definitions(primary: bool) {
    let directory = tempfile::tempdir().expect("directory");
    let files = directory.path().join("server");
    std::fs::create_dir(&files).expect("directory");
    let rt = open(&files.join("order.rdb"), primary);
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
        let rt = open(&killed.join("order.rdb"), primary);
        assert!(is_tree(&rt, &format!("g_{name}"), "theirs"), "{what}");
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
    for primary in [false, true] {
        rollback_beside_rows(primary);
    }
}

fn rollback_beside_rows(primary: bool) {
    let directory = tempfile::tempdir().expect("directory");
    let files = directory.path().join("server");
    std::fs::create_dir(&files).expect("directory");
    let rt = open(&files.join("others.rdb"), primary);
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
    let rt = open(&killed.join("others.rdb"), primary);
    assert_eq!(model(&rt), before);
    let rows = run(&rt, 2, "SELECT id FROM fresh").result.records;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].get("id"), Some(&Value::Integer(2)));
}
