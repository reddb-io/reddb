//! The index that the server creates by itself for a column `id` has to know
//! every row of the table, also one that was there before the index.

use super::index_store::{IndexMethodKind, RegisteredIndex};
use super::{impl_replica_loop, RedDBRuntime};
use crate::application::ports::RuntimeEntityPort;
use crate::replication::cdc::ChangeRecord;
use crate::replication::logical::{ApplyMode, LogicalChangeApplier};
use crate::replication::ReplicationConfig;
use crate::RedDBOptions;
use reddb_types::Value;
use std::path::Path;
use std::sync::Arc;

/// Of the 300 first rows, of what the tests add, and one that is nowhere.
const SOME_IDS: [i64; 8] = [0, 7, 150, 299, 1_000, 1_001, 1_099, 9_999];

fn run(runtime: &RedDBRuntime, sql: &str) -> u64 {
    let result = runtime.execute_query(sql);
    result
        .unwrap_or_else(|error| panic!("{sql}: {error}"))
        .affected_rows
}

fn numbers(runtime: &RedDBRuntime, sql: &str) -> Vec<Option<i64>> {
    let result = runtime.execute_query(sql).expect(sql).result;
    let column = result.columns.first().expect("a column");
    let rows = result.records.iter();
    rows.map(|row| row.get(column).and_then(Value::as_integer))
        .collect()
}

fn some_rows(ids: std::ops::Range<i64>) -> String {
    let rows: Vec<_> = ids.map(|id| format!("({id}, 0)")).collect();
    format!("INSERT INTO t (id, n) VALUES {}", rows.join(", "))
}

/// Compare every kind of statement with `WHERE id = ...` with a full read.
fn faults(runtime: &RedDBRuntime) -> Vec<String> {
    let all = numbers(runtime, "SELECT id FROM t");
    let mut faults = Vec::new();
    for id in SOME_IDS {
        let expected = all.iter().filter(|found| **found == Some(id)).count();
        let mut compare = |what: &str, found: usize| {
            if found != expected {
                faults.push(format!("{what} id = {id}: {found}, not {expected}"));
            }
        };
        let count = numbers(
            runtime,
            &format!("SELECT COUNT(*) AS c FROM t WHERE id = {id}"),
        );
        compare("COUNT", count[0].expect("a count") as usize);
        compare(
            "SELECT",
            numbers(runtime, &format!("SELECT id FROM t WHERE id = {id}")).len(),
        );
        compare(
            "UPDATE",
            run(runtime, &format!("UPDATE t SET n = n + 1 WHERE id = {id}")) as usize,
        );
        compare(
            "DELETE",
            run(runtime, &format!("DELETE FROM t WHERE id = {id}")) as usize,
        );
    }
    let left = numbers(runtime, "SELECT id FROM t");
    for id in SOME_IDS {
        if left.contains(&Some(id)) {
            faults.push(format!("id = {id} is still there after its DELETE"));
        }
    }
    faults
}

fn has_index(runtime: &RedDBRuntime) -> bool {
    let index = runtime.index_store_ref().find_index_for_column("t", "id");
    index.is_some()
}

/// Rows in memory, and rows that a save moves to the disk.
fn both_modes(path: &Path) -> [(&'static str, RedDBOptions); 2] {
    [
        (
            "memory",
            RedDBOptions::persistent(path.join("memory.rdb")).with_memory_budget(256 << 20),
        ),
        (
            "disk",
            RedDBOptions::persistent(path.join("disk.rdb"))
                .with_memory_budget(64 << 20)
                .with_bounded_disk_residency(true),
        ),
    ]
}

fn open(options: &RedDBOptions) -> RedDBRuntime {
    RedDBRuntime::with_options(options.clone()).expect("runtime")
}

fn follow(primary: &RedDBRuntime, replica: &RedDBRuntime, applier: &LogicalChangeApplier) {
    let log = primary.primary_replication().expect("primary");
    let records = log
        .wal_buffer
        .read_since(applier.last_applied_lsn(), usize::MAX);
    for (_, bytes) in records {
        let record = ChangeRecord::decode(&bytes).expect("record");
        applier
            .apply(&replica.db(), &record, ApplyMode::Replica)
            .expect("apply");
        impl_replica_loop::sync_replicated_change_aux_state(replica, &record);
    }
}

/// A primary with 300 rows, and its replica, which then became the primary. The
/// replica received the rows, but no index that the primary made by itself.
fn promoted_replica(directory: &Path, name: &str, table: &str, bounded: bool) -> RedDBRuntime {
    let options = |name: &str, replication| replicated(directory, name, replication, bounded);
    let primary = open(&options(
        &format!("{name}-primary.rdb"),
        ReplicationConfig::primary(),
    ));
    // An empty replica asks its primary for a copy when it starts.
    drop(open(&options(name, ReplicationConfig::standalone())));
    let replica = open(&options(name, ReplicationConfig::replica("127.0.0.1:1")));
    run(&primary, table);
    run(&primary, &some_rows(0..300));
    follow(&primary, &replica, &LogicalChangeApplier::new(0));
    replica
        .promote_to_primary_in_process("replica", 5, primary.primary_logical_head_lsn())
        .expect("becomes the primary");
    replica
}

fn replicated(
    directory: &Path,
    name: &str,
    replication: ReplicationConfig,
    bounded: bool,
) -> RedDBOptions {
    let options = RedDBOptions::persistent(directory.join(name))
        .with_storage_profile(crate::StorageDeployPreset::PrimaryReplicaSmall.selection())
        .expect("profile")
        .with_replication(replication)
        .with_replica_loop_enabled(false);
    if bounded {
        options
            .with_memory_budget(64 << 20)
            .with_bounded_disk_residency(true)
    } else {
        options
    }
}

#[test]
fn a_replica_that_becomes_the_primary_finds_the_old_rows() {
    let directory = tempfile::tempdir().expect("directory");
    let mut wrong = Vec::new();
    for (at, table) in [
        "CREATE TABLE t (id INTEGER, n INTEGER)",
        "CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER)",
    ]
    .into_iter()
    .enumerate()
    {
        for bounded in [false, true] {
            let name = format!("replica-{at}-{bounded}.rdb");
            let replica = promoted_replica(directory.path(), &name, table, bounded);
            run(&replica, &some_rows(1_000..1_001));
            run(&replica, &some_rows(1_001..1_100));
            let faults = faults(&replica);
            println!("RESULT promoted, bounded {bounded}, {table}: {faults:?}");
            if !faults.is_empty() {
                wrong.push((table, bounded, faults));
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// Rows, no index on `id`, and then another insert, over every way to insert.
#[test]
fn an_insert_into_a_table_with_rows_hides_none_of_them() {
    let directory = tempfile::tempdir().expect("directory");
    let mut wrong = Vec::new();
    let mut cases = 0;
    for (mode, options) in both_modes(directory.path()) {
        let mut runtime = open(&options);
        for before in ["DROP INDEX", "restart", "save", "ADD COLUMN", "RENAME"] {
            for insert in ["one row", "rows", "transaction", "parameters", "columns"] {
                cases += 1;
                match before {
                    "ADD COLUMN" => {
                        run(&runtime, "CREATE TABLE t (n INTEGER)");
                        let rows: Vec<_> = (0..300).map(|n| format!("({n})")).collect();
                        run(
                            &runtime,
                            &format!("INSERT INTO t (n) VALUES {}", rows.join(", ")),
                        );
                        run(&runtime, "ALTER TABLE t ADD COLUMN id INTEGER");
                        run(&runtime, "UPDATE t SET id = n");
                    }
                    "RENAME" => {
                        run(&runtime, "CREATE TABLE t (other INTEGER, n INTEGER)");
                        run(
                            &runtime,
                            &some_rows(0..300).replacen("(id, n)", "(other, n)", 1),
                        );
                        run(&runtime, "ALTER TABLE t RENAME COLUMN other TO id");
                    }
                    _ => {
                        run(&runtime, "CREATE TABLE t (id INTEGER, n INTEGER)");
                        run(&runtime, &some_rows(0..300));
                        assert!(has_index(&runtime), "an empty table gets the index");
                        run(&runtime, "DROP INDEX idx_id ON t");
                    }
                }
                if before == "save" {
                    runtime.flush().expect("save");
                }
                if before == "restart" {
                    drop(runtime);
                    runtime = open(&options);
                }
                assert!(!has_index(&runtime), "{mode}, {before}");
                match insert {
                    "one row" => {
                        run(&runtime, &some_rows(1_000..1_001));
                    }
                    "rows" => {
                        run(&runtime, &some_rows(1_000..1_100));
                    }
                    "transaction" => {
                        run(&runtime, "BEGIN");
                        run(&runtime, &some_rows(1_000..1_100));
                        run(&runtime, "COMMIT");
                    }
                    "parameters" => {
                        for id in 1_000..1_003 {
                            runtime
                                .execute_query_with_params(
                                    "INSERT INTO t (id, n) VALUES ($1, $2)",
                                    &[Value::Integer(id), Value::Integer(0)],
                                )
                                .expect("parameters");
                        }
                    }
                    _ => {
                        let columns = vec!["id".to_string(), "n".to_string()];
                        let rows = (1_000..1_100)
                            .map(|id| vec![Value::Integer(id), Value::Integer(0)])
                            .collect();
                        runtime
                            .create_rows_batch_columnar("t".into(), Arc::new(columns), rows)
                            .expect("columns");
                    }
                }
                let index = has_index(&runtime);
                let store = runtime.index_store_ref();
                let old = store.hash_lookup("t", "idx_id", &7_i64.to_le_bytes());
                let old = old.map(|rows| rows.len());
                let faults = faults(&runtime);
                println!(
                    "RESULT {mode}|{before}|{insert}|{} faults|index {index}, id 7 in it: {old:?}",
                    faults.len()
                );
                if !faults.is_empty() {
                    wrong.push((mode, before, insert, faults));
                }
                run(&runtime, "DROP TABLE t");
            }
        }
    }
    assert_eq!(cases, 50);
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// A database of an earlier version can hold an index with a part of the rows.
/// Every start fills it from the rows again.
#[test]
fn a_start_completes_an_index_that_knows_only_a_part_of_the_rows() {
    let directory = tempfile::tempdir().expect("directory");
    for bounded in [false, true] {
        for saved in [false, true] {
            let name = format!("half-{bounded}-{saved}.rdb");
            let table = "CREATE TABLE t (id INTEGER, n INTEGER)";
            let runtime = promoted_replica(directory.path(), &name, table, bounded);
            // What the first insert did until now.
            let index = RegisteredIndex {
                name: "idx_id".to_string(),
                collection: "t".to_string(),
                columns: vec!["id".to_string()],
                method: IndexMethodKind::Hash,
                unique: false,
            };
            let store = runtime.index_store_ref();
            store
                .create_index(
                    "idx_id",
                    "t",
                    &index.columns,
                    IndexMethodKind::Hash,
                    false,
                    &[],
                )
                .expect("index");
            runtime
                .persist_runtime_index_descriptor(index.clone())
                .expect("stored");
            store.register(index);
            runtime.clear_cached_query_plans();
            run(&runtime, &some_rows(1_000..1_100));
            let old = numbers(&runtime, "SELECT id FROM t WHERE id = 7").len();
            println!("RESULT bounded {bounded}, saved {saved}: before the restart {old} of 1");
            if !bounded {
                assert_eq!(old, 0, "the index knows only the new rows");
            }
            if saved {
                runtime.flush().expect("save");
            }
            drop(runtime);
            let primary = ReplicationConfig::primary();
            let runtime = open(&replicated(directory.path(), &name, primary, bounded));
            assert!(has_index(&runtime), "bounded {bounded}, saved {saved}");
            let faults = faults(&runtime);
            assert!(
                faults.is_empty(),
                "bounded {bounded}, saved {saved}: {faults:#?}"
            );
        }
    }
}

/// An emptied table gets the index again. A statement with parameters that was
/// used before has to keep it, too.
#[test]
fn an_emptied_table_gets_the_index_again() {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    for table in [
        "CREATE TABLE t (id INTEGER, n INTEGER, k INTEGER)",
        "CREATE TABLE t (id INTEGER, n INTEGER, k INTEGER PRIMARY KEY)",
    ] {
        run(&runtime, table);
        let insert = |ids: std::ops::Range<i64>| {
            for id in ids {
                runtime
                    .execute_query_with_params(
                        "INSERT INTO t (id, n, k) VALUES ($1, 0, $2)",
                        &[Value::Integer(id), Value::Integer(id)],
                    )
                    .expect("insert");
            }
        };
        insert(0..5);
        assert!(has_index(&runtime), "{table}");
        run(&runtime, "DROP INDEX idx_id ON t");
        insert(5..10);
        assert!(!has_index(&runtime), "{table}");
        run(&runtime, "TRUNCATE TABLE t");
        insert(0..10);
        assert!(has_index(&runtime), "{table}");
        insert(1_000..1_100);
        let faults = faults(&runtime);
        assert!(faults.is_empty(), "{table}: {faults:#?}");
        run(&runtime, "DROP TABLE t");
    }
}

/// Several clients store the first rows of a table at the same time.
#[test]
fn the_first_rows_of_several_clients_are_all_in_the_index() {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    for _ in 0..20 {
        run(&runtime, "CREATE TABLE t (id INTEGER, n INTEGER)");
        std::thread::scope(|scope| {
            for client in 0..4 {
                let runtime = &runtime;
                scope.spawn(move || {
                    for id in client * 10..client * 10 + 10 {
                        run(runtime, &some_rows(id..id + 1));
                    }
                });
            }
        });
        assert!(has_index(&runtime));
        for id in 0..40 {
            let found = numbers(&runtime, &format!("SELECT id FROM t WHERE id = {id}"));
            assert_eq!(found, [Some(id)]);
        }
        run(&runtime, "DROP TABLE t");
    }
}
