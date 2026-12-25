//! An index must give the same answers whenever it was created: before,
//! between or after the rows (`B-404`). Every table here has a twin without an
//! index that shows the right answer.

use std::path::Path;
use std::sync::{mpsc, Arc};
use std::time::Duration;

use reddb_types::Value;

use crate::api::RedDBOptions;
use crate::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
use crate::storage::{EntityId, StorageDeployPreset};
use crate::RedDBRuntime;

/// Where a database keeps its indexes.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Indexes {
    InMemory,
    OnDisk,
}

const PLACES: [Indexes; 2] = [Indexes::InMemory, Indexes::OnDisk];

fn open(path: &Path, indexes: Indexes) -> RedDBRuntime {
    let options = RedDBOptions::persistent(path).with_memory_budget(64 * 1024 * 1024);
    let options = match indexes {
        Indexes::InMemory => options
            .with_storage_profile(StorageDeployPreset::Serverless.selection())
            .expect("profile"),
        Indexes::OnDisk => options.with_bounded_disk_residency(true),
    };
    RedDBRuntime::with_options(options).expect("runtime")
}

fn run(runtime: &RedDBRuntime, sql: &str) {
    runtime
        .execute_query(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
}

/// Every record as text, in the order of the answer.
fn answer(runtime: &RedDBRuntime, sql: &str) -> Vec<String> {
    let result = runtime
        .execute_query(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
    let fields = ["id", "v", "g", "n", "s", "low", "high"];
    let records = result.result.records.iter();
    records
        .map(|record| format!("{:?}", fields.map(|name| record.get(name).cloned())))
        .collect()
}

fn ids(runtime: &RedDBRuntime, sql: &str) -> Vec<i64> {
    let result = runtime
        .execute_query(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
    let records = result.result.records.iter();
    let mut ids: Vec<i64> = records
        .filter_map(|record| record.get("id").and_then(Value::as_integer))
        .collect();
    ids.sort_unstable();
    ids
}

/// Runs `sql` on the table with an index, `x_…`, and on its twin, `p_…`.
fn both(runtime: &RedDBRuntime, name: &str, sql: &str) {
    for twin in ["x", "p"] {
        run(runtime, &sql.replace("{t}", &format!("{twin}_{name}")));
    }
}

fn insert(runtime: &RedDBRuntime, name: &str, rows: std::ops::Range<i64>) {
    let rows: Vec<String> = rows
        .map(|id| format!("({id}, {}, {})", id * 10, id % 3))
        .collect();
    if !rows.is_empty() {
        let sql = format!("INSERT INTO {{t}} (id, v, g) VALUES {}", rows.join(", "));
        both(runtime, name, &sql);
    }
}

fn assert_same(runtime: &RedDBRuntime, name: &str, when: &str) {
    for condition in [
        "v = 50",
        "v IN (50)",
        "v IN (0, 50, 70, 5000)",
        "v = 0 OR v = 50 OR v = 5000",
        "v < 25",
        "v <= 10",
        "v > 65",
        "v >= 0",
        "v BETWEEN 5 AND 75",
        "v IN (20, 50, 5000) AND g = 2",
        "v > 15 AND g = 2",
        "v IN (0, 50) OR v > 65",
        "v NOT IN (0, 50)",
        "v IN (SELECT v FROM wanted)",
    ] {
        for select in [
            "SELECT id, v FROM {t} WHERE {c} ORDER BY id",
            "SELECT v FROM {t} WHERE {c} ORDER BY v",
            "SELECT v FROM {t} WHERE {c} ORDER BY v DESC LIMIT 2",
            "SELECT COUNT(*) AS n, SUM(v) AS s, MIN(v) AS low, MAX(v) AS high FROM {t} WHERE {c}",
            "SELECT v, COUNT(*) AS n FROM {t} WHERE {c} GROUP BY v ORDER BY v",
        ] {
            let sql = select.replace("{c}", condition);
            let of = |twin: &str| {
                let sql = sql.replace("{t}", &format!("{twin}_{name}"));
                answer(runtime, &sql)
            };
            assert_eq!(of("x"), of("p"), "{name}, {when}: {sql}");
        }
    }
    for sql in [
        "SELECT id, v FROM {t} ORDER BY v LIMIT 3",
        "SELECT id, v FROM {t} ORDER BY v DESC LIMIT 3",
        "SELECT MIN(v) AS low, MAX(v) AS high FROM {t}",
        "SELECT t.id AS id FROM wanted w JOIN {t} t ON t.v = w.v ORDER BY id",
    ] {
        let of = |twin: &str| answer(runtime, &sql.replace("{t}", &format!("{twin}_{name}")));
        assert_eq!(of("x"), of("p"), "{name}, {when}: {sql}");
    }
}

#[test]
fn an_index_answers_right_before_between_and_after_the_rows() {
    for indexes in PLACES {
        let directory = tempfile::tempdir().expect("directory");
        let path = directory.path().join("order.rdb");
        let runtime = open(&path, indexes);
        run(&runtime, "SET CONFIG runtime.result_cache.enabled = false");
        run(&runtime, "CREATE TABLE wanted (v INTEGER)");
        run(
            &runtime,
            "INSERT INTO wanted (v) VALUES (0), (50), (70), (5000)",
        );
        let mut names = Vec::new();
        for (kind, unique, method) in [
            ("btree", "", "USING BTREE"),
            ("unique", "UNIQUE", ""),
            ("hash", "", "USING HASH"),
        ] {
            for (order, before) in [("first", 0), ("between", 4), ("last", 8)] {
                let name = format!("{kind}_{order}");
                both(
                    &runtime,
                    &name,
                    "CREATE TABLE {t} (id INTEGER, v INTEGER, g INTEGER)",
                );
                insert(&runtime, &name, 0..before);
                let sql = format!("CREATE {unique} INDEX i_{name} ON x_{name} (v) {method}");
                run(&runtime, &sql);
                assert_eq!(
                    runtime
                        .index_store_ref()
                        .sorted
                        .has_index(&format!("x_{name}"), "v"),
                    indexes == Indexes::InMemory && kind != "hash",
                    "{indexes:?} {name}: only an index in memory keeps its keys there"
                );
                insert(&runtime, &name, before..8);
                assert_same(&runtime, &name, "after the inserts");

                both(&runtime, &name, "UPDATE {t} SET v = 5000 WHERE id = 1");
                both(&runtime, &name, "DELETE FROM {t} WHERE id = 0");
                assert_same(&runtime, &name, "after an update and a delete");
                names.push(name);
            }
        }
        let writes = [
            "UPDATE {t} SET g = 7 WHERE v IN (50, 5000)",
            "UPDATE {t} SET g = 8 WHERE v > 65",
            "DELETE FROM {t} WHERE v < 25",
            "DELETE FROM {t} WHERE v = 40 OR v = 50",
        ];
        for name in &names[..3] {
            for sql in writes {
                both(&runtime, name, sql);
                assert_same(&runtime, name, sql);
            }
        }
        runtime.checkpoint().expect("checkpoint");
        drop(runtime);

        let runtime = open(&path, indexes);
        run(&runtime, "SET CONFIG runtime.result_cache.enabled = false");
        for name in &names {
            assert_same(&runtime, name, "after a restart");
            insert(&runtime, name, 20..23);
            for sql in writes {
                both(&runtime, name, sql);
                assert_same(&runtime, name, sql);
            }
        }
    }
}

/// Rows on disk and rows in memory, and a reader that starts while the index is
/// created. Only `CONCURRENTLY` lets it read at that moment; otherwise it waits.
#[test]
fn an_index_answers_right_for_rows_that_were_on_disk() {
    for indexes in PLACES {
        let directory = tempfile::tempdir().expect("directory");
        let path = directory.path().join("cold.rdb");
        let kinds = [
            ("btree", "INDEX", ""),
            ("unique", "UNIQUE INDEX", ""),
            ("hash", "INDEX", "USING HASH"),
            ("concurrently", "INDEX CONCURRENTLY", ""),
        ];
        let runtime = open(&path, indexes);
        run(&runtime, "CREATE TABLE wanted (v INTEGER)");
        run(
            &runtime,
            "INSERT INTO wanted (v) VALUES (0), (50), (70), (5000)",
        );
        for (name, _, _) in kinds {
            both(
                &runtime,
                name,
                "CREATE TABLE {t} (id INTEGER, v INTEGER, g INTEGER)",
            );
            insert(&runtime, name, 0..6);
        }
        runtime.checkpoint().expect("checkpoint");
        drop(runtime);

        let runtime = open(&path, indexes);
        run(&runtime, "SET CONFIG runtime.result_cache.enabled = false");
        for (name, index, method) in kinds {
            insert(&runtime, name, 6..8);
            let (started, readers) = mpsc::channel();
            let started = std::sync::Mutex::new(started);
            let reader = runtime.clone();
            *runtime.index_store_ref().before_build.lock() = Some(Arc::new(move || {
                let reader = reader.clone();
                let handle =
                    std::thread::spawn(move || assert_same(&reader, name, "during CREATE INDEX"));
                for _ in 0..30 {
                    if handle.is_finished() {
                        break;
                    }
                    std::thread::sleep(Duration::from_millis(10));
                }
                started.lock().unwrap().send(handle).unwrap();
            }));
            run(
                &runtime,
                &format!("CREATE {index} i_{name} ON x_{name} (v) {method}"),
            );
            *runtime.index_store_ref().before_build.lock() = None;
            let readers: Vec<_> = readers.try_iter().collect();
            assert!(!readers.is_empty(), "{indexes:?} {name}: no reader started");
            for reader in readers {
                reader.join().expect("reader");
            }
            assert_same(&runtime, name, "after CREATE INDEX");
            insert(&runtime, name, 8..10);
            for sql in [
                "UPDATE {t} SET v = 5000 WHERE id = 1",
                "DELETE FROM {t} WHERE v IN (0, 20, 60)",
                "UPDATE {t} SET g = 7 WHERE v > 65",
            ] {
                both(&runtime, name, sql);
                assert_same(&runtime, name, sql);
            }
        }
    }
}

#[test]
fn an_index_replaced_under_its_name_leaves_no_keys_behind() {
    for indexes in PLACES {
        let directory = tempfile::tempdir().expect("directory");
        let path = directory.path().join("replaced.rdb");
        let runtime = open(&path, indexes);
        run(&runtime, "SET CONFIG runtime.result_cache.enabled = false");
        run(&runtime, "CREATE TABLE wanted (v INTEGER)");
        run(&runtime, "INSERT INTO wanted (v) VALUES (0), (50), (5000)");
        let mut names = Vec::new();
        for (old, first) in [
            ("btree", "CREATE INDEX i ON {t} (v)"),
            ("concurrently", "CREATE INDEX CONCURRENTLY i ON {t} (v)"),
            ("unique", "CREATE UNIQUE INDEX i ON {t} (v)"),
        ] {
            for (new, second) in [
                ("column", "CREATE INDEX i ON {t} (g)"),
                ("columns", "CREATE INDEX i ON {t} (g, v)"),
                ("hash", "CREATE INDEX i ON {t} (v) USING HASH"),
                ("bitmap", "CREATE INDEX i ON {t} (g) USING BITMAP"),
                ("same", "CREATE INDEX i ON {t} (v)"),
            ] {
                let name = format!("{old}_{new}");
                both(
                    &runtime,
                    &name,
                    "CREATE TABLE {t} (id INTEGER, v INTEGER, g INTEGER)",
                );
                insert(&runtime, &name, 0..4);
                for sql in [first, "DROP INDEX i ON {t}", second] {
                    run(&runtime, &sql.replace("{t}", &format!("x_{name}")));
                }
                insert(&runtime, &name, 4..8);
                both(&runtime, &name, "UPDATE {t} SET v = 5000 WHERE id = 1");
                both(&runtime, &name, "DELETE FROM {t} WHERE id = 0");
                assert_same(&runtime, &name, "after the writes");
                names.push(name);
            }
        }
        runtime.checkpoint().expect("checkpoint");
        drop(runtime);
        let runtime = open(&path, indexes);
        run(&runtime, "SET CONFIG runtime.result_cache.enabled = false");
        for name in &names {
            assert_same(&runtime, name, "after a restart");
        }
    }
}

#[test]
fn a_refused_replacement_keeps_the_old_index() {
    for indexes in PLACES {
        let directory = tempfile::tempdir().expect("directory");
        let path = directory.path().join("refused.rdb");
        let runtime = open(&path, indexes);
        run(&runtime, "SET CONFIG runtime.result_cache.enabled = false");
        run(&runtime, "CREATE TABLE wanted (v INTEGER)");
        run(&runtime, "INSERT INTO wanted (v) VALUES (0), (50), (5000)");
        both(
            &runtime,
            "rows",
            "CREATE TABLE {t} (id INTEGER, v INTEGER, g INTEGER)",
        );
        insert(&runtime, "rows", 0..5);
        run(&runtime, "CREATE UNIQUE INDEX i ON x_rows (v)");
        let refused = |runtime: &RedDBRuntime, sql: &str| {
            assert!(runtime.execute_query(sql).is_err(), "{indexes:?}: {sql}");
        };
        // Rows 0 and 3 have the same g.
        refused(&runtime, "CREATE UNIQUE INDEX i ON x_rows (g)");
        let old_index_works = |runtime: &RedDBRuntime, when: &str| {
            // `idx_id` is there too: the server creates it by itself.
            let mut named = runtime.index_store_ref().list_indices("x_rows");
            named.retain(|index| index.name == "i");
            assert_eq!(named.len(), 1, "{indexes:?} {when}");
            assert_eq!(named[0].columns, ["v"], "{indexes:?} {when}");
            assert!(named[0].unique, "{indexes:?} {when}");
            refused(runtime, "INSERT INTO x_rows (id, v, g) VALUES (99, 20, 1)");
            assert_same(runtime, "rows", when);
        };
        old_index_works(&runtime, "after the refused index");
        insert(&runtime, "rows", 5..8);
        both(&runtime, "rows", "UPDATE {t} SET v = 5000 WHERE id = 1");
        both(&runtime, "rows", "DELETE FROM {t} WHERE id = 0");
        old_index_works(&runtime, "after the writes");
        runtime.checkpoint().expect("checkpoint");
        drop(runtime);
        let runtime = open(&path, indexes);
        run(&runtime, "SET CONFIG runtime.result_cache.enabled = false");
        old_index_works(&runtime, "after a restart");
    }
}

#[test]
fn an_index_answers_right_after_a_commit_and_a_rollback() {
    for indexes in PLACES {
        let directory = tempfile::tempdir().expect("directory");
        let runtime = open(&directory.path().join("transactions.rdb"), indexes);
        run(&runtime, "SET CONFIG runtime.result_cache.enabled = false");
        run(&runtime, "CREATE TABLE wanted (v INTEGER)");
        run(&runtime, "INSERT INTO wanted (v) VALUES (0), (50), (5000)");
        both(
            &runtime,
            "rows",
            "CREATE TABLE {t} (id INTEGER, v INTEGER, g INTEGER)",
        );
        insert(&runtime, "rows", 0..5);
        run(&runtime, "CREATE INDEX i_rows ON x_rows (v)");
        for end in ["ROLLBACK", "COMMIT"] {
            set_current_connection_id(40401);
            run(&runtime, "BEGIN");
            insert(&runtime, "rows", 5..8);
            both(&runtime, "rows", "UPDATE {t} SET v = 5000 WHERE id = 1");
            both(&runtime, "rows", "DELETE FROM {t} WHERE id = 0");
            assert_same(&runtime, "rows", "inside the transaction");
            set_current_connection_id(40402);
            assert_same(&runtime, "rows", "beside the transaction");
            set_current_connection_id(40401);
            run(&runtime, end);
            clear_current_connection_id();
            assert_same(&runtime, "rows", end);
        }
        both(&runtime, "rows", "DELETE FROM {t} WHERE v < 100");
        assert_eq!(ids(&runtime, "SELECT id FROM x_rows"), [1]);
    }
}

#[test]
fn a_row_written_while_its_index_is_created_is_found() {
    for indexes in PLACES {
        let directory = tempfile::tempdir().expect("directory");
        let runtime = open(&directory.path().join("writer.rdb"), indexes);
        run(&runtime, "CREATE TABLE items (id INTEGER, v INTEGER)");
        run(&runtime, "INSERT INTO items (id, v) VALUES (1, 10)");
        let (started, writers) = mpsc::channel();
        let started = std::sync::Mutex::new(started);
        let writer = runtime.clone();
        *runtime.index_store_ref().before_build.lock() = Some(Arc::new(move || {
            let writer = writer.clone();
            let handle = std::thread::spawn(move || {
                run(&writer, "INSERT INTO items (id, v) VALUES (2, 20)");
                run(&writer, "UPDATE items SET v = 30 WHERE id = 1");
            });
            // Long enough for the writer to wait for this index.
            std::thread::sleep(Duration::from_millis(100));
            started.lock().unwrap().send(handle).unwrap();
        }));
        run(&runtime, "CREATE INDEX by_v ON items (v)");
        *runtime.index_store_ref().before_build.lock() = None;
        writers.recv().unwrap().join().expect("writer");
        for (condition, expected) in [
            ("v IN (20, 30)", vec![1, 2]),
            ("v > 15", vec![1, 2]),
            ("v < 15", vec![]),
        ] {
            let sql = format!("SELECT id FROM items WHERE {condition}");
            assert_eq!(ids(&runtime, &sql), expected, "{indexes:?} {condition}");
        }
    }
}

#[test]
fn dropping_one_of_two_indexes_keeps_the_answers_right() {
    for indexes in PLACES {
        let directory = tempfile::tempdir().expect("directory");
        let runtime = open(&directory.path().join("two.rdb"), indexes);
        run(&runtime, "CREATE TABLE items (id INTEGER, v INTEGER)");
        run(
            &runtime,
            "INSERT INTO items (id, v) VALUES (1, 10), (2, 20)",
        );
        // This one stays in memory until the next start.
        run(&runtime, "CREATE INDEX CONCURRENTLY one ON items (v)");
        run(&runtime, "CREATE INDEX two ON items (v)");
        run(&runtime, "INSERT INTO items (id, v) VALUES (3, 30)");
        let right = |expected: &[i64]| {
            for condition in ["v IN (10, 30, 40)", "v > 5 AND v <> 20"] {
                let sql = format!("SELECT id FROM items WHERE {condition}");
                assert_eq!(ids(&runtime, &sql), expected, "{indexes:?} {condition}");
            }
        };
        right(&[1, 3]);
        run(&runtime, "DROP INDEX one ON items");
        run(&runtime, "INSERT INTO items (id, v) VALUES (4, 40)");
        run(&runtime, "UPDATE items SET v = 20 WHERE id = 1");
        right(&[3, 4]);
        run(&runtime, "DROP INDEX two ON items");
        run(&runtime, "DELETE FROM items WHERE id = 3");
        right(&[4]);
    }
}

#[test]
fn an_index_on_documents_finds_later_documents() {
    for indexes in PLACES {
        let directory = tempfile::tempdir().expect("directory");
        let runtime = open(&directory.path().join("documents.rdb"), indexes);
        run(&runtime, "CREATE DOCUMENT docs");
        let add = |id: i64| {
            let body = format!(r#"{{"id":{id},"v":{}}}"#, id * 10);
            run(
                &runtime,
                &format!("INSERT INTO docs DOCUMENT VALUES ({body})"),
            );
        };
        add(1);
        run(&runtime, "CREATE INDEX by_v ON docs (v)");
        add(2);
        for (condition, expected) in [("v IN (10, 20)", vec![1, 2]), ("v > 15", vec![2])] {
            let sql = format!("SELECT id FROM docs WHERE {condition}");
            assert_eq!(ids(&runtime, &sql), expected, "{indexes:?} {condition}");
        }
    }
}

/// A row can change between the index lookup and the read of the row.
#[test]
fn a_row_is_checked_again_after_the_index_lookup() {
    let directory = tempfile::tempdir().expect("directory");
    let runtime = open(&directory.path().join("again.rdb"), Indexes::InMemory);
    run(&runtime, "CREATE TABLE items (id INTEGER, v INTEGER)");
    run(&runtime, "INSERT INTO items (id, v) VALUES (1, 10)");
    run(&runtime, "CREATE INDEX by_v ON items (v)");
    let mut stored: Option<EntityId> = None;
    let store = runtime.db().store();
    store
        .get_collection("items")
        .expect("items")
        .for_each_entity(|row| {
            stored = Some(row.id);
            true
        });
    // The lookup still names the row for a value that it no longer has.
    let sorted = &runtime.index_store_ref().sorted;
    sorted.insert_one("items", "v", &Value::Integer(90), stored.expect("row"));
    for condition in ["v > 50", "v BETWEEN 80 AND 95", "v IN (90, 91)"] {
        let sql = format!("SELECT id FROM items WHERE {condition}");
        assert!(ids(&runtime, &sql).is_empty(), "{condition}");
    }
    assert_eq!(ids(&runtime, "SELECT id FROM items WHERE v < 50"), [1]);
}

/// `v` repeats every 500 rows, so an answer sorted by `v` has equal values.
/// The rows of the two tables have different row ids, and an `UPDATE` writes
/// its rows in the order of those: only `id` puts equal values in one order.
fn insert_repeating(runtime: &RedDBRuntime, name: &str, rows: std::ops::Range<i64>) {
    let rows: Vec<String> = rows
        .map(|id| format!("({id}, {}, {})", id % 500, id % 3))
        .collect();
    let sql = format!("INSERT INTO {{t}} (id, v, g) VALUES {}", rows.join(", "));
    both(runtime, name, &sql);
}

fn assert_same_ranges(runtime: &RedDBRuntime, name: &str, when: &str) {
    for condition in [
        "v BETWEEN 100 AND 149",
        "v < 50",
        "v > 100 AND v <= 180",
        "v >= 430 AND g = 1",
        "v BETWEEN 100 AND 103",
        "v BETWEEN 50 AND 400",
    ] {
        for select in [
            "SELECT id, v, g FROM {t} WHERE {c} ORDER BY id",
            "SELECT id, v FROM {t} WHERE {c} ORDER BY v, id",
            "SELECT id, v FROM {t} WHERE {c} ORDER BY v, id LIMIT 7",
            "SELECT id, v FROM {t} WHERE {c} ORDER BY v DESC, id LIMIT 7 OFFSET 3",
            "SELECT COUNT(*) AS n, SUM(v) AS s FROM {t} WHERE {c}",
        ] {
            let sql = select.replace("{c}", condition);
            let of = |twin: &str| answer(runtime, &sql.replace("{t}", &format!("{twin}_{name}")));
            assert_eq!(of("x"), of("p"), "{name}, {when}: {sql}");
        }
        let count = |twin: &str| {
            let sql = format!("SELECT id FROM {twin}_{name} WHERE {condition} LIMIT 7");
            ids(runtime, &sql).len()
        };
        assert_eq!(count("x"), count("p"), "{name}, {when}: {condition}");
    }
}

/// A range that holds a tenth of the rows is read through the index (`B-610`).
#[test]
fn a_range_with_many_rows_gives_the_rows_of_the_table() {
    for indexes in PLACES {
        let directory = tempfile::tempdir().expect("directory");
        let path = directory.path().join("ranges.rdb");
        let runtime = open(&path, indexes);
        run(&runtime, "SET CONFIG runtime.result_cache.enabled = false");
        let table = "CREATE TABLE {t} (id INTEGER, v INTEGER, g INTEGER)";
        both(&runtime, "many", table);
        run(&runtime, "CREATE INDEX i_many ON x_many (v) USING BTREE");
        for start in [0, 1000, 2000] {
            insert_repeating(&runtime, "many", start..start + 1000);
        }
        assert_same_ranges(&runtime, "many", "before the first checkpoint");
        let writes = [
            "UPDATE {t} SET g = 9 WHERE v BETWEEN 100 AND 149",
            "UPDATE {t} SET v = 120 WHERE v < 20",
            "DELETE FROM {t} WHERE v BETWEEN 140 AND 190",
        ];
        for end in ["ROLLBACK", "COMMIT"] {
            set_current_connection_id(61001);
            run(&runtime, "BEGIN");
            insert_repeating(&runtime, "many", 3000..3400);
            for sql in writes {
                both(&runtime, "many", sql);
            }
            assert_same_ranges(&runtime, "many", "inside the transaction");
            set_current_connection_id(61002);
            assert_same_ranges(&runtime, "many", "beside the transaction");
            set_current_connection_id(61001);
            run(&runtime, end);
            clear_current_connection_id();
            assert_same_ranges(&runtime, "many", end);
        }
        runtime.checkpoint().expect("checkpoint");
        assert_same_ranges(&runtime, "many", "after the checkpoint");
        insert_repeating(&runtime, "many", 4000..4400);
        both(&runtime, "many", "UPDATE {t} SET g = 7 WHERE v < 50");
        both(&runtime, "many", "DELETE FROM {t} WHERE v >= 460");
        assert_same_ranges(&runtime, "many", "rows on disk and in memory");
        drop(runtime);
        let runtime = open(&path, indexes);
        run(&runtime, "SET CONFIG runtime.result_cache.enabled = false");
        assert_same_ranges(&runtime, "many", "after a restart");
    }
}
