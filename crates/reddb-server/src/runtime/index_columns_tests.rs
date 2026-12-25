//! An index on a name that is a keyword (`B-500`): new ones, and those that an
//! older version stored in capitals. `("LEVEL")` in quotes stores the same
//! definition as `(level)` did there.

use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use reddb_types::Value;

use crate::api::RedDBOptions;
use crate::storage::StorageDeployPreset;
use crate::RedDBRuntime;

const METHODS: [&str; 2] = ["HASH", "BTREE"];

fn open(path: &Path, on_disk: bool) -> RedDBRuntime {
    let options = RedDBOptions::persistent(path).with_memory_budget(64 * 1024 * 1024);
    let options = if on_disk {
        options.with_bounded_disk_residency(true)
    } else {
        options
            .with_storage_profile(StorageDeployPreset::Serverless.selection())
            .expect("profile")
    };
    let runtime = RedDBRuntime::with_options(options).expect("runtime");
    run(&runtime, "SET CONFIG runtime.result_cache.enabled = false");
    runtime
}

fn in_memory() -> RedDBRuntime {
    RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime")
}

fn run(runtime: &RedDBRuntime, sql: &str) {
    runtime
        .execute_query(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
}

/// The numbers `no` of the rows that `condition` finds.
fn found(runtime: &RedDBRuntime, condition: &str) -> Vec<i64> {
    let sql = format!("SELECT no FROM t WHERE {condition}");
    let result = runtime
        .execute_query(&sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
    let mut numbers: Vec<i64> = result
        .result
        .records
        .iter()
        .map(|record| record.get("no").and_then(Value::as_integer).expect("no"))
        .collect();
    numbers.sort_unstable();
    numbers
}

fn uses_the_index(runtime: &RedDBRuntime, condition: &str) -> bool {
    let sql = format!("EXPLAIN SELECT no FROM t WHERE {condition}");
    let plan = runtime
        .execute_query(&sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
    plan.result
        .records
        .iter()
        .any(|row| matches!(row.get("op"), Some(Value::Text(op)) if op.contains("index_seek")))
}

fn columns(runtime: &RedDBRuntime) -> Vec<String> {
    let index = runtime.index_store_ref().list_indices("t");
    assert_eq!(index.len(), 1, "one index");
    index[0].columns.clone()
}

fn requires_rebuild(runtime: &RedDBRuntime) -> bool {
    let sql = "SELECT * FROM red.indices WHERE collection = 't' AND name = 'i'";
    let records = runtime.execute_query(sql).expect(sql).result.records;
    assert_eq!(records.len(), 1, "{sql}");
    records[0].get("requires_rebuild") == Some(&Value::Boolean(true))
}

fn document(no: i64, level: &str) -> String {
    format!(
        "INSERT INTO t DOCUMENT VALUES ({{\"no\":{no},\"code\":\"c\",\"level\":\"{level}\",\
         \"meta\":{{\"level\":\"{level}\"}}}})"
    )
}

#[test]
fn a_unique_index_of_documents_refuses_duplicates() {
    for method in METHODS {
        for column in [
            "level",
            "LEVEL",
            "\"level\"",
            "code, level",
            "level, code",
            "meta.level",
        ] {
            let what = format!("{method} ({column})");
            let runtime = in_memory();
            run(&runtime, "CREATE DOCUMENT t");
            run(&runtime, &document(1, "a"));
            run(
                &runtime,
                &format!("CREATE UNIQUE INDEX i ON t ({column}) USING {method}"),
            );
            assert!(
                runtime.execute_query(&document(2, "a")).is_err(),
                "{what}: a duplicate was stored"
            );
            run(&runtime, &document(3, "b"));
            assert_eq!(found(&runtime, "level = 'b'"), [3], "{what}");
            assert_eq!(found(&runtime, "no > 0"), [1, 3], "{what}");
        }
    }
}

#[test]
fn on_conflict_finds_the_index_of_a_keyword() {
    for method in METHODS {
        for target in ["level", "LEVEL", "\"level\""] {
            let runtime = in_memory();
            run(&runtime, "CREATE DOCUMENT t");
            run(
                &runtime,
                &format!("CREATE UNIQUE INDEX i ON t (level) USING {method}"),
            );
            run(&runtime, &document(1, "a"));
            run(
                &runtime,
                &format!("{} ON CONFLICT ({target}) DO NOTHING", document(2, "a")),
            );
            assert_eq!(found(&runtime, "no > 0"), [1], "{method} ({target})");
        }
    }
}

#[test]
fn a_unique_index_is_refused_while_documents_share_a_value() {
    for method in METHODS {
        let runtime = in_memory();
        run(&runtime, "CREATE DOCUMENT t");
        run(&runtime, &document(1, "a"));
        run(&runtime, &document(2, "a"));
        let error = runtime
            .execute_query(&format!(
                "CREATE UNIQUE INDEX i ON t (level) USING {method}"
            ))
            .expect_err("duplicates")
            .to_string();
        assert!(error.contains("share the same (level) key"), "{error}");
    }
}

#[test]
fn queries_use_an_index_on_a_keyword() {
    for method in METHODS {
        let runtime = in_memory();
        run(&runtime, "CREATE DOCUMENT t");
        for no in 0..50 {
            run(&runtime, &document(no, &format!("v{no}")));
        }
        run(
            &runtime,
            &format!("CREATE INDEX i ON t (level) USING {method}"),
        );
        for condition in ["level = 'v7'", "LEVEL = 'v7'", "\"level\" = 'v7'"] {
            assert!(uses_the_index(&runtime, condition), "{method}: {condition}");
            assert_eq!(found(&runtime, condition), [7], "{method}: {condition}");
        }
    }
}

/// A folder of an older version, with an index on `level` stored as `LEVEL`.
fn old_folder(path: &Path, on_disk: bool, index: &str, method: &str, levels: &[&str]) {
    let runtime = open(path, on_disk);
    run(&runtime, "CREATE DOCUMENT t");
    run(&runtime, &format!("CREATE {index} USING {method}"));
    for (no, level) in levels.iter().enumerate() {
        run(&runtime, &document(no as i64, level));
    }
    runtime.checkpoint().expect("checkpoint");
}

#[test]
fn an_index_stored_in_capitals_is_repaired_at_the_start() {
    for on_disk in [true, false] {
        for method in METHODS {
            for (index, name) in [
                ("UNIQUE INDEX i ON t (\"LEVEL\")", vec!["level"]),
                ("INDEX i ON t (\"LEVEL\")", vec!["level"]),
                (
                    "UNIQUE INDEX i ON t (code, \"LEVEL\")",
                    vec!["code", "level"],
                ),
            ] {
                let what = format!("{index} {method}, on disk: {on_disk}");
                let dir = tempfile::tempdir().expect("tempdir");
                let path = dir.path().join("data.rdb");
                old_folder(&path, on_disk, index, method, &["a", "b", "c"]);
                // The second start finds a right index.
                for start in 1..=2 {
                    let runtime = open(&path, on_disk);
                    assert_eq!(columns(&runtime), name, "{what}, start {start}");
                    assert_eq!(found(&runtime, "level = 'b'"), [1], "{what}");
                    if index.starts_with("UNIQUE") {
                        assert!(
                            runtime.execute_query(&document(9, "a")).is_err(),
                            "{what}, start {start}: a duplicate was stored"
                        );
                    } else {
                        assert!(uses_the_index(&runtime, "level = 'b'"), "{what}");
                    }
                    assert_eq!(found(&runtime, "no >= 0"), [0, 1, 2], "{what}");
                }
            }
        }
    }
}

#[test]
fn an_old_index_is_repaired_once_its_duplicates_are_gone() {
    for on_disk in [true, false] {
        for method in METHODS {
            let what = format!("{method}, on disk: {on_disk}");
            let dir = tempfile::tempdir().expect("tempdir");
            let path = dir.path().join("data.rdb");
            let index = "UNIQUE INDEX i ON t (\"LEVEL\")";
            old_folder(&path, on_disk, index, method, &["a", "b", "a"]);

            let runtime = open(&path, on_disk);
            assert_eq!(columns(&runtime), ["LEVEL"], "{what}");
            assert!(requires_rebuild(&runtime), "{what}");
            assert_eq!(found(&runtime, "level = 'a'"), [0, 2], "{what}");
            run(&runtime, &document(3, "c"));
            run(&runtime, "DELETE FROM t WHERE no = 2");
            drop(runtime);

            let runtime = open(&path, on_disk);
            assert_eq!(columns(&runtime), ["level"], "{what}");
            assert!(!requires_rebuild(&runtime), "{what}");
            assert!(runtime.execute_query(&document(4, "a")).is_err(), "{what}");
            assert!(uses_the_index(&runtime, "level = 'a'"), "{what}");
            assert_eq!(found(&runtime, "level = 'a'"), [0], "{what}");
            assert_eq!(found(&runtime, "no >= 0"), [0, 1, 3], "{what}");
        }
    }
}

/// `"LEVEL"` in quotes is a name like any other.
#[test]
fn an_index_on_a_field_in_capitals_stays() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("data.rdb");
    let insert = |no: i64, field: &str| {
        format!("INSERT INTO t DOCUMENT VALUES ({{\"no\":{no},\"{field}\":\"a\"}})")
    };
    let runtime = open(&path, true);
    run(&runtime, "CREATE DOCUMENT t");
    run(
        &runtime,
        "CREATE UNIQUE INDEX i ON t (\"LEVEL\") USING HASH",
    );
    drop(runtime);
    // No row says which name is right.
    let runtime = open(&path, true);
    assert_eq!(columns(&runtime), ["LEVEL"]);
    run(&runtime, &insert(1, "level"));
    run(&runtime, &insert(2, "LEVEL"));
    drop(runtime);
    let runtime = open(&path, true);
    assert_eq!(columns(&runtime), ["LEVEL"]);
    run(&runtime, &insert(3, "level"));
    assert!(runtime.execute_query(&insert(4, "LEVEL")).is_err());
}

fn copy_folder(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).expect("folder");
    for entry in std::fs::read_dir(from).expect("list files") {
        let entry = entry.expect("entry");
        let target = to.join(entry.file_name());
        if entry.file_type().expect("file type").is_dir() {
            copy_folder(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), target).expect("copy");
        }
    }
}

/// The files as a kill during the repair would leave them.
#[test]
fn a_kill_during_the_repair_loses_no_index() {
    for method in METHODS {
        let dir = tempfile::tempdir().expect("tempdir");
        let (live, killed) = (dir.path().join("live"), dir.path().join("killed"));
        std::fs::create_dir_all(&live).expect("folder");
        let index = "UNIQUE INDEX i ON t (\"LEVEL\")";
        let runtime = open(&live.join("data.rdb"), true);
        run(&runtime, "CREATE DOCUMENT t");
        run(&runtime, &format!("CREATE {index} USING {method}"));
        for (no, level) in ["a", "b", "c"].into_iter().enumerate() {
            run(&runtime, &document(no as i64, level));
        }
        runtime.checkpoint().expect("checkpoint");
        let copied = Arc::new(AtomicBool::new(false));
        let hook = {
            let (live, killed, copied) = (live.clone(), killed.clone(), Arc::clone(&copied));
            move || {
                if !copied.swap(true, Ordering::SeqCst) {
                    copy_folder(&live, &killed);
                }
            }
        };
        *runtime.index_store_ref().before_build.lock() = Some(Arc::new(hook));
        runtime.repair_keyword_indexes();
        *runtime.index_store_ref().before_build.lock() = None;
        assert!(copied.load(Ordering::SeqCst), "{method}: not built");

        let after_kill = open(&killed.join("data.rdb"), true);
        for (what, runtime) in [("live", &runtime), ("killed", &after_kill)] {
            assert_eq!(columns(runtime), ["level"], "{method}, {what}");
            assert!(
                runtime.execute_query(&document(4, "a")).is_err(),
                "{method}, {what}: a duplicate was stored"
            );
            assert_eq!(found(runtime, "level = 'b'"), [1], "{method}, {what}");
            assert_eq!(found(runtime, "no >= 0"), [0, 1, 2], "{method}, {what}");
        }
    }
}
