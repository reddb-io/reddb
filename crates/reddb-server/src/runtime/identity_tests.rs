//! The counters of `SERIAL` columns after a time as a replica.

use reddb_types::Value;

use crate::api::RedDBOptions;
use crate::storage::profile::StorageDeployPreset;
use crate::RedDBRuntime;

fn run(runtime: &RedDBRuntime, sql: &str) {
    if let Err(error) = runtime.execute_query(sql) {
        panic!("{sql}: {error}");
    }
}

/// `id` and `x` of every row, sorted by `id`.
fn rows(runtime: &RedDBRuntime) -> Vec<(i64, String)> {
    let answer = runtime.execute_query("SELECT id, x FROM t").expect("rows");
    let records = answer.result.records.iter();
    let mut rows: Vec<_> = records
        .map(|row| {
            let id = match row.get("id") {
                Some(Value::Integer(id) | Value::BigInt(id)) => *id,
                other => panic!("no number: {other:?}"),
            };
            (id, row.get("x").expect("x").plain_text())
        })
        .collect();
    rows.sort();
    rows
}

/// The rows reach a replica, the counter does not (B-1188).
#[test]
fn after_a_time_as_a_replica_the_numbers_go_on_above_the_rows() {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    let new_number = |x: &str| {
        run(&runtime, &format!("INSERT INTO t (x) VALUES ('{x}')"));
        let mut rows = rows(&runtime).into_iter();
        rows.find(|(_, name)| name == x).expect("the new row").0
    };
    let applied = |lsn: u64| {
        let store = runtime.db().store();
        store.set_config_tree("replication", &crate::json!({ "last_applied_lsn": lsn }));
    };
    run(&runtime, "CREATE TABLE t (id SERIAL PRIMARY KEY, x TEXT)");
    run(&runtime, "INSERT INTO t (id, x) VALUES (70, 'given')");
    assert_eq!(new_number("never a replica"), 1);

    run(&runtime, "BEGIN");
    run(
        &runtime,
        "INSERT INTO t (id, x) VALUES (900, 'rolled back')",
    );
    run(&runtime, "ROLLBACK");
    applied(7);
    // A dump takes the right number too, also on a replica.
    let last = |runtime: &RedDBRuntime| runtime.identity_values("t").expect("numbers");
    assert_eq!(last(&runtime), [("id".to_string(), 70)]);
    assert_eq!(new_number("first"), 71);

    // Only the first number compares the counter with the rows.
    run(&runtime, "INSERT INTO t (id, x) VALUES (80, 'given later')");
    assert_eq!(new_number("second"), 72);
    assert_eq!(last(&runtime), [("id".to_string(), 72)]);
    applied(9);
    assert_eq!(new_number("a replica again"), 81);

    // A given value at the end of the type doesn't end the numbers.
    let end = i32::MAX;
    run(
        &runtime,
        &format!("INSERT INTO t (id, x) VALUES ({end}, 'end')"),
    );
    applied(11);
    assert_eq!(new_number("beside the end"), 82);
}

/// A `BTREE` index ends with the highest number, so nobody reads the table.
#[test]
fn an_index_gives_the_highest_number() {
    let directory = tempfile::tempdir().expect("directory");
    let saved = RedDBOptions::persistent(directory.path().join("numbers.rdb"))
        .with_storage_profile(StorageDeployPreset::PrimaryReplicaDev.selection())
        .expect("profile");
    for options in [RedDBOptions::in_memory(), saved.clone()] {
        let open = || RedDBRuntime::with_options(options.clone()).expect("runtime");
        let highest = |runtime: &RedDBRuntime, column: &str| {
            let store = runtime.db().store();
            let indexes = runtime.index_store_ref();
            indexes.highest_whole_number(&store, "t", column)
        };
        let mut runtime = open();
        run(
            &runtime,
            "CREATE TABLE t (id SERIAL PRIMARY KEY, big BIGINT, x TEXT)",
        );
        run(&runtime, "CREATE INDEX t_id ON t (id) USING BTREE");
        run(&runtime, "CREATE INDEX t_big ON t (big) USING BTREE");
        assert_eq!(highest(&runtime, "id"), Some(0));
        for id in [-5, 300, 7] {
            let sql = format!("INSERT INTO t (id, big, x) VALUES ({id}, {id}0000000000, 'given')");
            run(&runtime, &sql);
        }
        assert_eq!(highest(&runtime, "id"), Some(300));
        assert_eq!(highest(&runtime, "big"), Some(3_000_000_000_000));
        assert_eq!(highest(&runtime, "x"), None);
        if options.data_path.is_some() {
            // On disk, after a restart, and newer than the save.
            runtime.checkpoint().expect("checkpoint");
            assert_eq!(highest(&runtime, "id"), Some(300));
            drop(runtime);
            runtime = open();
            assert_eq!(highest(&runtime, "id"), Some(300));
            assert_eq!(highest(&runtime, "big"), Some(3_000_000_000_000));
        }
        run(&runtime, "INSERT INTO t (id, x) VALUES (301, 'later')");
        assert_eq!(highest(&runtime, "id"), Some(301));
        // Only the table tells if an entry can be missing.
        let store = runtime.db().store();
        store.set_config_tree("replication", &crate::json!({ "last_applied_lsn": 3 }));
        runtime.index_store_ref().mark_collection_incomplete("t");
        assert_eq!(highest(&runtime, "id"), None);
        run(&runtime, "INSERT INTO t (x) VALUES ('new')");
        assert_eq!(rows(&runtime).last(), Some(&(302, "new".to_string())));
    }
}
