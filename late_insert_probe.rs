//! What another connection reads by key while a one-row INSERT waits for the disk.
use crate::runtime::mvcc::set_current_connection_id;
use reddb_types::Value;
use crate::{RedDBOptions, RedDBRuntime};
use std::sync::mpsc::channel;
use std::time::Duration;

#[test]
fn late_insert_probe() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("probe.rdb");
    let open = || {
        let options = RedDBOptions::persistent(&path)
            .with_memory_budget(64 * 1024 * 1024)
            .with_storage_profile(
                crate::storage::profile::StorageDeployPreset::PrimaryReplicaDev.selection(),
            )
            .unwrap();
        crate::storage::RedDB::with_disk_residency_for_qualification(|| {
            RedDBRuntime::with_options(options)
        })
        .unwrap()
    };
    {
        let seed = open();
        seed.execute_query("CREATE TABLE late (id INTEGER PRIMARY KEY, code INTEGER, n INTEGER)")
            .unwrap();
        seed.execute_query("INSERT INTO late (id, code, n) VALUES (1, 10, 0), (2, 20, 0)")
            .unwrap();
        seed.flush().unwrap();
    }
    let runtime = open();
    let (logged, is_logged) = channel();
    let (go_on, may_go_on) = channel::<()>();
    std::thread::scope(|scope| {
        let runtime = &runtime;
        let writer = scope.spawn(move || {
            crate::runtime::FAST_UPDATE_LOGGED.set(Some(Box::new(move || {
                logged.send(()).unwrap();
                let _ = may_go_on.recv_timeout(Duration::from_secs(20));
            })));
            runtime.execute_query_with_params(
                "INSERT INTO late (id, code, n) VALUES ($1, $2, $3)",
                &[Value::Integer(5), Value::Integer(50), Value::Integer(9)],
            )
        });
        is_logged.recv_timeout(Duration::from_secs(20)).expect("one-row way");
        set_current_connection_id(77);
        for (sql, key) in [
            ("SELECT n FROM late WHERE id = $1", 5),
            ("SELECT n FROM late WHERE code = $1", 50),
        ] {
            let answer = runtime.execute_query_with_params(sql, &[Value::Integer(key)]);
            println!(
                "PROBE {sql} -> {:?}",
                answer.map(|a| a.result.records.iter().map(|r| r.get("n").cloned()).collect::<Vec<_>>())
            );
        }
        go_on.send(()).unwrap();
        println!("PROBE insert -> {:?}", writer.join().unwrap().map(|a| a.affected_rows));
    });
}
