//! A transaction has changed a table when another client drops it, empties it or
//! makes a new table with its name. `COMMIT` leaves nothing of those changes in
//! the files, or the next start would find them.
use std::path::Path;

use reddb_server::replication::ReplicationConfig;
use reddb_server::runtime::mvcc::set_current_connection_id;
use reddb_server::{RedDBOptions, RedDBRuntime};

const MARK: &str = "a-text-that-is-nowhere-else";

fn on(runtime: &RedDBRuntime, client: u64, sql: &str) {
    set_current_connection_id(client);
    if let Err(error) = runtime.execute_query(sql) {
        panic!("{sql}: {error}");
    }
}

fn files_have_the_mark(directory: &Path) -> bool {
    std::fs::read_dir(directory).expect("files").any(|file| {
        let file = file.expect("file");
        if file.file_type().expect("type").is_dir() {
            return files_have_the_mark(&file.path());
        }
        let bytes = std::fs::read(file.path()).expect("read");
        bytes
            .windows(MARK.len())
            .any(|bytes| bytes == MARK.as_bytes())
    })
}

#[test]
fn a_commit_leaves_no_record_of_rows_that_are_gone() {
    const CREATE: &str = "CREATE TABLE t (id INT PRIMARY KEY, name TEXT)";
    let changes: [&[&str]; 4] = [
        &[],
        &["DROP TABLE t"],
        &["TRUNCATE TABLE t"],
        &["DROP TABLE t", CREATE],
    ];
    let mut wrong = Vec::new();
    for primary in [false, true] {
        for write in [
            format!("INSERT INTO t (id, name) VALUES (9, '{MARK}')"),
            format!("UPDATE t SET name = '{MARK}' WHERE id = 1"),
        ] {
            for change in changes {
                let directory = tempfile::tempdir().expect("directory");
                let path = directory.path().join("t.rdb");
                let mut options = RedDBOptions::persistent(path).with_auto_checkpoint(0);
                if primary {
                    options = options.with_replication(ReplicationConfig::primary());
                }
                let runtime = RedDBRuntime::with_options(options).expect("runtime");
                on(&runtime, 2, CREATE);
                on(&runtime, 2, "CREATE TABLE other (id INT PRIMARY KEY)");
                on(&runtime, 2, "INSERT INTO t (id, name) VALUES (1, 'a')");
                on(&runtime, 1, "BEGIN");
                on(&runtime, 1, &write);
                on(&runtime, 1, "INSERT INTO other (id) VALUES (1)");
                for sql in change {
                    on(&runtime, 2, sql);
                }
                // The COMMIT of an UPDATE can be refused: another client removed its row.
                set_current_connection_id(1);
                let committed = runtime.execute_query("COMMIT").is_ok();
                let found = files_have_the_mark(directory.path());
                println!("RESULT RECORD primary {primary}, {change:?}, {write}: committed {committed}, {found}");
                // Without a change the row is there, so the search works.
                if found != change.is_empty() || (found && !committed) {
                    wrong.push(format!("primary {primary}, {change:?}, {write}: {found}"));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}
