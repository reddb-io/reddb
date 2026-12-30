use reddb_mcu::{
    file::{OpenMode, StdVfs, Vfs},
    fixed_file::{FixedCapacityFile, FixedFileState},
    types::Value,
    Database, VfsFile,
};
use std::{fs::OpenOptions, io::Write};

const CAPACITY: u64 = 8 * 1024 * 1024;

#[test]
fn preallocated_file_recovers_and_opens_through_the_canonical_vfs() {
    let directory = tempfile::tempdir().expect("");
    let path = directory.path().join("data.rdb");
    let mut provisioned = OpenOptions::new()
        .create_new(true)
        .read(true)
        .write(true)
        .open(&path)
        .expect("");
    provisioned.set_len(CAPACITY).expect("");
    provisioned.write_all(&[0; 4096]).expect("");

    let file = FixedCapacityFile::open(provisioned, CAPACITY, FixedFileState::Empty).expect("");
    assert_eq!(file.file_len().expect(""), 0);
    file.reserve(0, CAPACITY).expect("");
    assert!(file.reserve(CAPACITY, 1).is_err());

    let mut database = Database::create(file).expect("");
    database
        .query(
            "CREATE TABLE measurements (recorded_at BIGINT NOT NULL, temperature DOUBLE NOT NULL)",
            1,
        )
        .expect("");
    database
        .query(
            "INSERT INTO measurements VALUES (0, 18.5), (1, 19.0), (2, 19.5)",
            2,
        )
        .expect("");
    drop(database);

    let reopened = OpenOptions::new()
        .read(true)
        .write(true)
        .open(&path)
        .expect("");
    let file = FixedCapacityFile::open(reopened, CAPACITY, FixedFileState::Existing).expect("");
    let logical_len = file.file_len().expect("");
    assert!(logical_len < CAPACITY);
    let mut database = Database::open(file).expect("");
    let mut rows = Vec::new();
    database
        .query_stream(
            "SELECT recorded_at, temperature FROM measurements",
            &[],
            &mut |row| {
                rows.push(row.to_vec());
                Ok(true)
            },
        )
        .expect("");
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[2][0], Value::BigInt(2));
    database
        .query("INSERT INTO measurements VALUES (3, 20.0)", 3)
        .expect("");
    drop(database);

    let canonical = StdVfs.open(&path, OpenMode::read_only()).expect("");
    let database = Database::open(canonical).expect("");
    let result = database
        .query_stream("SELECT recorded_at FROM measurements", &[], &mut |_| {
            Ok(true)
        })
        .expect("");
    assert_eq!(result.rows, 4);
}
