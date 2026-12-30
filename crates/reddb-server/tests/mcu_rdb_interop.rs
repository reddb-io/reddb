use reddb_engine::query::local_database::PagedLocalDatabase;
use reddb_file::{OpenMode, StdVfs, Vfs};
use reddb_server::{RedDBOptions, RedDBRuntime, StorageDeployPreset};

#[test]
fn canonical_server_reads_mcu_paged_rdb() {
    let directory = tempfile::tempdir().expect("");
    let path = directory.path().join("mcu.rdb");
    let file = StdVfs.open(&path, OpenMode::create_keep()).expect("");
    let mut database = PagedLocalDatabase::create(file).expect("");
    database
        .query(
            "CREATE TABLE measurements (recorded_at BIGINT PRIMARY KEY, temperature TEMPERATURE NOT NULL)",
            1_000,
        )
        .expect("");
    database
        .query(
            "INSERT INTO measurements VALUES \
             (1, CAST('20 C' AS TEMPERATURE)), \
             (2, CAST('68 F' AS TEMPERATURE)), \
             (3, CAST('293.15 K' AS TEMPERATURE))",
            2_000,
        )
        .expect("");
    drop(database.into_inner());

    let options = RedDBOptions::persistent(&path)
        .with_storage_profile(StorageDeployPreset::PrimaryReplicaDev.selection())
        .expect("")
        .with_memory_budget(64 * 1024 * 1024)
        .with_bounded_disk_residency(false)
        .with_read_only(true);
    let runtime = RedDBRuntime::with_options(options).expect("");
    let result = runtime
        .execute_query("SELECT recorded_at, temperature FROM measurements ORDER BY recorded_at")
        .expect("");
    let rows: Vec<_> = result
        .result
        .records
        .iter()
        .map(|row| {
            (
                row.get("recorded_at").expect("").display_string(),
                row.get("temperature").expect("").display_string(),
            )
        })
        .collect();
    assert_eq!(
        rows,
        [
            ("1".into(), "20 C".into()),
            ("2".into(), "68 F".into()),
            ("3".into(), "293.15 K".into()),
        ]
    );
}
