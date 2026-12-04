use reddb_server::{RedDBOptions, RedDBRuntime, StorageDeployPreset};
use reddb_types::Value;

#[test]
fn declared_columns_round_trip_with_native_values_after_insert_and_update() {
    let directory = tempfile::tempdir().expect("temporary database");
    let path = directory.path().join("declared.rdb");
    let open = || {
        let options = RedDBOptions::persistent(&path)
            .with_storage_profile(StorageDeployPreset::PrimaryReplicaDev.selection())
            .expect("paged profile");
        RedDBRuntime::with_options(options).expect("open database")
    };
    {
        let db = open();
        db.execute_query("CREATE TABLE assets (id INTEGER PRIMARY KEY, token UUID UNIQUE, mac MACADDR, amount DECIMAL_TEXT, link ROWREF)")
            .expect("create table");
        db.execute_query("INSERT INTO assets (id, token, mac, amount, link) VALUES (1, '00112233-4455-6677-8899-aabbccddeeff', '01:23:45:67:89:ab', '9007199254740993.0100', 'row:other:42')")
            .expect("insert typed literals");
        db.execute_query_with_params(
            "UPDATE assets SET mac = $1 WHERE id = 1",
            &[Value::text("de:ad:be:ef:00:42")],
        )
        .expect("update with a text parameter");
        assert!(db
            .execute_query("UPDATE assets SET token = 'invalid' WHERE id = 1")
            .is_err());
        db.checkpoint().expect("persist the row and indexes");
    }
    let db = open();
    for predicate in [
        "token = '00112233-4455-6677-8899-aabbccddeeff'",
        "mac = 'DE:AD:BE:EF:00:42'",
        "link = 'row:other:42'",
    ] {
        let sql = format!("SELECT id FROM assets WHERE {predicate}");
        let found = db
            .execute_query(&sql)
            .expect("text literal lookup")
            .result
            .records;
        assert_eq!(found.len(), 1, "{predicate}");
    }
    let rows = db
        .execute_query("SELECT token, mac, amount, link FROM assets WHERE id = 1")
        .expect("read after reopen")
        .result
        .records;
    assert_eq!(rows.len(), 1);
    let row = &rows[0];
    assert_eq!(
        row.get("token"),
        Some(&Value::Uuid(
            0x00112233445566778899aabbccddeeff_u128.to_be_bytes()
        ))
    );
    assert_eq!(
        row.get("mac"),
        Some(&Value::MacAddr([0xde, 0xad, 0xbe, 0xef, 0, 0x42]))
    );
    assert_eq!(
        row.get("amount"),
        Some(&Value::DecimalText("9007199254740993.0100".into()))
    );
    assert_eq!(row.get("link"), Some(&Value::RowRef("other".into(), 42)));
    assert!(db
        .execute_query(
            "INSERT INTO assets (id, token) VALUES (2, '00112233445566778899AABBCCDDEEFF')"
        )
        .is_err());
}
