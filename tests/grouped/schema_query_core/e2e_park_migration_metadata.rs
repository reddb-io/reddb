use crate::runtime_ext::RuntimeTestExt;
use reddb::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;

#[test]
fn park_migration_catalog_commands_survive_cache_hits_and_switching_tables() {
    let runtime = RedDBRuntime::in_memory().unwrap();
    runtime.exec("CREATE TABLE transfer_a (id INT PRIMARY KEY, value TEXT)");
    runtime.exec("CREATE TABLE transfer_b (id INT PRIMARY KEY, other TEXT)");
    for (table, column) in [
        ("transfer_a", "value"),
        ("transfer_a", "value"),
        ("transfer_b", "other"),
        ("transfer_a", "value"),
    ] {
        let described = runtime.exec(&format!("DESCRIBE {table}"));
        assert!(described
            .result
            .records
            .iter()
            .any(|record| record.get("name") == Some(&Value::text(column))));
        let ddl = runtime.exec(&format!("SHOW CREATE TABLE {table}"));
        let Some(Value::Text(text)) = ddl.result.records[0].get("ddl") else {
            panic!("DDL text required")
        };
        assert!(text.contains(table) && text.contains(column), "{text}");
    }
}

#[test]
fn park_migration_implicit_index_survives_reopen_without_another_insert() {
    let directory = tempfile::tempdir().unwrap();
    let options = RedDBOptions::persistent(directory.path().join("data.rdb"));
    {
        let runtime = RedDBRuntime::with_options(options.clone()).unwrap();
        runtime.exec("CREATE TABLE ordinary_data (id INT, value TEXT)");
        runtime.exec("INSERT INTO ordinary_data (id, value) VALUES (8, 'ordinary')");
        runtime.exec("CREATE TABLE transfer_data (id INT PRIMARY KEY, value TEXT)");
        runtime.exec("INSERT INTO transfer_data (id, value) VALUES (7, 'saved')");
    }
    let reopened = RedDBRuntime::with_options(options).unwrap();
    for (table, name) in [
        ("transfer_data", "__pk_idx_transfer_data"),
        ("ordinary_data", "idx_id"),
    ] {
        let indices = reopened.exec(&format!(
            "SELECT * FROM red.indices WHERE collection = '{table}'"
        ));
        assert!(
            indices
                .result
                .records
                .iter()
                .any(|record| record.get("name") == Some(&Value::text(name))),
            "{table}: {:?}",
            indices.result.records
        );
    }
    let rows = reopened.exec("SELECT value FROM transfer_data WHERE id = 7");
    assert_eq!(
        rows.result.records[0].get("value"),
        Some(&Value::text("saved"))
    );
}
