use crate::runtime_ext::RuntimeTestExt;
use reddb::{RedDBOptions, RedDBRuntime, StorageDeployPreset};
use reddb_file::file_format::FILE_CAPABILITY_FOREIGN_KEYS;

#[test]
fn foreign_keys_raise_the_reader_floor_only_after_valid_ddl() {
    for paged in [false, true] {
        let directory = tempfile::tempdir().expect("private database directory");
        let path = directory.path().join("keys.rdb");
        let mut options = RedDBOptions::persistent(&path);
        if paged {
            options = options
                .with_storage_profile(StorageDeployPreset::PrimaryReplicaDev.selection())
                .expect("paged profile");
        }
        let floor = |rt: &RedDBRuntime| {
            let db = rt.db();
            let store = db.store();
            if let Some(pager) = store.pager() {
                pager
                    .header()
                    .expect("read the paged superblock")
                    .required_capabilities
                    & FILE_CAPABILITY_FOREIGN_KEYS
                    != 0
            } else {
                let (_, snapshot) = reddb::storage::EmbeddedRdbArtifact::open_with_snapshot(&path)
                    .expect("open embedded container");
                let bytes = snapshot.expect("checkpointed embedded snapshot");
                reddb_file::decode_native_store_header(&bytes).expect("snapshot version")
                    == reddb_file::native_store::FOREIGN_KEY_SNAPSHOT_VERSION
            }
        };
        {
            let rt = RedDBRuntime::with_options(options.clone()).expect("open");
            rt.exec("CREATE TABLE parent (a TEXT, b INT, PRIMARY KEY(a,b))");
            rt.execute_query("CREATE TABLE invalid (x INT, FOREIGN KEY(x) REFERENCES parent(b))")
                .expect_err("parent key must be unique");
            rt.checkpoint().expect("initial snapshot");
            assert!(
                !floor(&rt),
                "ordinary and rejected DDL must leave existing readers compatible"
            );
            rt.exec("CREATE TABLE child (x TEXT, y INT, FOREIGN KEY(x,y) REFERENCES parent(a,b) ON DELETE CASCADE)");
            rt.exec("INSERT INTO parent (a,b) VALUES ('key',2)");
            rt.exec("INSERT INTO child (x,y) VALUES ('key',2),('optional',NULL)");
            assert!(
                floor(&rt),
                "reader floor must already be durable before checkpoint"
            );
            rt.checkpoint().expect("checkpoint rows");
        }
        let rt = RedDBRuntime::with_options(options).expect("reopen with compatible reader");
        assert!(floor(&rt));
        rt.execute_query("UPDATE child SET y=3 WHERE x='key'")
            .expect_err("orphan after reopen");
        let ddl = rt.exec("SHOW CREATE TABLE child");
        assert!(ddl.result.records[0]
            .get("ddl")
            .expect("ddl")
            .to_string()
            .contains("ON DELETE CASCADE"));
        rt.exec("DELETE FROM parent WHERE b=2");
        let rows = rt.exec("SELECT x FROM child");
        assert_eq!(rows.result.records.len(), 1);
        assert_eq!(
            rows.result.records[0].get("x"),
            Some(&reddb_types::Value::text("optional"))
        );
    }
}
