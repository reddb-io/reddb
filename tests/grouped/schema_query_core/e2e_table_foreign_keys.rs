use crate::runtime_ext::RuntimeTestExt;
use reddb::{RedDBOptions, RedDBRuntime, StorageDeployPreset};
use reddb_file::file_format::FILE_CAPABILITY_FOREIGN_KEYS;

#[test]
fn foreign_keys_raise_the_reader_floor_only_after_valid_ddl() {
    for paged in [false, true] {
        let directory = tempfile::tempdir().expect("");
        let path = directory.path().join("keys.rdb");
        let mut options = RedDBOptions::persistent(&path);
        if paged {
            options = options
                .with_storage_profile(StorageDeployPreset::PrimaryReplicaDev.selection())
                .expect("");
        }
        let floor = |rt: &RedDBRuntime| {
            let db = rt.db();
            let store = db.store();
            if let Some(pager) = store.pager() {
                pager.header().expect("").required_capabilities & FILE_CAPABILITY_FOREIGN_KEYS != 0
            } else {
                let (_, snapshot) =
                    reddb::storage::EmbeddedRdbArtifact::open_with_snapshot(&path).expect("");
                let bytes = snapshot.expect("");
                reddb_file::decode_native_store_header(&bytes).expect("")
                    == reddb_file::native_store::FOREIGN_KEY_SNAPSHOT_VERSION
            }
        };
        {
            let rt = RedDBRuntime::with_options(options.clone()).expect("");
            rt.exec("CREATE TABLE parent (a TEXT, b INT, PRIMARY KEY(a,b))");
            rt.exec_err("CREATE TABLE invalid (x INT, FOREIGN KEY(x) REFERENCES parent(b))");
            rt.checkpoint().expect("");
            assert!(!floor(&rt));
            rt.exec("CREATE TABLE child (x TEXT, y INT, FOREIGN KEY(x,y) REFERENCES parent(a,b) ON DELETE CASCADE)");
            rt.exec("INSERT INTO parent (a,b) VALUES ('key',2)");
            rt.exec("INSERT INTO child (x,y) VALUES ('key',2),('optional',NULL)");
            assert!(floor(&rt));
            rt.checkpoint().expect("");
        }
        let rt = RedDBRuntime::with_options(options).expect("");
        assert!(floor(&rt));
        rt.exec_err("UPDATE child SET y=3 WHERE x='key'");
        let ddl = rt.exec("SHOW CREATE TABLE child");
        assert!(ddl.result.records[0]
            .get("ddl")
            .expect("")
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
