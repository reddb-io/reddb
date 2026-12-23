use super::*;
use crate::storage::backend::{
    HttpBackend, HttpBackendConfig, LocalBackend, NfsBackend, RemoteBackend,
};

fn prefixes(backend: Arc<dyn RemoteBackend>, key: &str) -> [String; 3] {
    let options = RedDBOptions::in_memory().with_remote_backend(backend, key);
    [
        options.default_snapshot_prefix(),
        options.default_wal_archive_prefix(),
        options.default_backup_head_key(),
    ]
}

#[test]
fn backups_stay_in_the_configured_folder_of_a_file_store() {
    let stores: [Arc<dyn RemoteBackend>; 2] = [Arc::new(LocalBackend), Arc::new(NfsBackend)];
    for backend in stores {
        for folder in [
            "/mnt/backups/clusters/dev",
            "red/clusters/dev",
            // Windows: always worked, and must not change.
            "D:/backups/clusters/dev",
            r"D:\backups/clusters/dev",
        ] {
            assert_eq!(
                prefixes(backend.clone(), &format!("{folder}/data.rdb")),
                [
                    format!("{folder}/snapshots/"),
                    format!("{folder}/wal/"),
                    format!("{folder}/manifests/head.json"),
                ],
                "{}",
                backend.name()
            );
        }
    }
}

#[test]
fn keys_of_an_object_store_do_not_change() {
    let backend = Arc::new(HttpBackend::new(HttpBackendConfig::new(
        "https://store.example/",
    )));
    for key in ["/clusters/dev/data.rdb", "clusters/dev/data.rdb"] {
        assert_eq!(
            prefixes(backend.clone(), key),
            [
                "clusters/dev/snapshots/",
                "clusters/dev/wal/",
                "clusters/dev/manifests/head.json",
            ],
            "{key}"
        );
    }
}
