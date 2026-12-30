use std::ffi::OsStr;
use std::fs;
use std::path::{Path, PathBuf};

use reddb_server::replication::primary::PrimaryReplication;
use reddb_server::RedDBRuntime;

pub struct TempDataPath {
    _dir: tempfile::TempDir,
    path: PathBuf,
}

impl TempDataPath {
    #[allow(dead_code)]
    pub fn path(&self) -> &Path {
        &self.path
    }
}

impl std::ops::Deref for TempDataPath {
    type Target = Path;
    fn deref(&self) -> &Path {
        &self.path
    }
}

impl AsRef<Path> for TempDataPath {
    fn as_ref(&self) -> &Path {
        &self.path
    }
}

impl AsRef<OsStr> for TempDataPath {
    fn as_ref(&self) -> &OsStr {
        self.path.as_os_str()
    }
}

pub fn temp_data_path(name: &str) -> TempDataPath {
    let dir = tempfile::Builder::new()
        .prefix(&format!("reddb-test-{name}-"))
        .tempdir()
        .expect("temp dir");
    let path = dir.path().join(format!("{name}.rdb"));
    TempDataPath { _dir: dir, path }
}

#[allow(dead_code)]
pub fn cleanup(data_path: &Path) {
    let _ = fs::remove_file(data_path);
    let _ = fs::remove_file(PrimaryReplication::slot_path_for(data_path));
    let _ =
        fs::remove_file(reddb_server::replication::primary::LogicalWalSpool::path_for(data_path));
    let _ = fs::remove_dir_all(PrimaryReplication::primary_replica_root_for(data_path));
    let _ = fs::remove_dir_all(reddb_file::layout::serverless_root(data_path));
    reddb_file::cleanup_rebootstrap_artifacts(data_path);
}

#[allow(dead_code)]
pub fn show_config_value(runtime: &RedDBRuntime, key: &str) -> String {
    let config = runtime
        .execute_query(&format!("SHOW CONFIG {key}"))
        .unwrap_or_else(|err| panic!("show config {key}: {err:?}"));
    config
        .result
        .records
        .first()
        .and_then(|record| record.get("value"))
        .map(|value| format!("{value:?}"))
        .unwrap_or_default()
}
