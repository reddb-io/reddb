//! Host-scoped identity and temporary paths for embedded files and diagnostics.

use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::RwLock;

#[cfg(not(target_os = "wasi"))]
pub use std::{env::temp_dir, process::id as instance_id};

#[cfg(target_os = "wasi")]
pub fn temp_dir() -> std::path::PathBuf {
    std::env::var_os("TMPDIR").map_or_else(|| "/tmp".into(), Into::into)
}

/// WASI has isolated instances and no process ID. Keep one identifier for
/// the lifetime of this instance, including across all of its database calls.
#[cfg(target_os = "wasi")]
pub fn instance_id() -> u32 {
    static ID: std::sync::OnceLock<u32> = std::sync::OnceLock::new();
    *ID.get_or_init(|| {
        let mut bytes = [0; 4];
        getrandom::fill(&mut bytes).expect("WASI random_get must be available");
        u32::from_ne_bytes(bytes).max(1)
    })
}

/// Operator override for the scratch directory.
pub const SCRATCH_DIR_ENV: &str = "REDDB_TEMP_DIR";
/// Scratch directory name inside a store's support directory.
pub const SCRATCH_DIR_NAME: &str = "tmp";
const SCRATCH_LOCK_NAME: &str = ".owner.lock";

static SCRATCH_DIR: RwLock<Option<PathBuf>> = RwLock::new(None);

/// Directory for transient engine files: aggregate spill batches, backup and
/// lease staging, control-record downloads. A server claims one on its data
/// volume ([`ScratchDir::claim`]); otherwise `REDDB_TEMP_DIR`, else the system
/// temp dir.
pub fn scratch_dir() -> PathBuf {
    let configured = SCRATCH_DIR
        .read()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .clone();
    match configured.or_else(scratch_dir_from_env) {
        Some(dir) => {
            // Callers create files directly inside; tolerate an operator
            // directory that was removed while the process runs.
            let _ = fs::create_dir_all(&dir);
            dir
        }
        None => temp_dir(),
    }
}

fn scratch_dir_from_env() -> Option<PathBuf> {
    std::env::var_os(SCRATCH_DIR_ENV)
        .filter(|value| !value.is_empty())
        .map(PathBuf::from)
}

/// The scratch directory a server uses for `data_path`: `REDDB_TEMP_DIR`
/// when set, else `<data>.red/tmp` on the data volume.
pub fn server_scratch_dir_for(data_path: &Path) -> PathBuf {
    scratch_dir_from_env()
        .unwrap_or_else(|| crate::layout::support_dir_for(data_path).join(SCRATCH_DIR_NAME))
}

/// Exclusive ownership of a scratch directory for the life of the process.
///
/// Claiming locks the directory, removes whatever a previous process left
/// behind (a crash skips the per-file cleanup), and routes [`scratch_dir`]
/// here. Dropping it restores the previous routing.
#[derive(Debug)]
pub struct ScratchDir {
    path: PathBuf,
    _lock: fs::File,
}

impl ScratchDir {
    pub fn claim(path: impl Into<PathBuf>) -> io::Result<Self> {
        let path = path.into();
        fs::create_dir_all(&path)?;
        let lock = fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(path.join(SCRATCH_LOCK_NAME))?;
        lock.try_lock().map_err(|err| match err {
            fs::TryLockError::WouldBlock => io::Error::new(
                io::ErrorKind::WouldBlock,
                format!(
                    "scratch directory {} is in use by another RedDB process",
                    path.display()
                ),
            ),
            fs::TryLockError::Error(err) => err,
        })?;
        for entry in fs::read_dir(&path)? {
            let entry = entry?;
            if entry.file_name() == SCRATCH_LOCK_NAME {
                continue;
            }
            let stale = entry.path();
            if entry.file_type()?.is_dir() {
                fs::remove_dir_all(&stale)?;
            } else {
                fs::remove_file(&stale)?;
            }
        }
        *SCRATCH_DIR
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(path.clone());
        Ok(Self { path, _lock: lock })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for ScratchDir {
    fn drop(&mut self) {
        let mut slot = SCRATCH_DIR
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if slot.as_deref() == Some(self.path.as_path()) {
            *slot = None;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn claim_removes_leftovers_routes_scratch_and_excludes_a_second_owner() {
        let root = tempfile::tempdir().expect("fixture");
        let dir = root.path().join("store.rdb.red").join(SCRATCH_DIR_NAME);
        fs::create_dir_all(dir.join("reddb-agg-crashed")).expect("leftover dir");
        fs::write(dir.join("reddb-agg-crashed").join("spill_0.bin"), b"x").expect("spill");
        fs::write(dir.join("reddb-json-object-1-2-3.json"), b"{}").expect("staging");

        let claimed = ScratchDir::claim(&dir).expect("claim");
        let left: Vec<_> = fs::read_dir(&dir)
            .expect("list")
            .map(|entry| entry.expect("entry").file_name())
            .collect();
        assert_eq!(left, vec![std::ffi::OsString::from(SCRATCH_LOCK_NAME)]);
        assert_eq!(scratch_dir(), dir);

        let err = ScratchDir::claim(&dir).expect_err("second owner");
        assert_eq!(err.kind(), io::ErrorKind::WouldBlock);

        drop(claimed);
        assert_ne!(scratch_dir(), dir);
        ScratchDir::claim(&dir).expect("reclaim after release");
    }
}
