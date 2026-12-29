use reddb_types::encoding::hex;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;
use std::sync::RwLock;

use crate::AtomicU64;
use sha2::{Digest, Sha256};

#[cfg(not(target_os = "wasi"))]
pub use std::{env::temp_dir, process::id as instance_id};

#[cfg(target_os = "wasi")]
pub fn temp_dir() -> std::path::PathBuf {
    std::env::var_os("TMPDIR").map_or_else(|| "/tmp".into(), Into::into)
}

#[cfg(target_os = "wasi")]
pub fn instance_id() -> u32 {
    static ID: std::sync::OnceLock<u32> = std::sync::OnceLock::new();
    *ID.get_or_init(|| {
        let mut bytes = [0; 4];
        getrandom::fill(&mut bytes).expect("WASI random_get must be available");
        u32::from_ne_bytes(bytes).max(1)
    })
}

pub const SCRATCH_DIR_ENV: &str = "REDDB_TEMP_DIR";
pub const SCRATCH_DIR_NAME: &str = "tmp";
pub const SCRATCH_ENTRY_PREFIX: &str = "reddb-";
pub const SCRATCH_MARKER_NAME: &str = ".reddb-scratch";

static SCRATCH_DIR: RwLock<Option<PathBuf>> = RwLock::new(None);
static SCRATCH_LIMIT: AtomicU64 = AtomicU64::new(0);
static SCRATCH_RESERVED: AtomicU64 = AtomicU64::new(0);

pub fn scratch_dir() -> PathBuf {
    let configured = SCRATCH_DIR
        .read()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .clone();
    match configured.or_else(scratch_root_from_env) {
        Some(dir) => {
            let _ = fs::create_dir_all(&dir);
            dir
        }
        None => temp_dir(),
    }
}

fn scratch_root_from_env() -> Option<PathBuf> {
    std::env::var_os(SCRATCH_DIR_ENV)
        .filter(|value| !value.is_empty())
        .map(PathBuf::from)
}

pub fn server_scratch_dir_for(data_path: &Path) -> PathBuf {
    match scratch_root_from_env() {
        Some(root) => scratch_dir_under(&root, data_path),
        None => crate::layout::support_dir_for(data_path).join(SCRATCH_DIR_NAME),
    }
}

fn scratch_dir_under(root: &Path, data_path: &Path) -> PathBuf {
    let absolute = std::path::absolute(data_path).unwrap_or_else(|_| data_path.into());
    let digest = Sha256::digest(absolute.as_os_str().as_encoded_bytes());
    root.join(format!(
        "{SCRATCH_ENTRY_PREFIX}{}",
        hex::encode(&digest[..8])
    ))
}

#[derive(Debug)]
pub struct ScratchReservation(u64);

impl ScratchReservation {
    pub fn reserve(bytes: u64) -> io::Result<Self> {
        let limit = SCRATCH_LIMIT.load(Ordering::Relaxed);
        let mut used = SCRATCH_RESERVED.load(Ordering::Relaxed);
        loop {
            let next = used.saturating_add(bytes);
            if limit != 0 && next > limit {
                return Err(io::Error::other(format!(
                    "scratch space limit reached: {next} bytes requested of {limit} (raise REDDB_TEMP_MAX_BYTES)"
                )));
            }
            match SCRATCH_RESERVED.compare_exchange_weak(
                used,
                next,
                Ordering::AcqRel,
                Ordering::Relaxed,
            ) {
                Ok(_) => return Ok(Self(bytes)),
                Err(actual) => used = actual,
            }
        }
    }
}

impl Drop for ScratchReservation {
    fn drop(&mut self) {
        SCRATCH_RESERVED.fetch_sub(self.0, Ordering::AcqRel);
    }
}

#[derive(Debug)]
pub struct ScratchDir {
    path: PathBuf,
    _lock: fs::File,
}

impl ScratchDir {
    pub fn claim(
        path: impl Into<PathBuf>,
        data_path: &Path,
        max_bytes: Option<u64>,
    ) -> io::Result<Self> {
        let path = std::path::absolute(path.into())?;
        let refuse = |reason: &str| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("refusing scratch directory {}: {reason}", path.display()),
            )
        };
        let existing = match fs::symlink_metadata(&path) {
            Ok(metadata) => Some(metadata),
            Err(err) if err.kind() == io::ErrorKind::NotFound => None,
            Err(err) => return Err(err),
        };
        if let Some(metadata) = &existing {
            if metadata.file_type().is_symlink() {
                return Err(refuse("it is a symlink"));
            }
            if !metadata.is_dir() {
                return Err(refuse("it is not a directory"));
            }
            if let Some(reason) = foreign_owner(metadata) {
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    format!(
                        "refusing scratch directory {}: {reason}; point REDDB_TEMP_DIR at a directory only this user can write",
                        path.display()
                    ),
                ));
            }
        }
        let resolved = |target: &Path| -> io::Result<PathBuf> {
            let absolute = std::path::absolute(target)?;
            for parent in absolute.ancestors().skip(1) {
                if parent.try_exists()? {
                    let suffix = absolute.strip_prefix(parent).expect("ancestor");
                    return Ok(fs::canonicalize(parent)?.join(suffix));
                }
            }
            Ok(absolute)
        };
        let scratch = resolved(&path)?;
        let data = resolved(data_path)?;
        let support = resolved(&crate::layout::support_dir_for(data_path))?;
        if data.starts_with(&scratch) || support.starts_with(&scratch) {
            return Err(refuse("it contains the database"));
        }
        if scratch.starts_with(&support) && scratch != support.join(SCRATCH_DIR_NAME) {
            return Err(refuse("it is inside the store's support directory"));
        }
        if existing.is_some() {
            let mut entries = fs::read_dir(&path)?;
            let has_marker = path.join(SCRATCH_MARKER_NAME).is_file();
            if !has_marker && entries.next().is_some() {
                return Err(refuse(
                    "it is not empty and is not a RedDB scratch directory",
                ));
            }
        } else {
            create_private_dir(&path)?;
        }
        set_private(&path)?;
        let lock = fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(path.join(SCRATCH_MARKER_NAME))?;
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
            let owned = entry
                .file_name()
                .to_str()
                .is_some_and(|name| name.starts_with(SCRATCH_ENTRY_PREFIX));
            if !owned {
                continue;
            }
            if entry.file_type()?.is_dir() {
                fs::remove_dir_all(entry.path())?;
            } else {
                fs::remove_file(entry.path())?;
            }
        }
        *SCRATCH_DIR
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(path.clone());
        SCRATCH_LIMIT.store(max_bytes.unwrap_or(0), Ordering::Relaxed);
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
            SCRATCH_LIMIT.store(0, Ordering::Relaxed);
        }
    }
}

#[cfg(unix)]
fn foreign_owner(metadata: &fs::Metadata) -> Option<String> {
    use std::os::unix::fs::MetadataExt;
    let euid = unsafe { libc::geteuid() };
    #[cfg(target_os = "espidf")]
    let euid = u32::from(euid);
    owner_mismatch(metadata.uid(), euid)
}

#[cfg(not(unix))]
fn foreign_owner(_metadata: &fs::Metadata) -> Option<String> {
    None
}

#[cfg(any(unix, test))]
fn owner_mismatch(owner: u32, euid: u32) -> Option<String> {
    (owner != euid).then(|| format!("it is owned by uid {owner}, not this process (uid {euid})"))
}

pub fn create_private_dir(path: &Path) -> io::Result<()> {
    let mut builder = fs::DirBuilder::new();
    builder.recursive(true);
    #[cfg(unix)]
    std::os::unix::fs::DirBuilderExt::mode(&mut builder, 0o700);
    builder.create(path)
}

fn set_private(path: &Path) -> io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(path, fs::Permissions::from_mode(0o700))?;
    }
    #[cfg(not(unix))]
    let _ = path;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    static CLAIMS: std::sync::Mutex<()> = std::sync::Mutex::new(());

    fn names(dir: &Path) -> Vec<String> {
        let mut names: Vec<_> = fs::read_dir(dir)
            .expect("list")
            .map(|entry| {
                entry
                    .expect("entry")
                    .file_name()
                    .into_string()
                    .expect("utf8")
            })
            .collect();
        names.sort();
        names
    }

    #[test]
    fn claim_removes_only_engine_leftovers_and_excludes_a_second_owner() {
        let _serial = CLAIMS.lock().unwrap_or_else(|e| e.into_inner());
        let root = tempfile::tempdir().expect("fixture");
        let data = root.path().join("store.rdb");
        let dir = crate::layout::support_dir_for(&data).join(SCRATCH_DIR_NAME);
        let first = ScratchDir::claim(&dir, &data, None).expect("first claim");
        drop(first);
        fs::create_dir_all(dir.join("reddb-agg-crashed")).expect("leftover dir");
        fs::write(dir.join("reddb-agg-crashed").join("spill_0.bin"), b"x").expect("spill");
        fs::write(dir.join("reddb-json-object-1-2-3.json"), b"{}").expect("staging");
        fs::write(dir.join("operator-notes.txt"), b"keep").expect("foreign file");

        let claimed = ScratchDir::claim(&dir, &data, None).expect("claim");
        assert_eq!(names(&dir), [SCRATCH_MARKER_NAME, "operator-notes.txt"]);
        assert_eq!(scratch_dir(), dir);
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = fs::metadata(&dir).expect("mode").permissions().mode();
            assert_eq!(mode & 0o777, 0o700);
        }

        let err = ScratchDir::claim(&dir, &data, None).expect_err("second owner");
        assert_eq!(err.kind(), io::ErrorKind::WouldBlock);

        drop(claimed);
        assert_ne!(scratch_dir(), dir);
    }

    #[test]
    fn claim_refuses_the_database_directory_and_its_ancestors() {
        let _serial = CLAIMS.lock().unwrap_or_else(|e| e.into_inner());
        let root = tempfile::tempdir().expect("fixture");
        let volume = root.path().join("volume");
        let data = volume.join("store").join("reddb.rdb");
        fs::create_dir_all(data.parent().unwrap()).expect("store dir");
        fs::write(&data, b"database").expect("database");
        let support = crate::layout::support_dir_for(&data);
        for dir in [
            data.parent().unwrap().to_path_buf(),
            volume.clone(),
            support.clone(),
            support.join("logs"),
            support.join("snapshots").join("nested"),
        ] {
            let err = ScratchDir::claim(&dir, &data, None).expect_err("database directory");
            assert_eq!(err.kind(), io::ErrorKind::InvalidInput, "{err}");
        }
        assert_eq!(fs::read(&data).expect("database kept"), b"database");
    }

    #[test]
    fn claim_refuses_a_shared_directory_with_foreign_files() {
        let _serial = CLAIMS.lock().unwrap_or_else(|e| e.into_inner());
        let root = tempfile::tempdir().expect("fixture");
        let data = root.path().join("db").join("reddb.rdb");
        let shared = root.path().join("shared");
        fs::create_dir_all(&shared).expect("shared");
        fs::write(shared.join("reddb-other-tool.sock"), b"x").expect("foreign");
        let err = ScratchDir::claim(&shared, &data, None).expect_err("foreign dir");
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput, "{err}");
        assert_eq!(names(&shared), ["reddb-other-tool.sock"]);
    }

    #[cfg(unix)]
    #[test]
    fn claim_refuses_a_symlinked_directory() {
        let _serial = CLAIMS.lock().unwrap_or_else(|e| e.into_inner());
        let root = tempfile::tempdir().expect("fixture");
        let data = root.path().join("db").join("reddb.rdb");
        let target = root.path().join("elsewhere");
        fs::create_dir_all(&target).expect("target");
        fs::write(target.join(SCRATCH_MARKER_NAME), b"").expect("marker");
        fs::write(target.join("reddb-agg-x"), b"x").expect("victim");
        let link = root.path().join("scratch-link");
        std::os::unix::fs::symlink(&target, &link).expect("symlink");
        let err = ScratchDir::claim(&link, &data, None).expect_err("symlink");
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput, "{err}");
        assert!(target.join("reddb-agg-x").exists());
    }

    #[test]
    fn a_directory_owned_by_another_user_is_refused() {
        assert_eq!(owner_mismatch(1000, 1000), None);
        let reason = owner_mismatch(0, 1000).expect("foreign owner");
        assert!(reason.contains("uid 0"), "{reason}");
    }

    #[test]
    fn env_root_gets_a_per_database_subdirectory() {
        let root = Path::new("/scratch");
        let a = scratch_dir_under(root, Path::new("/srv/a/reddb.rdb"));
        let b = scratch_dir_under(root, Path::new("/srv/b/reddb.rdb"));
        assert_ne!(a, b);
        for dir in [&a, &b] {
            assert_eq!(dir.parent(), Some(root));
            let name = dir.file_name().unwrap().to_str().unwrap();
            assert!(name.starts_with(SCRATCH_ENTRY_PREFIX), "{name}");
        }
    }

    #[test]
    fn reservations_fail_past_the_cap_and_release_on_drop() {
        let _serial = CLAIMS.lock().unwrap_or_else(|e| e.into_inner());
        let root = tempfile::tempdir().expect("fixture");
        let data = root.path().join("reddb.rdb");
        let dir = crate::layout::support_dir_for(&data).join(SCRATCH_DIR_NAME);
        let claimed = ScratchDir::claim(&dir, &data, Some(100)).expect("claim");
        let held = ScratchReservation::reserve(60).expect("within cap");
        ScratchReservation::reserve(60).expect_err("past cap");
        drop(held);
        ScratchReservation::reserve(100).expect("released");
        drop(claimed);
    }
}
