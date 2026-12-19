//! Local filesystem backend (default).

use super::{
    AtomicRemoteBackend, BackendError, BackendObjectVersion, ConditionalDelete, ConditionalPut,
    RemoteBackend,
};
use crate::crypto;
use reddb_types::encoding::hex;
use std::fs;
use std::fs::OpenOptions;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

/// Local filesystem backend. Copies files between paths.
/// This is the default backend -- operates entirely on local disk.
pub struct LocalBackend;

static LOCAL_UPLOAD_TMP_COUNTER: AtomicU64 = AtomicU64::new(0);

/// When set, every key this backend touches must resolve under this
/// directory. Relative keys are joined onto it; absolute keys must already
/// be inside it.
const ROOT_ENV: &str = "REDDB_LOCAL_BACKEND_ROOT";

/// Resolve a backend key to the filesystem path it names.
///
/// Keys are paths by design on this backend, but they arrive from backup
/// manifests and request bodies as well as from configuration, so a key is
/// data, not an instruction: a `..` component is refused outright, and when
/// [`ROOT_ENV`] is set the resolved path must stay under that root.
fn confined_path(remote_key: &str) -> Result<PathBuf, BackendError> {
    confine(
        remote_key,
        std::env::var_os(ROOT_ENV).map(PathBuf::from).as_deref(),
    )
}

fn confine(remote_key: &str, root: Option<&Path>) -> Result<PathBuf, BackendError> {
    use std::path::Component;
    if remote_key.is_empty() {
        return Err(BackendError::Transport(
            "local backend: empty key".to_string(),
        ));
    }
    let path = Path::new(remote_key);
    if path
        .components()
        .any(|component| matches!(component, Component::ParentDir))
    {
        return Err(BackendError::Transport(format!(
            "local backend: key {remote_key:?} contains a parent-directory component"
        )));
    }
    let Some(root) = root else {
        return Ok(path.to_path_buf());
    };
    let full = if path.is_absolute() {
        path.to_path_buf()
    } else {
        root.join(path)
    };
    if !full.starts_with(root) {
        return Err(BackendError::Transport(format!(
            "local backend: key {remote_key:?} resolves outside {ROOT_ENV}"
        )));
    }
    Ok(full)
}

/// [`confined_path`] rendered back to the string form the file-level
/// helpers take.
fn confined_key(remote_key: &str) -> Result<String, BackendError> {
    let path = confined_path(remote_key)?;
    path.to_str().map(str::to_string).ok_or_else(|| {
        BackendError::Transport(format!(
            "local backend: key {remote_key:?} is not valid UTF-8"
        ))
    })
}

fn local_version_for(path: &Path) -> Result<Option<BackendObjectVersion>, BackendError> {
    if !path.exists() {
        return Ok(None);
    }
    let bytes = fs::read(path)
        .map_err(|e| BackendError::Transport(format!("read for version failed: {e}")))?;
    let hash = hex::encode(crypto::sha256::sha256(&bytes));
    Ok(Some(BackendObjectVersion::new(format!(
        "sha256:{}:len:{}",
        hash,
        bytes.len()
    ))))
}

fn lock_path_for(dest: &Path) -> PathBuf {
    reddb_file::layout::local_cas_lock_path(dest)
}

pub(crate) fn local_cas_lock_path_for(dest: &Path) -> PathBuf {
    lock_path_for(dest)
}

/// Fast `stat`-only stamp `(mtime, byte_len)` for a local control record,
/// honoring the same [`confined_path`] boundary as `LocalBackend`.
pub(crate) fn local_control_record_stamp(
    key: &str,
) -> Result<Option<(Option<std::time::SystemTime>, u64)>, BackendError> {
    let path = confined_path(key)?;
    match fs::metadata(&path) {
        Ok(meta) => Ok(Some((meta.modified().ok(), meta.len()))),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(BackendError::Transport(e.to_string())),
    }
}

impl RemoteBackend for LocalBackend {
    fn name(&self) -> &str {
        "local"
    }

    fn download(&self, remote_key: &str, local_path: &Path) -> Result<bool, BackendError> {
        reddb_file::local_backend_download(&confined_key(remote_key)?, local_path)
            .map_err(|e| BackendError::Transport(format!("local download failed: {e}")))
    }

    fn download_range(
        &self,
        remote_key: &str,
        offset: u64,
        length: usize,
    ) -> Result<Option<Vec<u8>>, BackendError> {
        use std::io::{Read, Seek, SeekFrom};
        let path = confined_path(remote_key)?;
        let mut file = match fs::File::open(&path) {
            Ok(file) => file,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(e) => {
                return Err(BackendError::Transport(format!(
                    "local range open failed: {e}"
                )))
            }
        };
        if length == 0 {
            return Ok(Some(Vec::new()));
        }
        file.seek(SeekFrom::Start(offset))
            .map_err(|e| BackendError::Transport(format!("local range seek failed: {e}")))?;
        let mut buf = vec![0u8; length];
        file.read_exact(&mut buf)
            .map_err(|e| BackendError::Transport(format!("local range read failed: {e}")))?;
        Ok(Some(buf))
    }

    fn upload(&self, local_path: &Path, remote_key: &str) -> Result<(), BackendError> {
        let unique = LOCAL_UPLOAD_TMP_COUNTER.fetch_add(1, Ordering::Relaxed);
        reddb_file::local_backend_atomic_upload(
            local_path,
            &confined_key(remote_key)?,
            reddb_file::host::instance_id(),
            unique,
        )
        .map_err(|e| BackendError::Transport(format!("local upload failed: {e}")))
    }

    fn exists(&self, remote_key: &str) -> Result<bool, BackendError> {
        Ok(confined_path(remote_key)?.exists())
    }

    fn delete(&self, remote_key: &str) -> Result<(), BackendError> {
        let path = confined_path(remote_key)?;
        if path.exists() {
            fs::remove_file(path)
                .map_err(|e| BackendError::Transport(format!("delete failed: {e}")))?;
        }
        Ok(())
    }

    fn list(&self, prefix: &str) -> Result<Vec<String>, BackendError> {
        let prefix_buf = confined_path(prefix)?;
        let prefix_path = prefix_buf.as_path();
        let mut results = Vec::new();

        if prefix_path.is_dir() {
            fn walk(dir: &Path, out: &mut Vec<String>) -> Result<(), BackendError> {
                for entry in fs::read_dir(dir)
                    .map_err(|e| BackendError::Transport(format!("read_dir failed: {e}")))?
                {
                    let entry = entry
                        .map_err(|e| BackendError::Transport(format!("dir entry failed: {e}")))?;
                    let path = entry.path();
                    if path.is_dir() {
                        walk(&path, out)?;
                    } else if path.is_file() {
                        out.push(path.to_string_lossy().to_string());
                    }
                }
                Ok(())
            }

            walk(prefix_path, &mut results)?;
        } else {
            let parent = prefix_path.parent().unwrap_or_else(|| Path::new("."));
            let needle = prefix_path.to_string_lossy().to_string();
            if parent.exists() {
                for entry in fs::read_dir(parent)
                    .map_err(|e| BackendError::Transport(format!("read_dir failed: {e}")))?
                {
                    let entry = entry
                        .map_err(|e| BackendError::Transport(format!("dir entry failed: {e}")))?;
                    let path = entry.path();
                    if path.is_file() {
                        let candidate = path.to_string_lossy().to_string();
                        if candidate.starts_with(&needle) {
                            results.push(candidate);
                        }
                    }
                }
            }
        }

        results.sort();
        Ok(results)
    }
}

impl AtomicRemoteBackend for LocalBackend {
    fn read_control_record(&self, key: &str) -> Result<Option<Vec<u8>>, BackendError> {
        let file = match fs::File::open(confined_path(key)?) {
            Ok(file) => file,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(BackendError::Transport(e.to_string())),
        };
        // Control records are usually small. Stream the freshly opened file
        // through EOF without querying its length first.
        let mut bytes = Vec::new();
        std::io::copy(&mut std::io::BufReader::new(file), &mut bytes)
            .map_err(|e| BackendError::Transport(e.to_string()))?;
        Ok(Some(bytes))
    }

    fn object_version(
        &self,
        remote_key: &str,
    ) -> Result<Option<BackendObjectVersion>, BackendError> {
        local_version_for(&confined_path(remote_key)?)
    }

    fn upload_conditional(
        &self,
        local_path: &Path,
        remote_key: &str,
        condition: ConditionalPut,
    ) -> Result<BackendObjectVersion, BackendError> {
        let dest_buf = confined_path(remote_key)?;
        let dest = dest_buf.as_path();
        if let Some(parent) = dest.parent() {
            fs::create_dir_all(parent)
                .map_err(|e| BackendError::Transport(format!("mkdir failed: {e}")))?;
        }
        let lock_path = lock_path_for(dest);
        let lock_file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(&lock_path)
            .map_err(|e| BackendError::Transport(format!("open CAS lock failed: {e}")))?;
        lock_file
            .lock()
            .map_err(|e| BackendError::Transport(format!("lock CAS file failed: {e}")))?;

        let observed = local_version_for(dest)?;
        let allowed = match (&condition, &observed) {
            (ConditionalPut::IfAbsent, None) => true,
            (ConditionalPut::IfAbsent, Some(_)) => false,
            (ConditionalPut::IfVersion(expected), Some(actual)) => expected == actual,
            (ConditionalPut::IfVersion(_), None) => false,
        };
        if !allowed {
            let _ = lock_file.unlock();
            return Err(BackendError::PreconditionFailed(format!(
                "local object '{}' changed before conditional upload",
                remote_key
            )));
        }

        let upload_result = self.upload(local_path, remote_key);
        let version_result = upload_result.and_then(|_| {
            local_version_for(dest)?.ok_or_else(|| {
                BackendError::Internal(format!(
                    "local object '{}' missing after conditional upload",
                    remote_key
                ))
            })
        });
        let unlock_result = lock_file
            .unlock()
            .map_err(|e| BackendError::Transport(format!("unlock CAS file failed: {e}")));
        match (version_result, unlock_result) {
            (Ok(version), Ok(())) => Ok(version),
            (Err(err), _) => Err(err),
            (Ok(_), Err(err)) => Err(err),
        }
    }

    fn delete_conditional(
        &self,
        remote_key: &str,
        condition: ConditionalDelete,
    ) -> Result<(), BackendError> {
        let dest_buf = confined_path(remote_key)?;
        let dest = dest_buf.as_path();
        if let Some(parent) = dest.parent() {
            fs::create_dir_all(parent)
                .map_err(|e| BackendError::Transport(format!("mkdir failed: {e}")))?;
        }
        let lock_path = lock_path_for(dest);
        let lock_file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(&lock_path)
            .map_err(|e| BackendError::Transport(format!("open CAS lock failed: {e}")))?;
        lock_file
            .lock()
            .map_err(|e| BackendError::Transport(format!("lock CAS file failed: {e}")))?;

        let observed = local_version_for(dest)?;
        let allowed = match (&condition, &observed) {
            (ConditionalDelete::IfVersion(expected), Some(actual)) => expected == actual,
            (ConditionalDelete::IfVersion(_), None) => false,
        };
        if !allowed {
            let _ = lock_file.unlock();
            return Err(BackendError::PreconditionFailed(format!(
                "local object '{}' changed before conditional delete",
                remote_key
            )));
        }

        let delete_result = self.delete(remote_key);
        let unlock_result = lock_file
            .unlock()
            .map_err(|e| BackendError::Transport(format!("unlock CAS file failed: {e}")));
        match (delete_result, unlock_result) {
            (Ok(()), Ok(())) => Ok(()),
            (Err(err), _) => Err(err),
            (Ok(()), Err(err)) => Err(err),
        }
    }
}

/// Shared network filesystem backend for serverless and multi-node deployments
/// over NFSv3/v4, AWS EFS, GCP Filestore, Azure Files, or CephFS.
///
/// Unlike [`LocalBackend`], which relies on advisory `flock(2)` locks (often
/// node-local or unsupported on `nolock` NFS mounts), `NfsBackend` coordinates
/// compare-and-swap mutations (`upload_conditional` / `delete_conditional`)
/// with POSIX `O_CREAT | O_EXCL` (`OpenOptions::create_new(true)`) lockfiles —
/// atomic across NFS clients per RFC 1813/7530 — plus bounded stale-lock
/// reaping and globally unique per-process upload temp suffixes so PID-1
/// containers sharing one NFS mount never collide.
pub struct NfsBackend;

static NFS_UPLOAD_TMP_COUNTER: AtomicU64 = AtomicU64::new(0);
static NFS_NODE_IDENTITY: std::sync::OnceLock<(u32, u64)> = std::sync::OnceLock::new();

const NFS_LOCK_ACQUIRE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);
const NFS_STALE_LOCK_AGE: std::time::Duration = std::time::Duration::from_secs(30);

fn nfs_node_identity() -> (u32, u64) {
    *NFS_NODE_IDENTITY.get_or_init(|| {
        use std::hash::{Hash, Hasher};
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        std::process::id().hash(&mut hasher);
        crate::utils::now_unix_nanos().hash(&mut hasher);
        if let Ok(host) = std::env::var("HOSTNAME").or_else(|_| std::env::var("COMPUTERNAME")) {
            host.hash(&mut hasher);
        }
        let h1 = hasher.finish();
        let stack_addr = (&h1 as *const u64) as usize;
        stack_addr.hash(&mut hasher);
        let h2 = hasher.finish();
        let node_tag = ((h1 as u32) ^ std::process::id()).max(1);
        (node_tag, h2)
    })
}

fn nfs_lock_path_for(dest: &Path) -> PathBuf {
    let mut name = dest.file_name().unwrap_or_default().to_os_string();
    name.push(".nfs.cas.lock");
    dest.with_file_name(name)
}

struct NfsExclusiveLockGuard {
    lock_path: PathBuf,
}

impl NfsExclusiveLockGuard {
    fn acquire(dest: &Path) -> Result<Self, BackendError> {
        let lock_path = nfs_lock_path_for(dest);
        let (node_tag, salt) = nfs_node_identity();
        let deadline = std::time::Instant::now() + NFS_LOCK_ACQUIRE_TIMEOUT;
        let mut backoff = std::time::Duration::from_millis(5);

        loop {
            match OpenOptions::new()
                .create_new(true)
                .write(true)
                .open(&lock_path)
            {
                Ok(mut file) => {
                    use std::io::Write;
                    let _ = writeln!(
                        file,
                        "node={node_tag:08x} salt={salt:016x} pid={} ts_ns={}",
                        std::process::id(),
                        crate::utils::now_unix_nanos()
                    );
                    let _ = file.sync_all();
                    return Ok(Self { lock_path });
                }
                Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => {
                    if let Ok(meta) = fs::metadata(&lock_path) {
                        if let Ok(modified) = meta.modified() {
                            if modified
                                .elapsed()
                                .map(|age| age >= NFS_STALE_LOCK_AGE)
                                .unwrap_or(false)
                            {
                                let _ = fs::remove_file(&lock_path);
                                continue;
                            }
                        }
                    }
                    if std::time::Instant::now() >= deadline {
                        return Err(BackendError::Transport(format!(
                            "timed out acquiring NFS exclusive CAS lock '{}'",
                            lock_path.display()
                        )));
                    }
                    std::thread::sleep(backoff);
                    backoff = (backoff * 2).min(std::time::Duration::from_millis(50));
                }
                Err(err) => {
                    return Err(BackendError::Transport(format!(
                        "create NFS exclusive CAS lock '{}' failed: {err}",
                        lock_path.display()
                    )));
                }
            }
        }
    }
}

impl Drop for NfsExclusiveLockGuard {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.lock_path);
    }
}

impl RemoteBackend for NfsBackend {
    fn name(&self) -> &str {
        "nfs"
    }

    fn download(&self, remote_key: &str, local_path: &Path) -> Result<bool, BackendError> {
        LocalBackend.download(remote_key, local_path)
    }

    fn download_range(
        &self,
        remote_key: &str,
        offset: u64,
        length: usize,
    ) -> Result<Option<Vec<u8>>, BackendError> {
        // Fresh File::open triggers NFS close-to-open cache revalidation before
        // seeking directly to the requested hydration window.
        LocalBackend.download_range(remote_key, offset, length)
    }

    fn upload(&self, local_path: &Path, remote_key: &str) -> Result<(), BackendError> {
        let (node_tag, salt) = nfs_node_identity();
        let seq = NFS_UPLOAD_TMP_COUNTER.fetch_add(1, Ordering::Relaxed);
        let unique = salt.wrapping_add(seq);
        reddb_file::local_backend_atomic_upload(
            local_path,
            &confined_key(remote_key)?,
            node_tag,
            unique,
        )
        .map_err(|e| BackendError::Transport(format!("nfs upload failed: {e}")))
    }

    fn exists(&self, remote_key: &str) -> Result<bool, BackendError> {
        LocalBackend.exists(remote_key)
    }

    fn delete(&self, remote_key: &str) -> Result<(), BackendError> {
        LocalBackend.delete(remote_key)
    }

    fn list(&self, prefix: &str) -> Result<Vec<String>, BackendError> {
        LocalBackend.list(prefix)
    }
}

impl AtomicRemoteBackend for NfsBackend {
    fn read_control_record(&self, key: &str) -> Result<Option<Vec<u8>>, BackendError> {
        LocalBackend.read_control_record(key)
    }

    fn object_version(
        &self,
        remote_key: &str,
    ) -> Result<Option<BackendObjectVersion>, BackendError> {
        LocalBackend.object_version(remote_key)
    }

    fn upload_conditional(
        &self,
        local_path: &Path,
        remote_key: &str,
        condition: ConditionalPut,
    ) -> Result<BackendObjectVersion, BackendError> {
        let dest_buf = confined_path(remote_key)?;
        let dest = dest_buf.as_path();
        if let Some(parent) = dest.parent() {
            fs::create_dir_all(parent)
                .map_err(|e| BackendError::Transport(format!("nfs mkdir failed: {e}")))?;
        }
        let _guard = NfsExclusiveLockGuard::acquire(dest)?;

        let observed = local_version_for(dest)?;
        let allowed = match (&condition, &observed) {
            (ConditionalPut::IfAbsent, None) => true,
            (ConditionalPut::IfAbsent, Some(_)) => false,
            (ConditionalPut::IfVersion(expected), Some(actual)) => expected == actual,
            (ConditionalPut::IfVersion(_), None) => false,
        };
        if !allowed {
            return Err(BackendError::PreconditionFailed(format!(
                "nfs object '{}' changed before conditional upload",
                remote_key
            )));
        }

        self.upload(local_path, remote_key)?;
        local_version_for(dest)?.ok_or_else(|| {
            BackendError::Internal(format!(
                "nfs object '{}' missing after conditional upload",
                remote_key
            ))
        })
    }

    fn delete_conditional(
        &self,
        remote_key: &str,
        condition: ConditionalDelete,
    ) -> Result<(), BackendError> {
        let dest_buf = confined_path(remote_key)?;
        let dest = dest_buf.as_path();
        if let Some(parent) = dest.parent() {
            fs::create_dir_all(parent)
                .map_err(|e| BackendError::Transport(format!("nfs mkdir failed: {e}")))?;
        }
        let _guard = NfsExclusiveLockGuard::acquire(dest)?;

        let observed = local_version_for(dest)?;
        let allowed = match (&condition, &observed) {
            (ConditionalDelete::IfVersion(expected), Some(actual)) => expected == actual,
            (ConditionalDelete::IfVersion(_), None) => false,
        };
        if !allowed {
            return Err(BackendError::PreconditionFailed(format!(
                "nfs object '{}' changed before conditional delete",
                remote_key
            )));
        }

        self.delete(remote_key)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_file(name: &str) -> PathBuf {
        std::env::temp_dir().join(format!(
            "reddb-local-backend-test-{}-{}-{}",
            name,
            std::process::id(),
            crate::utils::now_unix_nanos()
        ))
    }

    #[test]
    fn conditional_create_if_absent_rejects_existing_object() {
        let backend = LocalBackend;
        let src = temp_file("src");
        let remote = temp_file("remote");
        fs::write(&src, b"first").unwrap();

        let first = backend
            .upload_conditional(&src, remote.to_str().unwrap(), ConditionalPut::IfAbsent)
            .unwrap();
        assert!(first.token.contains("sha256:"));

        fs::write(&src, b"second").unwrap();
        let err = backend
            .upload_conditional(&src, remote.to_str().unwrap(), ConditionalPut::IfAbsent)
            .unwrap_err();
        assert!(matches!(err, BackendError::PreconditionFailed(_)));

        let _ = fs::remove_file(src);
        let _ = fs::remove_file(remote);
    }

    #[test]
    fn conditional_replace_rejects_stale_version() {
        let backend = LocalBackend;
        let src = temp_file("src");
        let remote = temp_file("remote");
        fs::write(&src, b"first").unwrap();
        let stale = backend
            .upload_conditional(&src, remote.to_str().unwrap(), ConditionalPut::IfAbsent)
            .unwrap();

        fs::write(&src, b"second").unwrap();
        let fresh = backend
            .upload_conditional(
                &src,
                remote.to_str().unwrap(),
                ConditionalPut::IfVersion(stale.clone()),
            )
            .unwrap();

        fs::write(&src, b"third").unwrap();
        let err = backend
            .upload_conditional(
                &src,
                remote.to_str().unwrap(),
                ConditionalPut::IfVersion(stale),
            )
            .unwrap_err();
        assert!(matches!(err, BackendError::PreconditionFailed(_)));
        assert_eq!(
            fresh.token,
            backend
                .object_version(remote.to_str().unwrap())
                .unwrap()
                .unwrap()
                .token
        );

        let _ = fs::remove_file(src);
        let _ = fs::remove_file(remote);
    }

    #[test]
    fn conditional_delete_rejects_stale_version() {
        let backend = LocalBackend;
        let src = temp_file("src");
        let remote = temp_file("remote");
        fs::write(&src, b"first").unwrap();
        let stale = backend
            .upload_conditional(&src, remote.to_str().unwrap(), ConditionalPut::IfAbsent)
            .unwrap();

        fs::write(&src, b"second").unwrap();
        let fresh = backend
            .upload_conditional(
                &src,
                remote.to_str().unwrap(),
                ConditionalPut::IfVersion(stale.clone()),
            )
            .unwrap();

        let err = backend
            .delete_conditional(
                remote.to_str().unwrap(),
                ConditionalDelete::IfVersion(stale),
            )
            .unwrap_err();
        assert!(matches!(err, BackendError::PreconditionFailed(_)));
        backend
            .delete_conditional(
                remote.to_str().unwrap(),
                ConditionalDelete::IfVersion(fresh),
            )
            .unwrap();
        assert!(!remote.exists());

        let _ = fs::remove_file(src);
    }

    #[test]
    fn nfs_backend_exclusive_cas_and_range_hydration() {
        let backend = NfsBackend;
        assert_eq!(backend.name(), "nfs");
        let src = temp_file("nfs-src");
        let remote = temp_file("nfs-remote");
        let payload = b"0123456789abcdefghijklmnopqrstuvwxyz";
        fs::write(&src, payload).unwrap();

        let v1 = backend
            .upload_conditional(&src, remote.to_str().unwrap(), ConditionalPut::IfAbsent)
            .unwrap();
        assert!(v1.token.contains("sha256:"));
        // Lockfile must be cleaned up immediately on release.
        assert!(!nfs_lock_path_for(&remote).exists());

        // Range read returns exact slice without rewriting or downloading whole object.
        let slice = backend
            .download_range(remote.to_str().unwrap(), 10, 6)
            .unwrap()
            .expect("slice present");
        assert_eq!(slice, b"abcdef");

        // Second IfAbsent fails cleanly with PreconditionFailed.
        let err = backend
            .upload_conditional(&src, remote.to_str().unwrap(), ConditionalPut::IfAbsent)
            .unwrap_err();
        assert!(matches!(err, BackendError::PreconditionFailed(_)));
        assert!(!nfs_lock_path_for(&remote).exists());

        // Conditional replace with current version succeeds; stale delete fails.
        fs::write(&src, b"updated-over-nfs").unwrap();
        let v2 = backend
            .upload_conditional(
                &src,
                remote.to_str().unwrap(),
                ConditionalPut::IfVersion(v1.clone()),
            )
            .unwrap();
        let del_err = backend
            .delete_conditional(remote.to_str().unwrap(), ConditionalDelete::IfVersion(v1))
            .unwrap_err();
        assert!(matches!(del_err, BackendError::PreconditionFailed(_)));

        backend
            .delete_conditional(remote.to_str().unwrap(), ConditionalDelete::IfVersion(v2))
            .unwrap();
        assert!(!remote.exists());
        assert!(!nfs_lock_path_for(&remote).exists());

        let _ = fs::remove_file(src);
    }
}

#[cfg(test)]
mod key_confinement_tests {
    use super::*;

    #[test]
    fn parent_directory_components_are_refused() {
        for key in [
            "../secrets.rdb",
            "backups/../../etc/passwd",
            "/var/backups/../x",
        ] {
            let err = confine(key, None).expect_err(key);
            assert!(err.to_string().contains("parent-directory"), "{key}: {err}");
        }
        assert!(confine("", None).is_err());
    }

    #[test]
    fn keys_stay_under_the_configured_root() {
        let root = Path::new("/var/lib/reddb/backups");
        assert_eq!(
            confine("head.json", Some(root)).unwrap(),
            root.join("head.json")
        );
        assert_eq!(
            confine("/var/lib/reddb/backups/wal/000001", Some(root)).unwrap(),
            Path::new("/var/lib/reddb/backups/wal/000001")
        );
        let err = confine("/etc/shadow", Some(root)).expect_err("outside root");
        assert!(err.to_string().contains(ROOT_ENV), "{err}");
    }

    #[test]
    fn without_a_root_absolute_keys_pass_through() {
        assert_eq!(
            confine("/tmp/reddb-backup.bin", None).unwrap(),
            Path::new("/tmp/reddb-backup.bin")
        );
    }
}
