//! Storage Backend Abstraction
//!
//! Enables RedDB to persist database snapshots to remote storage backends
//! (S3, R2, DigitalOcean Spaces, GCS, Turso/libSQL, Cloudflare D1).
//!
//! The pattern is "snapshot transport":
//! - On open: download from remote -> local temp file -> open as normal
//! - On flush: save to local file -> upload to remote
//!
//! # Example
//! ```rust
//! use reddb_server::RedDBOptions;
//! use reddb_server::storage::RemoteBackend;
//! use std::sync::Arc;
//!
//! fn options(backend: Arc<dyn RemoteBackend>) -> RedDBOptions {
//!     RedDBOptions::persistent("./local-cache")
//!         .with_remote_backend(backend, "databases/mydb.rdb")
//! }
//! ```

#[cfg(feature = "backend-d1")]
pub mod d1;
pub mod http;
pub mod local;
#[cfg(feature = "backend-s3")]
pub mod s3;
#[cfg(feature = "backend-turso")]
pub mod turso;

use std::fmt;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

/// Error type for backend operations.
#[derive(Debug)]
pub enum BackendError {
    /// Network or I/O error during transfer.
    Transport(String),
    /// Authentication or authorization failure.
    Auth(String),
    /// The requested resource was not found.
    NotFound(String),
    /// A compare-and-swap / conditional write precondition failed.
    PreconditionFailed(String),
    /// Configuration error.
    Config(String),
    /// Backend-specific error.
    Internal(String),
}

impl fmt::Display for BackendError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Transport(msg) => write!(f, "backend transport error: {msg}"),
            Self::Auth(msg) => write!(f, "backend auth error: {msg}"),
            Self::NotFound(msg) => write!(f, "backend not found: {msg}"),
            Self::PreconditionFailed(msg) => write!(f, "backend precondition failed: {msg}"),
            Self::Config(msg) => write!(f, "backend config error: {msg}"),
            Self::Internal(msg) => write!(f, "backend internal error: {msg}"),
        }
    }
}

impl std::error::Error for BackendError {}

/// Backend-specific version token for one remote object.
///
/// S3-compatible backends use ETag, generic HTTP backends use ETag, and
/// LocalBackend derives a content hash token. Callers must treat the
/// token as opaque and feed it back through conditional operations only.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BackendObjectVersion {
    pub token: String,
}

impl BackendObjectVersion {
    pub fn new(token: impl Into<String>) -> Self {
        Self {
            token: token.into(),
        }
    }
}

/// Conditional upload semantics for backends that support compare-and-swap.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConditionalPut {
    /// Succeed only when the target object is absent.
    IfAbsent,
    /// Succeed only when the target object still has this version token.
    IfVersion(BackendObjectVersion),
}

/// Conditional delete semantics for backends that support compare-and-swap.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConditionalDelete {
    /// Succeed only when the target object still has this version token.
    IfVersion(BackendObjectVersion),
}

/// Trait for remote storage backends.
///
/// Implementations handle downloading and uploading database snapshots
/// to/from remote storage. Operations are blocking (called during
/// attach/reclaim lifecycle phases, not in hot query paths).
pub trait RemoteBackend: Send + Sync {
    /// Human-readable name of this backend (e.g., "s3", "r2", "turso", "d1").
    fn name(&self) -> &str;

    /// Download a remote object to a local file path.
    /// Returns `Ok(true)` if downloaded, `Ok(false)` if remote object doesn't exist.
    fn download(&self, remote_key: &str, local_path: &Path) -> Result<bool, BackendError>;

    /// Download a half-open byte range `[offset, offset + length)` directly into
    /// memory without downloading the entire object.
    ///
    /// Returns `Ok(None)` when the remote object does not exist. Backends with
    /// native byte-range support (S3/R2/MinIO/GCS via HTTP `Range:`, local FS
    /// via `seek`) override this to fetch only the requested extent; other
    /// backends inherit a full-download fallback.
    fn download_range(
        &self,
        remote_key: &str,
        offset: u64,
        length: usize,
    ) -> Result<Option<Vec<u8>>, BackendError> {
        use std::io::{Read, Seek, SeekFrom};
        let io_error = |e: std::io::Error| BackendError::Transport(e.to_string());
        let tmp = tempfile::Builder::new()
            .prefix("reddb-range-")
            .tempdir_in(reddb_file::host::scratch_dir())
            .map_err(io_error)?;
        let path = tmp.path().join("object");
        if !self.download(remote_key, &path)? {
            return Ok(None);
        }
        if length == 0 {
            return Ok(Some(Vec::new()));
        }
        let mut file = std::fs::File::open(&path).map_err(io_error)?;
        file.seek(SeekFrom::Start(offset)).map_err(io_error)?;
        let mut buf = vec![0u8; length];
        file.read_exact(&mut buf).map_err(io_error)?;
        Ok(Some(buf))
    }

    /// Upload a local file to remote storage.
    fn upload(&self, local_path: &Path, remote_key: &str) -> Result<(), BackendError>;

    /// Check if a remote object exists.
    fn exists(&self, remote_key: &str) -> Result<bool, BackendError>;

    /// Delete a remote object. Returns Ok(()) even if it didn't exist.
    fn delete(&self, remote_key: &str) -> Result<(), BackendError>;

    /// List remote objects matching a prefix.
    fn list(&self, prefix: &str) -> Result<Vec<String>, BackendError>;

    /// The full path of the file that `key` names, for a store that uses its
    /// keys as file paths. `None` for every other store.
    fn local_path(&self, _key: &str) -> Option<std::path::PathBuf> {
        None
    }
}

/// Backends that can enforce compare-and-swap atomically.
///
/// Where `RemoteBackend` is "snapshot transport," `AtomicRemoteBackend`
/// is the contract callers need when they cannot tolerate lost updates
/// (writer leases, distributed locks, ledger appenders). Implementing
/// this trait is a *promise* the backend never silently overwrites a
/// versioned object — preconditions translate to backend-native
/// guarantees (S3 ETag + If-Match, FS lock + content-hash CAS, HTTP
/// servers that honor RFC 7232 preconditions).
///
/// Backends that cannot meet that promise (Turso, D1, HTTP servers
/// without ETag) deliberately do **not** implement this trait, so a
/// caller that needs CAS will fail at compile time rather than at the
/// first contended write.
pub trait AtomicRemoteBackend: RemoteBackend {
    /// The same store for small objects, with no request longer than `limit`.
    /// `None` when the backend can't limit a request.
    fn with_request_limit(&self, limit: Duration) -> Option<Arc<dyn AtomicRemoteBackend>> {
        let _ = limit;
        None
    }

    /// Read a small control record. Backends may replace the destination
    /// during download, so open the finished path after a successful transfer.
    fn read_control_record(&self, key: &str) -> Result<Option<Vec<u8>>, BackendError> {
        let io_error = |e: std::io::Error| BackendError::Transport(e.to_string());
        let tmp = tempfile::Builder::new()
            .prefix("reddb-control-")
            .tempdir_in(reddb_file::host::scratch_dir())
            .map_err(io_error)?;
        let path = tmp.path().join("record");
        if !self.download(key, &path)? {
            return Ok(None);
        }
        std::fs::read(path).map(Some).map_err(io_error)
    }

    /// Return the current opaque version token for an object.
    /// `Ok(None)` means the object does not exist.
    fn object_version(
        &self,
        remote_key: &str,
    ) -> Result<Option<BackendObjectVersion>, BackendError>;

    /// Upload a local file only if the backend-side condition still
    /// holds. Returns the new version token on success;
    /// `BackendError::PreconditionFailed` on contention.
    fn upload_conditional(
        &self,
        local_path: &Path,
        remote_key: &str,
        condition: ConditionalPut,
    ) -> Result<BackendObjectVersion, BackendError>;

    /// Upload an immutable object that must not already exist. Backends
    /// may skip fetching the new version token. `PreconditionFailed` when
    /// the key is taken.
    fn upload_if_absent(&self, local_path: &Path, remote_key: &str) -> Result<(), BackendError> {
        self.upload_conditional(local_path, remote_key, ConditionalPut::IfAbsent)
            .map(|_| ())
    }

    /// Delete a remote object only if the backend-side condition
    /// still holds. `BackendError::PreconditionFailed` on contention.
    fn delete_conditional(
        &self,
        remote_key: &str,
        condition: ConditionalDelete,
    ) -> Result<(), BackendError>;
}

/// Send a small request again when it failed quickly, at most twice. A line
/// that fails for a moment then costs nothing, and a store that is away
/// doesn't hold the caller.
///
/// `request` must be safe to repeat after an answer that got lost.
pub(crate) fn try_again<T, E>(
    may_repeat: impl Fn(&E) -> bool,
    mut request: impl FnMut() -> Result<T, E>,
) -> Result<T, E> {
    let started = std::time::Instant::now();
    let mut pause = Duration::from_millis(50);
    for _ in 0..2 {
        match request() {
            Err(err) if may_repeat(&err) && started.elapsed() < Duration::from_secs(5) => {
                std::thread::sleep(pause);
                pause *= 4;
            }
            result => return result,
        }
    }
    request()
}

#[cfg(feature = "backend-d1")]
pub use d1::{D1Backend, D1Config};
pub use http::{AtomicHttpBackend, HttpBackend, HttpBackendConfig};
pub use local::{LocalBackend, NfsBackend};
#[cfg(feature = "backend-s3")]
pub use s3::{S3Backend, S3Config};
#[cfg(feature = "backend-turso")]
pub use turso::{TursoBackend, TursoConfig};
