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
//! ```ignore
//! use reddb::storage::backend::{S3Backend, S3Config};
//!
//! let backend = S3Backend::new(S3Config {
//!     endpoint: "https://s3.amazonaws.com".into(),
//!     bucket: "my-reddb-backups".into(),
//!     key_prefix: "databases/".into(),
//!     access_key: "AKIA...".into(),
//!     secret_key: "...".into(),
//!     region: "us-east-1".into(),
//! });
//!
//! let options = RedDBOptions::persistent("./local-cache")
//!     .with_remote_backend(std::sync::Arc::new(backend), "databases/mydb.rdb");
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

    /// Upload a local file to remote storage.
    fn upload(&self, local_path: &Path, remote_key: &str) -> Result<(), BackendError>;

    /// Check if a remote object exists.
    fn exists(&self, remote_key: &str) -> Result<bool, BackendError>;

    /// Delete a remote object. Returns Ok(()) even if it didn't exist.
    fn delete(&self, remote_key: &str) -> Result<(), BackendError>;

    /// List remote objects matching a prefix.
    fn list(&self, prefix: &str) -> Result<Vec<String>, BackendError>;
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

#[cfg(feature = "backend-d1")]
pub use d1::{D1Backend, D1Config};
pub use http::{AtomicHttpBackend, HttpBackend, HttpBackendConfig};
pub use local::LocalBackend;
#[cfg(feature = "backend-s3")]
pub use s3::{S3Backend, S3Config};
#[cfg(feature = "backend-turso")]
pub use turso::{TursoBackend, TursoConfig};

// ---------------------------------------------------------------------------
// Shared curl / HTTP / SQL-snapshot transport helpers
// ---------------------------------------------------------------------------

/// Parse the trailing `HTTPSTATUS:NNN` marker emitted by `curl -w` without
/// corrupting binary stdout bytes.
pub(super) fn split_http_status(stdout: &[u8]) -> (u16, Vec<u8>) {
    const MARKER: &[u8] = b"HTTPSTATUS:";
    match stdout
        .windows(MARKER.len())
        .rposition(|window| window == MARKER)
    {
        Some(idx) => {
            let code = std::str::from_utf8(&stdout[idx + MARKER.len()..])
                .ok()
                .and_then(|raw| raw.trim().parse().ok())
                .unwrap_or(0);
            (code, stdout[..idx].to_vec())
        }
        None => (0, stdout.to_vec()),
    }
}

/// Extract the last header value matching `name` (case-insensitive) from raw
/// HTTP response headers.
pub(super) fn header_value(headers: &[u8], name: &str) -> Option<String> {
    let needle = format!("{}:", name.to_ascii_lowercase());
    String::from_utf8_lossy(headers)
        .lines()
        .filter_map(|line| {
            let trimmed = line.trim();
            trimmed
                .to_ascii_lowercase()
                .starts_with(&needle)
                .then(|| trimmed[needle.len()..].trim().to_string())
        })
        .next_back()
        .filter(|value| !value.is_empty())
}

/// Platform null device for discarding `curl -o` bodies.
#[inline]
pub(super) fn null_device() -> &'static str {
    #[cfg(windows)]
    {
        "NUL"
    }
    #[cfg(not(windows))]
    {
        "/dev/null"
    }
}

/// RFC 3986 percent-encoder (`encode_slash = false` keeps `/` literal).
pub(super) fn uri_encode(input: &str, encode_slash: bool) -> String {
    use std::fmt::Write;
    let mut encoded = String::with_capacity(input.len());
    for byte in input.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                encoded.push(byte as char);
            }
            b'/' if !encode_slash => encoded.push('/'),
            other => {
                let _ = write!(encoded, "%{other:02X}");
            }
        }
    }
    encoded
}

/// Map a non-2xx conditional HTTP status into a typed [`BackendError`].
pub(super) fn conditional_status_error(
    op: &str,
    url: &str,
    code: u16,
    body: Option<&[u8]>,
) -> BackendError {
    let detail = body
        .map(|bytes| format!(": {}", String::from_utf8_lossy(bytes)))
        .unwrap_or_default();
    match code {
        404 | 409 | 412 => {
            BackendError::PreconditionFailed(format!("{op} {url} returned status {code}{detail}"))
        }
        401 | 403 => BackendError::Auth(format!("{op} {url} returned status {code}")),
        other => BackendError::Transport(format!("{op} {url} returned status {other}{detail}")),
    }
}

#[cfg(any(feature = "backend-d1", feature = "backend-turso"))]
pub(super) fn base64_decode(input: &str) -> Result<Vec<u8>, BackendError> {
    let input = input.trim_end_matches('=');
    let mut buf = Vec::with_capacity(input.len() * 3 / 4);
    let lookup = |c: u8| -> Result<u32, BackendError> {
        match c {
            b'A'..=b'Z' => Ok((c - b'A') as u32),
            b'a'..=b'z' => Ok((c - b'a' + 26) as u32),
            b'0'..=b'9' => Ok((c - b'0' + 52) as u32),
            b'+' => Ok(62),
            b'/' => Ok(63),
            _ => Err(BackendError::Internal(format!(
                "invalid base64 character: {}",
                c as char,
            ))),
        }
    };
    let bytes: Vec<u8> = input.bytes().collect();
    for chunk in bytes.chunks(4) {
        let vals = chunk
            .iter()
            .map(|&b| lookup(b))
            .collect::<Result<Vec<_>, _>>()?;
        let n = vals
            .iter()
            .enumerate()
            .fold(0u32, |acc, (i, &v)| acc | (v << (6 * (3 - i))));
        buf.push((n >> 16) as u8);
        if vals.len() > 2 {
            buf.push((n >> 8) as u8);
        }
        if vals.len() > 3 {
            buf.push(n as u8);
        }
    }
    Ok(buf)
}

#[cfg(any(feature = "backend-d1", feature = "backend-turso"))]
pub(super) fn post_json_bearer(
    backend: &str,
    op: &str,
    url: &str,
    token: &str,
    json_body: &str,
) -> Result<String, BackendError> {
    let output = std::process::Command::new("curl")
        .arg("-sf")
        .arg("-X")
        .arg("POST")
        .arg("-H")
        .arg(format!("Authorization: Bearer {token}"))
        .arg("-H")
        .arg("Content-Type: application/json")
        .arg("-d")
        .arg(json_body)
        .arg(url)
        .output()
        .map_err(|e| BackendError::Transport(format!("curl not available: {e}")))?;
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        let code = output.status.code().unwrap_or(-1);
        if code == 22 {
            return Err(BackendError::Auth(format!(
                "{backend} HTTP error (exit {code}): {stderr}"
            )));
        }
        return Err(BackendError::Transport(format!(
            "{backend} {op} failed (exit {code}): {stderr}"
        )));
    }
    String::from_utf8(output.stdout).map_err(|e| {
        BackendError::Internal(format!("{backend} response is not valid UTF-8: {e}"))
    })
}

#[cfg(any(feature = "backend-d1", feature = "backend-turso"))]
pub(super) fn snapshot_table_ddl(table_name: &str) -> String {
    format!(
        "CREATE TABLE IF NOT EXISTS {table_name} (key TEXT PRIMARY KEY, data BLOB, size INTEGER, updated_at INTEGER)"
    )
}

#[cfg(any(feature = "backend-d1", feature = "backend-turso"))]
pub(super) fn read_snapshot_for_upload(
    local_path: &Path,
) -> Result<(String, usize, u64), BackendError> {
    let data = std::fs::read(local_path)
        .map_err(|e| BackendError::Transport(format!("read local file: {e}")))?;
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_err(|e| BackendError::Internal(format!("clock error: {e}")))?
        .as_secs();
    Ok((reddb_types::encoding::base64_encode(&data), data.len(), now))
}

#[cfg(any(feature = "backend-d1", feature = "backend-turso"))]
pub(super) fn write_base64_snapshot(local_path: &Path, b64_data: &str) -> Result<(), BackendError> {
    let bytes = base64_decode(b64_data)?;
    std::fs::write(local_path, &bytes)
        .map_err(|e| BackendError::Transport(format!("write local file: {e}")))
}

#[cfg(all(test, any(feature = "backend-d1", feature = "backend-turso")))]
mod base64_tests {
    use super::base64_decode;
    use reddb_types::encoding::base64_encode;

    #[test]
    fn test_base64_encode_vectors() {
        for (raw, expected) in [
            (&b""[..], ""),
            (&b"Hello"[..], "SGVsbG8="),
            (&b"Hello, World!"[..], "SGVsbG8sIFdvcmxkIQ=="),
        ] {
            assert_eq!(base64_encode(raw), expected);
        }
    }

    #[test]
    fn test_base64_roundtrip_and_invalid() {
        let binary = b"RedDB snapshot data with binary \x00\xff\x80 content";
        assert_eq!(base64_decode(&base64_encode(binary)).unwrap(), binary);
        for len in 0..=5 {
            let data: Vec<u8> = (0..len).map(|i| (i * 37 + 13) as u8).collect();
            assert_eq!(
                base64_decode(&base64_encode(&data)).unwrap(),
                data,
                "roundtrip failed for len={len}"
            );
        }
        assert!(base64_decode("SGVs!!8=").is_err());
    }
}
