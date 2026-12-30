mod curl;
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

#[cfg(any(feature = "backend-d1", feature = "backend-turso"))]
pub(super) fn base64_decode(input: &str) -> Result<Vec<u8>, BackendError> {
    let trimmed = input.trim_end_matches('=');
    let padded = match trimmed.len() % 4 {
        0 => std::borrow::Cow::Borrowed(trimmed),
        1 => return Err(BackendError::Internal("invalid base64 length".into())),
        rem => std::borrow::Cow::Owned(format!("{trimmed}{}", "=".repeat(4 - rem))),
    };
    reddb_types::encoding::base64::Base64::Standard
        .decode(padded.as_bytes())
        .ok_or_else(|| BackendError::Internal("invalid base64 input".into()))
}

#[derive(Debug)]
pub enum BackendError {
    Transport(String),
    Auth(String),
    NotFound(String),
    PreconditionFailed(String),
    Config(String),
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

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConditionalPut {
    IfAbsent,
    IfVersion(BackendObjectVersion),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConditionalDelete {
    IfVersion(BackendObjectVersion),
}

pub trait RemoteBackend: Send + Sync {
    fn name(&self) -> &str;

    fn download(&self, remote_key: &str, local_path: &Path) -> Result<bool, BackendError>;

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

    fn upload(&self, local_path: &Path, remote_key: &str) -> Result<(), BackendError>;

    fn exists(&self, remote_key: &str) -> Result<bool, BackendError>;

    fn delete(&self, remote_key: &str) -> Result<(), BackendError>;

    fn list(&self, prefix: &str) -> Result<Vec<String>, BackendError>;

    fn local_path(&self, _key: &str) -> Option<std::path::PathBuf> {
        None
    }
}

pub trait AtomicRemoteBackend: RemoteBackend {
    fn with_request_limit(&self, limit: Duration) -> Option<Arc<dyn AtomicRemoteBackend>> {
        let _ = limit;
        None
    }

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

    fn object_version(
        &self,
        remote_key: &str,
    ) -> Result<Option<BackendObjectVersion>, BackendError>;

    fn upload_conditional(
        &self,
        local_path: &Path,
        remote_key: &str,
        condition: ConditionalPut,
    ) -> Result<BackendObjectVersion, BackendError>;

    fn upload_if_absent(&self, local_path: &Path, remote_key: &str) -> Result<(), BackendError> {
        self.upload_conditional(local_path, remote_key, ConditionalPut::IfAbsent)
            .map(|_| ())
    }

    fn delete_conditional(
        &self,
        remote_key: &str,
        condition: ConditionalDelete,
    ) -> Result<(), BackendError>;
}

#[cfg(feature = "backend-d1")]
pub use d1::{D1Backend, D1Config};
pub use http::{AtomicHttpBackend, HttpBackend, HttpBackendConfig};
pub use local::{LocalBackend, NfsBackend};
#[cfg(feature = "backend-s3")]
pub use s3::{S3Backend, S3Config};
#[cfg(feature = "backend-turso")]
pub use turso::{TursoBackend, TursoConfig};
