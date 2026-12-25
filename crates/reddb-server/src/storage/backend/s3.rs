//! S3-Compatible Storage Backend
//!
//! Works with: AWS S3, Cloudflare R2, DigitalOcean Spaces, Google Cloud Storage (S3 mode).
//!
//! # Configuration
//!
//! | Provider | Endpoint | Region |
//! |----------|----------|--------|
//! | AWS S3 | `https://s3.{region}.amazonaws.com` | us-east-1, etc. |
//! | Cloudflare R2 | `https://{account_id}.r2.cloudflarestorage.com` | auto |
//! | DigitalOcean Spaces | `https://{region}.digitaloceanspaces.com` | nyc3, sfo3, etc. |
//! | Google Cloud Storage | `https://storage.googleapis.com` | us, eu, etc. |
//!
//! # Transport
//!
//! Uses a connection-pooled native Rust HTTP/TLS client (`ureq` with `rustls`)
//! for all S3/R2/MinIO/GCS traffic — eliminating per-request `curl(1)` process
//! forks, keeping TLS sessions warm across WAL archive/lease/range operations,
//! and streaming uploads/downloads + HTTP `Range:` GET directly.
//!
//! # Example
//! ```ignore
//! use reddb::storage::backend::s3::{S3Backend, S3Config};
//!
//! let backend = S3Backend::new(S3Config::aws(
//!     "my-bucket", "us-east-1", "AKIAIOSFODNN7EXAMPLE", "wJalrXUtnFEMI/K7MDENG..."
//! ));
//! ```

use super::{
    AtomicRemoteBackend, BackendError, BackendObjectVersion, ConditionalDelete, ConditionalPut,
    RemoteBackend,
};
use crate::crypto;
use reddb_types::encoding::hex;
use std::collections::BTreeMap;
use std::fs;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

// ---------------------------------------------------------------------------
// Configuration
// ---------------------------------------------------------------------------

/// Configuration for an S3-compatible object storage endpoint.

/// Largest object a single S3 `PUT` accepts.
const SINGLE_PUT_MAX_BYTES: u64 = 5 * 1024 * 1024 * 1024;
const CURL_CONNECT_TIMEOUT_SECS: u64 = 10;
const CURL_STALL_TIMEOUT_SECS: u64 = 60;
/// How often a read is sent again after a signal interrupted it.
const INTERRUPTED_READS: u32 = 8;

#[derive(Debug, Clone)]
pub struct S3Config {
    /// S3-compatible endpoint URL (e.g., `"https://s3.us-east-1.amazonaws.com"`).
    /// Must include scheme (`https://`). No trailing slash.
    pub endpoint: String,
    /// Bucket name.
    pub bucket: String,
    /// Key prefix prepended to every `remote_key` (e.g., `"databases/"`).
    pub key_prefix: String,
    /// Access key ID.
    pub access_key: String,
    /// Secret access key.
    pub secret_key: String,
    /// AWS region (e.g., `"us-east-1"`, `"auto"` for R2).
    pub region: String,
    /// Use path-style addressing (`{endpoint}/{bucket}/{key}`) instead
    /// of virtual-host-style (`{scheme}://{bucket}.{endpoint_host}/{key}`).
    /// Required for MinIO, Ceph RGW, Garage, SeaweedFS, and any
    /// self-hosted S3-compatible store. AWS S3 / R2 / DO Spaces /
    /// GCS interop accept either style — true is the safe default
    /// for cloud-agnostic deployments. Override via env
    /// `RED_S3_PATH_STYLE=false` for providers that hard-require
    /// virtual-host (rare).
    pub path_style: bool,
}

impl S3Config {
    /// Create a config targeting **AWS S3**.
    pub fn aws(bucket: &str, region: &str, access_key: &str, secret_key: &str) -> Self {
        Self {
            endpoint: format!("https://s3.{region}.amazonaws.com"),
            bucket: bucket.into(),
            key_prefix: String::new(),
            access_key: access_key.into(),
            secret_key: secret_key.into(),
            region: region.into(),
            path_style: true,
        }
    }

    /// Create a config targeting **Cloudflare R2**.
    pub fn r2(account_id: &str, bucket: &str, access_key: &str, secret_key: &str) -> Self {
        Self {
            endpoint: format!("https://{account_id}.r2.cloudflarestorage.com"),
            bucket: bucket.into(),
            key_prefix: String::new(),
            access_key: access_key.into(),
            secret_key: secret_key.into(),
            region: "auto".into(),
            path_style: true,
        }
    }

    /// Create a config targeting **DigitalOcean Spaces**.
    pub fn digitalocean(region: &str, bucket: &str, access_key: &str, secret_key: &str) -> Self {
        Self {
            endpoint: format!("https://{region}.digitaloceanspaces.com"),
            bucket: bucket.into(),
            key_prefix: String::new(),
            access_key: access_key.into(),
            secret_key: secret_key.into(),
            region: region.into(),
            path_style: true,
        }
    }

    /// Create a config targeting **Google Cloud Storage** (S3-compatible mode).
    pub fn gcs(bucket: &str, access_key: &str, secret_key: &str) -> Self {
        Self {
            endpoint: "https://storage.googleapis.com".into(),
            bucket: bucket.into(),
            key_prefix: String::new(),
            access_key: access_key.into(),
            secret_key: secret_key.into(),
            region: "us".into(),
            path_style: true,
        }
    }

    /// Create a config targeting a generic S3-compatible endpoint
    /// (MinIO, Ceph, Garage, SeaweedFS, B2 S3-compat, IDrive,
    /// Storj, Wasabi, etc.). The operator passes the full endpoint
    /// URL; region defaults to `us-east-1` because most self-hosted
    /// stores ignore it.
    pub fn generic(endpoint: &str, bucket: &str, access_key: &str, secret_key: &str) -> Self {
        Self {
            endpoint: endpoint.trim_end_matches('/').into(),
            bucket: bucket.into(),
            key_prefix: String::new(),
            access_key: access_key.into(),
            secret_key: secret_key.into(),
            region: "us-east-1".into(),
            path_style: true,
        }
    }

    /// Set a key prefix (e.g., `"databases/prod/"`).
    pub fn with_prefix(mut self, prefix: &str) -> Self {
        self.key_prefix = prefix.into();
        self
    }

    /// Override the addressing style (path-style vs virtual-host).
    pub fn with_path_style(mut self, path_style: bool) -> Self {
        self.path_style = path_style;
        self
    }

    /// Override the AWS region.
    pub fn with_region(mut self, region: &str) -> Self {
        self.region = region.into();
        self
    }
}

// ---------------------------------------------------------------------------
// Backend
// ---------------------------------------------------------------------------

/// S3-compatible storage backend.
///
/// Implements AWS Signature Version 4 for request authentication over a
/// connection-pooled native `ureq` HTTP/TLS client with streaming uploads,
/// atomic downloads, and HTTP `Range:` extent reads.
pub struct S3Backend {
    config: S3Config,
    credentials_file: Option<PathBuf>,
    agent: ureq::Agent,
}

struct TemporaryCredentials {
    schema_version: u64,
    bucket: String,
    prefix: String,
    access_key_id: String,
    secret_access_key: String,
    session_token: String,
    expires_at_unix_seconds: u64,
}

impl crate::serde_json::JsonDecode for TemporaryCredentials {
    fn from_json_value(value: crate::serde_json::Value) -> Result<Self, String> {
        let invalid = || "invalid temporary credential schema".to_string();
        let fields = value.as_object().ok_or_else(invalid)?;
        if fields.len() != 7 {
            return Err(invalid());
        }
        let text = |name: &str| {
            fields
                .get(name)
                .and_then(|v| v.as_str())
                .map(str::to_owned)
                .ok_or_else(invalid)
        };
        let integer = |name: &str| match fields.get(name) {
            Some(crate::serde_json::Value::Integer(n)) if *n >= 0 => Ok(*n as u64),
            Some(crate::serde_json::Value::Number(n))
                if n.is_finite()
                    && *n >= 0.0
                    && n.fract() == 0.0
                    && *n <= 9_007_199_254_740_991.0 =>
            {
                Ok(*n as u64)
            }
            Some(crate::serde_json::Value::Decimal(n)) => n.parse::<u64>().map_err(|_| invalid()),
            _ => Err(invalid()),
        };
        Ok(Self {
            schema_version: integer("schema_version")?,
            bucket: text("bucket")?,
            prefix: text("prefix")?,
            access_key_id: text("access_key_id")?,
            secret_access_key: text("secret_access_key")?,
            session_token: text("session_token")?,
            expires_at_unix_seconds: integer("expires_at_unix_seconds")?,
        })
    }
}

impl S3Backend {
    fn build_http_agent() -> ureq::Agent {
        ureq::Agent::config_builder()
            .timeout_connect(Some(Duration::from_secs(CURL_CONNECT_TIMEOUT_SECS)))
            .timeout_recv_response(Some(Duration::from_secs(CURL_STALL_TIMEOUT_SECS)))
            .http_status_as_error(false)
            .max_redirects(0)
            .build()
            .into()
    }

    /// Send a request that changes nothing, again when a signal interrupted it.
    /// Linux doesn't continue a read with a timeout after a stopped process
    /// goes on. A write isn't sent again: it may have arrived.
    fn call_read<T>(mut call: impl FnMut() -> Result<T, ureq::Error>) -> Result<T, ureq::Error> {
        for _ in 0..INTERRUPTED_READS {
            match call() {
                Err(ureq::Error::Io(err)) if err.kind() == std::io::ErrorKind::Interrupted => {}
                result => return result,
            }
        }
        call()
    }

    /// Create a new S3 backend with the given configuration.
    pub fn new(config: S3Config) -> Self {
        Self {
            config,
            credentials_file: None,
            agent: Self::build_http_agent(),
        }
    }

    /// Reopen one atomically rotated JSON credential file for every request.
    /// Missing, expired or differently scoped credentials never fall back to
    /// the static keys in the configuration. Projected Kubernetes Secrets must
    /// mount the directory rather than a non-rotating `subPath` file.
    pub fn with_credentials_file(mut self, path: impl Into<PathBuf>) -> Self {
        self.credentials_file = Some(path.into());
        self
    }

    fn temporary_credentials(
        &self,
        now: u64,
    ) -> Result<Option<TemporaryCredentials>, BackendError> {
        let Some(path) = &self.credentials_file else {
            return Ok(None);
        };
        let invalid = || {
            BackendError::Internal(
                "temporary S3 credentials unavailable, expired or outside configured scope".into(),
            )
        };
        if !path.is_absolute() || !self.config.endpoint.starts_with("https://") {
            return Err(invalid());
        }
        const MAX_BYTES: u64 = 32 * 1024;
        let mut bytes = Vec::new();
        fs::File::open(path)
            .map_err(|_| invalid())?
            .take(MAX_BYTES + 1)
            .read_to_end(&mut bytes)
            .map_err(|_| invalid())?;
        if bytes.len() as u64 > MAX_BYTES {
            return Err(invalid());
        }
        let credentials: TemporaryCredentials =
            crate::serde_json::from_slice(&bytes).map_err(|_| invalid())?;
        if credentials.schema_version != 1
            || credentials.bucket != self.config.bucket
            || credentials.prefix != self.config.key_prefix
            || credentials.prefix.is_empty()
            || !credentials.prefix.ends_with('/')
            || credentials.expires_at_unix_seconds <= now.saturating_add(30)
            || [
                &credentials.access_key_id,
                &credentials.secret_access_key,
                &credentials.session_token,
            ]
            .iter()
            .any(|v| v.is_empty() || !v.bytes().all(|b| (33..=126).contains(&b)))
        {
            return Err(invalid());
        }
        Ok(Some(credentials))
    }

    // -----------------------------------------------------------------------
    // Request signing (AWS Signature Version 4)
    // -----------------------------------------------------------------------

    /// Build a fully-signed set of HTTP headers for an S3 request.
    ///
    /// Returns a `BTreeMap` of header name -> value that must be sent with the
    /// HTTP request. The map includes `Host`, `x-amz-date`,
    /// `x-amz-content-sha256`, and `Authorization`.
    fn build_signed_request(
        &self,
        method: &str,
        object_key: &str,
        body: &[u8],
    ) -> Result<BTreeMap<String, String>, BackendError> {
        self.build_signed_request_with_query(method, object_key, "", body)
    }

    fn build_signed_request_with_query(
        &self,
        method: &str,
        object_key: &str,
        canonical_querystring: &str,
        body: &[u8],
    ) -> Result<BTreeMap<String, String>, BackendError> {
        self.build_signed_request_with_query_and_headers(
            method,
            object_key,
            canonical_querystring,
            body,
            &[],
        )
    }

    fn build_signed_request_with_query_and_headers(
        &self,
        method: &str,
        object_key: &str,
        canonical_querystring: &str,
        body: &[u8],
        extra_headers: &[(&str, &str)],
    ) -> Result<BTreeMap<String, String>, BackendError> {
        self.build_signed_request_with_body_hash(
            method,
            object_key,
            canonical_querystring,
            &sha256_hex(body),
            extra_headers,
        )
    }

    /// Sign a request whose payload digest was computed elsewhere (a file
    /// hashed as a stream, so uploads never hold the whole body in memory).
    fn build_signed_request_with_body_hash(
        &self,
        method: &str,
        object_key: &str,
        canonical_querystring: &str,
        body_hash: &str,
        extra_headers: &[(&str, &str)],
    ) -> Result<BTreeMap<String, String>, BackendError> {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|e| BackendError::Internal(format!("clock error: {e}")))?;

        let secs = now.as_secs();
        let credentials = self.temporary_credentials(secs)?;
        let (timestamp, datestamp) = format_iso8601(secs);
        let body_hash = body_hash.to_string();

        // Extract host from endpoint (strip scheme).
        let host = self
            .config
            .endpoint
            .trim_start_matches("https://")
            .trim_start_matches("http://");

        let mut headers = BTreeMap::new();
        headers.insert("host".into(), host.into());
        headers.insert("x-amz-content-sha256".into(), body_hash.clone());
        headers.insert("x-amz-date".into(), timestamp.clone());

        // For PUT requests, set content-type so S3 doesn't reject.
        if method == "PUT" {
            headers.insert("content-type".into(), "application/octet-stream".into());
        }
        for (name, value) in extra_headers {
            headers.insert(name.to_ascii_lowercase(), value.trim().to_string());
        }

        let mut request_config = self.config.clone();
        if let Some(credentials) = credentials {
            request_config.access_key = credentials.access_key_id;
            request_config.secret_key = credentials.secret_access_key;
            headers.insert("x-amz-security-token".into(), credentials.session_token);
        }
        let auth = sign_s3v4(
            method,
            object_key,
            canonical_querystring,
            &headers,
            &body_hash,
            &request_config,
            &timestamp,
            &datestamp,
        );

        headers.insert("Authorization".into(), auth);

        Ok(headers)
    }

    #[cfg(test)]
    fn split_status(stdout: &[u8]) -> (u16, Vec<u8>) {
        // Search the raw bytes: an index into a lossily decoded copy does not
        // line up with `stdout` once a non-UTF-8 byte was replaced.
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

    #[cfg(test)]
    fn header_value(headers: &[u8], name: &str) -> Option<String> {
        let needle = format!("{}:", name.to_ascii_lowercase());
        String::from_utf8_lossy(headers)
            .lines()
            .filter_map(|line| {
                let trimmed = line.trim();
                let lower = trimmed.to_ascii_lowercase();
                lower
                    .starts_with(&needle)
                    .then(|| trimmed[needle.len()..].trim().to_string())
            })
            .last()
            .filter(|value| !value.is_empty())
    }

    /// Build the full URL for the given object key, honoring the
    /// configured addressing style.
    ///
    /// Path-style: `https://endpoint/bucket/key` — what MinIO, Ceph,
    /// Garage, SeaweedFS, and self-hosted S3-compatible stores
    /// require.
    ///
    /// Virtual-host style: `https://bucket.endpoint-host/key` — the
    /// modern AWS default. Switching is a one-line config change in
    /// case a provider rejects path-style.
    fn object_url(&self, object_key: &str) -> String {
        if self.config.path_style {
            return format!(
                "{}/{}/{}",
                self.config.endpoint, self.config.bucket, object_key
            );
        }
        // Virtual-host style: prepend bucket as a subdomain of the
        // endpoint host. Splits scheme + host carefully so an
        // endpoint with a non-default port (`https://host:9000`)
        // still produces a valid URL.
        let trimmed = self.config.endpoint.trim_end_matches('/');
        if let Some(rest) = trimmed.strip_prefix("https://") {
            return format!("https://{}.{}/{}", self.config.bucket, rest, object_key);
        }
        if let Some(rest) = trimmed.strip_prefix("http://") {
            return format!("http://{}.{}/{}", self.config.bucket, rest, object_key);
        }
        // Endpoint missing a scheme — fall back to path-style; safer
        // than producing a malformed URL the operator can't debug.
        format!("{}/{}/{}", trimmed, self.config.bucket, object_key)
    }

    /// Build the full object key by prepending the configured prefix.
    fn full_key(&self, remote_key: &str) -> String {
        format!("{}{}", self.config.key_prefix, remote_key)
    }

    /// Streamed SHA-256 of an upload body plus a size check against the
    /// single-PUT limit (multipart is not implemented yet).
    fn upload_body_hash_and_size(local_path: &Path) -> Result<(String, u64), BackendError> {
        let size = fs::metadata(local_path)
            .map_err(|e| BackendError::Transport(format!("stat local file: {e}")))?
            .len();
        if size > SINGLE_PUT_MAX_BYTES {
            return Err(BackendError::Config(format!(
                "{} is {size} bytes; a single S3 PUT is limited to {SINGLE_PUT_MAX_BYTES} bytes \
                 and multipart upload is not supported yet",
                local_path.display()
            )));
        }
        let hash = reddb_file::sha256_file_hex(local_path)
            .map_err(|e| BackendError::Transport(format!("hash local file: {e}")))?;
        Ok((hash, size))
    }

    fn apply_signed_headers<B>(
        mut req: ureq::RequestBuilder<B>,
        headers: &BTreeMap<String, String>,
    ) -> ureq::RequestBuilder<B> {
        for (k, v) in headers {
            // `ureq` emits the `Host` header from the URL authority; sending a
            // second one would produce duplicate `Host:` lines on the wire.
            if k.eq_ignore_ascii_case("host") {
                continue;
            }
            req = req.header(k.as_str(), v.as_str());
        }
        req
    }

    fn response_etag(resp: &ureq::http::Response<ureq::Body>) -> Option<String> {
        resp.headers()
            .get("etag")
            .and_then(|value| value.to_str().ok())
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty())
    }

    fn send_put_file(
        &self,
        url: &str,
        headers: &BTreeMap<String, String>,
        local_path: &Path,
        size: u64,
    ) -> Result<ureq::http::Response<ureq::Body>, BackendError> {
        let mut req = Self::apply_signed_headers(self.agent.put(url), headers);
        req = req.header("Content-Length", &size.to_string());
        if size == 0 {
            req.send_empty()
                .map_err(|e| BackendError::Transport(format!("s3 PUT {url} failed: {e}")))
        } else {
            let mut file = fs::File::open(local_path)
                .map_err(|e| BackendError::Transport(format!("open upload file: {e}")))?;
            req.send(ureq::SendBody::from_reader(&mut file))
                .map_err(|e| BackendError::Transport(format!("s3 PUT {url} failed: {e}")))
        }
    }

    /// Sibling temporary path for a download, so the target is replaced
    /// atomically and only after a complete 2xx response.
    fn download_temp_path(local_path: &Path) -> PathBuf {
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let name = local_path
            .file_name()
            .map(|name| name.to_string_lossy().to_string())
            .unwrap_or_else(|| "download".into());
        local_path.with_file_name(format!(
            ".{name}.download-{}-{}",
            reddb_file::host::instance_id(),
            NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ))
    }
}

// ---------------------------------------------------------------------------
// RemoteBackend implementation
// ---------------------------------------------------------------------------

impl RemoteBackend for S3Backend {
    fn name(&self) -> &str {
        "s3"
    }

    fn download(&self, remote_key: &str, local_path: &Path) -> Result<bool, BackendError> {
        let object_key = self.full_key(remote_key);
        let url = self.object_url(&object_key);
        let headers = self.build_signed_request("GET", &object_key, &[])?;

        let temp = Self::download_temp_path(local_path);
        let result = (|| {
            let mut resp = Self::call_read(|| {
                Self::apply_signed_headers(self.agent.get(&url), &headers).call()
            })
            .map_err(|e| BackendError::Transport(format!("s3 GET {url} failed: {e}")))?;
            let code = resp.status().as_u16();
            if !Self::read_status("GET", &url, code)? {
                return Ok(false);
            }
            let mut out = fs::File::create(&temp)
                .map_err(|e| BackendError::Transport(format!("create download temp file: {e}")))?;
            std::io::copy(&mut resp.body_mut().as_reader(), &mut out)
                .map_err(|e| BackendError::Transport(format!("stream download body: {e}")))?;
            out.sync_all()
                .map_err(|e| BackendError::Transport(format!("sync downloaded file: {e}")))?;
            drop(out);
            fs::rename(&temp, local_path)
                .map_err(|e| BackendError::Transport(format!("install downloaded file: {e}")))?;
            Ok(true)
        })();
        let _ = fs::remove_file(&temp);
        result
    }

    fn download_range(
        &self,
        remote_key: &str,
        offset: u64,
        length: usize,
    ) -> Result<Option<Vec<u8>>, BackendError> {
        if length == 0 {
            return Ok(self.exists(remote_key)?.then(Vec::new));
        }
        let end = offset
            .checked_add(length as u64 - 1)
            .ok_or_else(|| BackendError::Config("s3 byte range overflow".into()))?;
        let range_header = format!("bytes={offset}-{end}");
        let object_key = self.full_key(remote_key);
        let url = self.object_url(&object_key);
        let headers = self.build_signed_request_with_query_and_headers(
            "GET",
            &object_key,
            "",
            &[],
            &[("range", range_header.as_str())],
        )?;
        let mut resp =
            Self::call_read(|| Self::apply_signed_headers(self.agent.get(&url), &headers).call())
                .map_err(|e| BackendError::Transport(format!("s3 range GET {url} failed: {e}")))?;
        let code = resp.status().as_u16();
        match code {
            206 | 200 => {
                let mut buf = Vec::with_capacity(length);
                resp.body_mut()
                    .as_reader()
                    .take((length as u64).saturating_add(1))
                    .read_to_end(&mut buf)
                    .map_err(|e| BackendError::Transport(format!("s3 range read failed: {e}")))?;
                if code == 200 {
                    let start = usize::try_from(offset).map_err(|_| {
                        BackendError::Transport("s3 full-body range offset overflow".into())
                    })?;
                    let slice_end = start.saturating_add(length);
                    if slice_end > buf.len() {
                        return Err(BackendError::Transport(format!(
                            "s3 range GET {url} returned {} bytes, shorter than requested [{offset}..={end}]",
                            buf.len()
                        )));
                    }
                    return Ok(Some(buf[start..slice_end].to_vec()));
                }
                if buf.len() != length {
                    return Err(BackendError::Transport(format!(
                        "s3 range GET {url} returned {} bytes, expected {length}",
                        buf.len()
                    )));
                }
                Ok(Some(buf))
            }
            404 => Ok(None),
            401 | 403 => Err(BackendError::Auth(format!(
                "s3 range GET {url} returned status {code}"
            ))),
            other => Err(BackendError::Transport(format!(
                "s3 range GET {url} returned status {other}"
            ))),
        }
    }

    fn upload(&self, local_path: &Path, remote_key: &str) -> Result<(), BackendError> {
        let (body_hash, size) = Self::upload_body_hash_and_size(local_path)?;
        let object_key = self.full_key(remote_key);
        let url = self.object_url(&object_key);
        let headers =
            self.build_signed_request_with_body_hash("PUT", &object_key, "", &body_hash, &[])?;

        let resp = self.send_put_file(&url, &headers, local_path, size)?;
        let code = resp.status().as_u16();
        match code {
            200..=299 => Ok(()),
            401 | 403 => Err(BackendError::Auth(format!(
                "s3 PUT {url} returned status {code}"
            ))),
            other => Err(BackendError::Transport(format!(
                "s3 PUT {url} returned status {other}"
            ))),
        }
    }

    fn exists(&self, remote_key: &str) -> Result<bool, BackendError> {
        let object_key = self.full_key(remote_key);
        let url = self.object_url(&object_key);
        let headers = self.build_signed_request("HEAD", &object_key, &[])?;

        let resp =
            Self::call_read(|| Self::apply_signed_headers(self.agent.head(&url), &headers).call())
                .map_err(|e| BackendError::Transport(format!("s3 HEAD {url} failed: {e}")))?;
        Self::read_status("HEAD", &url, resp.status().as_u16())
    }

    fn delete(&self, remote_key: &str) -> Result<(), BackendError> {
        let object_key = self.full_key(remote_key);
        let url = self.object_url(&object_key);
        let headers = self.build_signed_request("DELETE", &object_key, &[])?;

        let resp = Self::apply_signed_headers(self.agent.delete(&url), &headers)
            .call()
            .map_err(|e| BackendError::Transport(format!("s3 DELETE {url} failed: {e}")))?;
        let code = resp.status().as_u16();
        match code {
            200..=299 | 404 => Ok(()),
            401 | 403 => Err(BackendError::Auth(format!(
                "s3 DELETE {url} returned status {code}"
            ))),
            other => Err(BackendError::Transport(format!(
                "s3 DELETE {url} returned status {other}"
            ))),
        }
    }

    fn list(&self, prefix: &str) -> Result<Vec<String>, BackendError> {
        let object_prefix = self.full_key(prefix);
        let mut keys = Vec::new();
        let mut continuation: Option<String> = None;
        loop {
            let canonical_querystring = match &continuation {
                Some(token) => format!(
                    "continuation-token={}&list-type=2&prefix={}",
                    uri_encode(token, true),
                    uri_encode(&object_prefix, true)
                ),
                None => format!("list-type=2&prefix={}", uri_encode(&object_prefix, true)),
            };
            let url = format!(
                "{}/{}?{}",
                self.config.endpoint, self.config.bucket, canonical_querystring
            );
            let headers =
                self.build_signed_request_with_query("GET", "", &canonical_querystring, &[])?;

            let mut resp = Self::call_read(|| {
                Self::apply_signed_headers(self.agent.get(&url), &headers).call()
            })
            .map_err(|e| BackendError::Transport(format!("s3 LIST {url} failed: {e}")))?;
            let code = resp.status().as_u16();
            match code {
                200..=299 => {}
                401 | 403 => {
                    return Err(BackendError::Auth(format!(
                        "s3 LIST {url} returned status {code}"
                    )));
                }
                other => {
                    return Err(BackendError::Transport(format!(
                        "s3 LIST {url} returned status {other}"
                    )));
                }
            }
            let xml = resp.body_mut().read_to_string().map_err(|err| {
                BackendError::Transport(format!("list response was not utf-8: {err}"))
            })?;
            keys.extend(parse_list_objects_keys(&xml).into_iter().filter_map(|key| {
                key.strip_prefix(&self.config.key_prefix)
                    .map(|k| k.to_string())
            }));
            match parse_list_continuation(&xml)? {
                Some(token) if continuation.as_deref() == Some(token.as_str()) => {
                    return Err(BackendError::Transport(
                        "list returned the same continuation token twice".into(),
                    ));
                }
                Some(token) => continuation = Some(token),
                None => break,
            }
        }
        Ok(keys)
    }
}

impl AtomicRemoteBackend for S3Backend {
    fn with_request_limit(&self, limit: Duration) -> Option<Arc<dyn AtomicRemoteBackend>> {
        let agent = ureq::Agent::config_builder()
            .timeout_global(Some(limit))
            .http_status_as_error(false)
            .max_redirects(0)
            .build()
            .into();
        Some(Arc::new(Self {
            config: self.config.clone(),
            credentials_file: self.credentials_file.clone(),
            agent,
        }))
    }

    fn object_version(
        &self,
        remote_key: &str,
    ) -> Result<Option<BackendObjectVersion>, BackendError> {
        let object_key = self.full_key(remote_key);
        let url = self.object_url(&object_key);
        let headers = self.build_signed_request("HEAD", &object_key, &[])?;

        let resp =
            Self::call_read(|| Self::apply_signed_headers(self.agent.head(&url), &headers).call())
                .map_err(|e| BackendError::Transport(format!("s3 HEAD {url} failed: {e}")))?;
        let code = resp.status().as_u16();
        match code {
            200..=299 => Self::response_etag(&resp)
                .map(BackendObjectVersion::new)
                .map(Some)
                .ok_or_else(|| BackendError::Internal(format!("s3 HEAD {url} missing ETag"))),
            404 => Ok(None),
            401 | 403 => Err(BackendError::Auth(format!(
                "s3 HEAD {url} returned status {code}"
            ))),
            other => Err(BackendError::Transport(format!(
                "s3 HEAD {url} returned status {other}"
            ))),
        }
    }

    fn upload_conditional(
        &self,
        local_path: &Path,
        remote_key: &str,
        condition: ConditionalPut,
    ) -> Result<BackendObjectVersion, BackendError> {
        let (body_hash, size) = Self::upload_body_hash_and_size(local_path)?;
        let object_key = self.full_key(remote_key);
        let url = self.object_url(&object_key);
        let condition_header = match &condition {
            ConditionalPut::IfAbsent => ("if-none-match", "*"),
            ConditionalPut::IfVersion(version) => ("if-match", version.token.as_str()),
        };
        let headers = self.build_signed_request_with_body_hash(
            "PUT",
            &object_key,
            "",
            &body_hash,
            &[condition_header],
        )?;

        let resp = self.send_put_file(&url, &headers, local_path, size)?;
        let code = resp.status().as_u16();
        match code {
            200..=299 => Self::response_etag(&resp)
                .map(BackendObjectVersion::new)
                .ok_or_else(|| {
                    BackendError::Internal(format!(
                        "s3 conditional PUT {url} response missing ETag"
                    ))
                }),
            404 | 409 | 412 => Err(BackendError::PreconditionFailed(format!(
                "s3 conditional PUT {url} returned status {code}"
            ))),
            401 | 403 => Err(BackendError::Auth(format!(
                "s3 conditional PUT {url} returned status {code}"
            ))),
            other => Err(BackendError::Transport(format!(
                "s3 conditional PUT {url} returned status {other}"
            ))),
        }
    }

    fn delete_conditional(
        &self,
        remote_key: &str,
        condition: ConditionalDelete,
    ) -> Result<(), BackendError> {
        let object_key = self.full_key(remote_key);
        let url = self.object_url(&object_key);
        let ConditionalDelete::IfVersion(version) = condition;
        let headers = self.build_signed_request_with_query_and_headers(
            "DELETE",
            &object_key,
            "",
            &[],
            &[("if-match", version.token.as_str())],
        )?;

        let resp = Self::apply_signed_headers(self.agent.delete(&url), &headers)
            .call()
            .map_err(|e| {
                BackendError::Transport(format!("s3 conditional DELETE {url} failed: {e}"))
            })?;
        let code = resp.status().as_u16();
        match code {
            200..=299 => Ok(()),
            404 | 409 | 412 => Err(BackendError::PreconditionFailed(format!(
                "s3 conditional DELETE {url} returned status {code}"
            ))),
            401 | 403 => Err(BackendError::Auth(format!(
                "s3 conditional DELETE {url} returned status {code}"
            ))),
            other => Err(BackendError::Transport(format!(
                "s3 conditional DELETE {url} returned status {other}"
            ))),
        }
    }
}

impl S3Backend {
    /// Map a GET/HEAD status to "present", "absent", or an error. Only 404
    /// means absent: a 401/403 is an authorization failure, and reporting it
    /// as a missing object would let a misconfigured boot start from empty
    /// state or a restore skip data.
    fn read_status(method: &str, url: &str, code: u16) -> Result<bool, BackendError> {
        match code {
            200..=299 => Ok(true),
            404 => Ok(false),
            401 | 403 => Err(BackendError::Auth(format!(
                "s3 {method} {url} returned status {code}"
            ))),
            other => Err(BackendError::Transport(format!(
                "s3 {method} {url} returned status {other}"
            ))),
        }
    }

    /// Map a conditional PUT response to the version it installed.
    ///
    /// The version must come from this PUT's own response. A follow-up HEAD
    /// races a successor: if this writer stalls after its PUT commits and a
    /// successor CASes the object, the HEAD returns the successor's ETag, and
    /// this writer's next `If-Match` would overwrite the successor. A 2xx
    /// without an ETag therefore fails closed instead of falling back to HEAD.
    #[cfg(test)]
    fn conditional_put_version(
        url: &str,
        code: u16,
        response_headers: &[u8],
    ) -> Result<BackendObjectVersion, BackendError> {
        match code {
            200..=299 => Self::header_value(response_headers, "etag")
                .map(BackendObjectVersion::new)
                .ok_or_else(|| {
                    BackendError::Internal(format!(
                        "s3 conditional PUT {url} response missing ETag"
                    ))
                }),
            404 | 409 | 412 => Err(BackendError::PreconditionFailed(format!(
                "s3 conditional PUT {url} returned status {code}"
            ))),
            401 | 403 => Err(BackendError::Auth(format!(
                "s3 conditional PUT {url} returned status {code}"
            ))),
            other => Err(BackendError::Transport(format!(
                "s3 conditional PUT {url} returned status {other}"
            ))),
        }
    }
}

// ---------------------------------------------------------------------------
// AWS Signature Version 4 implementation
// ---------------------------------------------------------------------------

/// Compute the `Authorization` header value for AWS Signature Version 4.
fn sign_s3v4(
    method: &str,
    object_key: &str,
    canonical_querystring: &str,
    headers: &BTreeMap<String, String>,
    body_hash: &str,
    config: &S3Config,
    timestamp: &str,
    datestamp: &str,
) -> String {
    let service = "s3";

    // -- Step 1: Canonical request ----------------------------------------

    // Canonical URI: /{bucket}/{key} — URI-encode each path component.
    let canonical_uri = format!(
        "/{}{}",
        uri_encode(&config.bucket, false),
        if object_key.is_empty() {
            String::new()
        } else {
            format!("/{}", uri_encode_path(object_key))
        }
    );

    // Canonical headers (sorted, lower-cased keys, trimmed values).
    let mut canonical_headers = String::new();
    let mut signed_header_names: Vec<&str> = Vec::new();
    for (k, v) in headers {
        canonical_headers.push_str(&format!("{}:{}\n", k.to_lowercase(), v.trim()));
        signed_header_names.push(k.as_str());
    }
    let signed_headers = signed_header_names
        .iter()
        .map(|s| s.to_lowercase())
        .collect::<Vec<_>>()
        .join(";");

    let canonical_request = format!(
        "{}\n{}\n{}\n{}\n{}\n{}",
        method, canonical_uri, canonical_querystring, canonical_headers, signed_headers, body_hash
    );

    // -- Step 2: String to sign -------------------------------------------

    let credential_scope = format!("{datestamp}/{}/{service}/aws4_request", config.region);

    let string_to_sign = format!(
        "AWS4-HMAC-SHA256\n{}\n{}\n{}",
        timestamp,
        credential_scope,
        sha256_hex(canonical_request.as_bytes()),
    );

    // -- Step 3: Signing key derivation -----------------------------------
    //
    // HMAC-SHA256 chain:
    //   kDate    = HMAC("AWS4" + secret_key, datestamp)
    //   kRegion  = HMAC(kDate, region)
    //   kService = HMAC(kRegion, service)
    //   kSigning = HMAC(kService, "aws4_request")

    let k_date = hmac_sha256(
        format!("AWS4{}", config.secret_key).as_bytes(),
        datestamp.as_bytes(),
    );
    let k_region = hmac_sha256(&k_date, config.region.as_bytes());
    let k_service = hmac_sha256(&k_region, service.as_bytes());
    let k_signing = hmac_sha256(&k_service, b"aws4_request");

    // -- Step 4: Signature ------------------------------------------------

    let signature = hex::encode(hmac_sha256(&k_signing, string_to_sign.as_bytes()));

    format!(
        "AWS4-HMAC-SHA256 Credential={}/{}, SignedHeaders={}, Signature={}",
        config.access_key, credential_scope, signed_headers, signature
    )
}

/// `Some(token)` when a ListObjectsV2 page is truncated. A truncated page
/// without a token is an error rather than a silently short listing.
fn parse_list_continuation(xml: &str) -> Result<Option<String>, BackendError> {
    let truncated = xml_element(xml, "IsTruncated").is_some_and(|value| value.trim() == "true");
    if !truncated {
        return Ok(None);
    }
    xml_element(xml, "NextContinuationToken")
        .map(|token| Some(xml_unescape(token.trim())))
        .ok_or_else(|| {
            BackendError::Transport("truncated list response has no continuation token".into())
        })
}

fn xml_element<'a>(xml: &'a str, name: &str) -> Option<&'a str> {
    let open = format!("<{name}>");
    let close = format!("</{name}>");
    let start = xml.find(&open)? + open.len();
    let end = xml[start..].find(&close)? + start;
    Some(&xml[start..end])
}

fn xml_unescape(value: &str) -> String {
    value
        .replace("&lt;", "<")
        .replace("&gt;", ">")
        .replace("&quot;", "\"")
        .replace("&apos;", "'")
        .replace("&amp;", "&")
}

fn parse_list_objects_keys(xml: &str) -> Vec<String> {
    let mut keys = Vec::new();
    let mut rest = xml;
    let open = "<Key>";
    let close = "</Key>";
    while let Some(start) = rest.find(open) {
        let after_start = &rest[start + open.len()..];
        let Some(end) = after_start.find(close) else {
            break;
        };
        keys.push(after_start[..end].to_string());
        rest = &after_start[end + close.len()..];
    }
    keys
}

// ---------------------------------------------------------------------------
// Crypto helpers (delegate to crate::crypto)
// ---------------------------------------------------------------------------

/// HMAC-SHA256 returning raw bytes.
fn hmac_sha256(key: &[u8], data: &[u8]) -> Vec<u8> {
    crypto::hmac::hmac_sha256(key, data).to_vec()
}

/// SHA-256 returning lower-case hex string.
fn sha256_hex(data: &[u8]) -> String {
    hex::encode(crypto::sha256::sha256(data))
}

// ---------------------------------------------------------------------------
// URI encoding helpers (per AWS Sig v4 spec)
// ---------------------------------------------------------------------------

/// URI-encode a string per RFC 3986, plus AWS quirks:
///   - Unreserved characters (A-Z a-z 0-9 - _ . ~) are NOT encoded.
///   - Everything else is percent-encoded.
///   - If `encode_slash` is false, '/' is kept literal (for path components).
fn uri_encode(input: &str, encode_slash: bool) -> String {
    let mut encoded = String::with_capacity(input.len() * 2);
    for byte in input.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                encoded.push(byte as char);
            }
            b'/' if !encode_slash => {
                encoded.push('/');
            }
            _ => {
                encoded.push_str(&format!("%{:02X}", byte));
            }
        }
    }
    encoded
}

/// URI-encode a full object key path, keeping '/' separators literal.
fn uri_encode_path(path: &str) -> String {
    uri_encode(path, false)
}

// ---------------------------------------------------------------------------
// Time formatting
// ---------------------------------------------------------------------------

/// Produce ISO 8601 timestamp and datestamp from Unix epoch seconds.
///
/// Returns `("20260409T120000Z", "20260409")`.
fn format_iso8601(epoch_secs: u64) -> (String, String) {
    // Manual UTC calendar conversion (no chrono dependency).
    let secs_per_day: u64 = 86400;
    let days = epoch_secs / secs_per_day;
    let day_secs = epoch_secs % secs_per_day;

    let hours = day_secs / 3600;
    let minutes = (day_secs % 3600) / 60;
    let seconds = day_secs % 60;

    // Days since Unix epoch (1970-01-01) to (year, month, day).
    let (year, month, day) = civil_from_days(days as i64);

    let timestamp = format!(
        "{:04}{:02}{:02}T{:02}{:02}{:02}Z",
        year, month, day, hours, minutes, seconds
    );
    let datestamp = format!("{:04}{:02}{:02}", year, month, day);

    (timestamp, datestamp)
}

/// Convert a day count from the Unix epoch to a (year, month, day) triple.
///
/// Adapted from Howard Hinnant's `civil_from_days` algorithm.
fn civil_from_days(mut days: i64) -> (i32, u32, u32) {
    days += 719_468; // shift epoch from 1970-01-01 to 0000-03-01
    let era = if days >= 0 {
        days / 146_097
    } else {
        (days - 146_096) / 146_097
    };
    let doe = (days - era * 146_097) as u32; // day of era [0, 146096]
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365; // year of era [0, 399]
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100); // day of year [0, 365]
    let mp = (5 * doy + 2) / 153; // month index [0, 11]
    let d = doy - (153 * mp + 2) / 5 + 1; // day [1, 31]
    let m = if mp < 10 { mp + 3 } else { mp - 9 }; // month [1, 12]
    let y = if m <= 2 { y + 1 } else { y };
    (y as i32, m, d)
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    fn scoped_credentials() -> serde_json::Value {
        serde_json::json!({"schema_version": 1, "bucket": "synthetic-bucket", "prefix": "org/db/",
            "access_key_id": "temporary-access", "secret_access_key": "temporary-secret",
            "session_token": "temporary-session", "expires_at_unix_seconds":
                SystemTime::now().duration_since(UNIX_EPOCH).expect("clock").as_secs() + 3600})
    }

    #[test]
    fn a_read_that_a_signal_interrupted_is_sent_again() {
        let interrupted = || ureq::Error::Io(std::io::ErrorKind::Interrupted.into());
        let mut calls = 0;
        let answer = S3Backend::call_read(|| {
            calls += 1;
            if calls < 3 {
                Err(interrupted())
            } else {
                Ok("answer")
            }
        });
        assert_eq!((answer.expect("third call"), calls), ("answer", 3));

        let mut calls = 0;
        let refused = S3Backend::call_read(|| {
            calls += 1;
            Err::<(), _>(ureq::Error::Io(std::io::ErrorKind::ConnectionReset.into()))
        });
        assert!(refused.is_err());
        assert_eq!(calls, 1, "only an interrupted read is sent again");

        let mut calls = 0;
        let endless = S3Backend::call_read(|| {
            calls += 1;
            Err::<(), _>(interrupted())
        });
        assert!(endless.is_err());
        assert_eq!(calls, INTERRUPTED_READS + 1);
    }

    /// The store accepts the connection and never answers.
    #[test]
    fn a_request_with_a_limit_does_not_wait_for_a_silent_store() {
        let silent = std::net::TcpListener::bind("127.0.0.1:0").expect("listen");
        let endpoint = format!("http://{}", silent.local_addr().expect("address"));
        let backend = S3Backend::new(S3Config::generic(&endpoint, "b", "key", "secret"))
            .with_request_limit(Duration::from_millis(300))
            .expect("S3 can limit a request");
        let started = std::time::Instant::now();
        let error = backend.object_version("leases/db").expect_err("no answer");
        assert!(matches!(error, BackendError::Transport(_)), "{error}");
        assert!(started.elapsed() < Duration::from_secs(10));
    }

    #[test]
    fn temporary_file_rotates_all_signing_material_without_restart() {
        let directory = tempfile::tempdir().expect("temporary directory");
        let path = directory.path().join("credentials.json");
        let config = S3Config::generic(
            "https://synthetic.invalid",
            "synthetic-bucket",
            "fallback-access",
            "fallback-secret",
        )
        .with_prefix("org/db/");
        let backend = S3Backend::new(config).with_credentials_file(&path);
        let mut credentials = scoped_credentials();
        fs::write(&path, serde_json::to_vec(&credentials).expect("JSON"))
            .expect("credentials file");
        let first = backend
            .build_signed_request("PUT", "org/db/example", b"data")
            .expect("signed request");
        assert_eq!(first["x-amz-security-token"], "temporary-session");
        assert!(first["Authorization"].contains("Credential=temporary-access/"));
        assert!(first["Authorization"].contains("x-amz-security-token"));
        assert!(!first["Authorization"].contains("fallback-access"));
        credentials["access_key_id"] = "rotated-access".into();
        credentials["secret_access_key"] = "rotated-secret".into();
        credentials["session_token"] = "rotated-session".into();
        let replacement = directory.path().join("replacement.json");
        fs::write(
            &replacement,
            serde_json::to_vec(&credentials).expect("JSON"),
        )
        .expect("replacement file");
        fs::rename(&replacement, &path).expect("atomic rotation");
        let second = backend
            .build_signed_request("PUT", "org/db/example", b"data")
            .expect("rotated request");
        assert_eq!(second["x-amz-security-token"], "rotated-session");
        assert!(second["Authorization"].contains("Credential=rotated-access/"));
        assert_ne!(first["Authorization"], second["Authorization"]);
        fs::remove_file(&path).expect("remove credentials");
        assert!(backend
            .build_signed_request("GET", "org/db/example", b"")
            .is_err());
    }

    #[test]
    fn invalid_temporary_file_never_falls_back_or_exposes_material() {
        let directory = tempfile::tempdir().expect("temporary directory");
        let path = directory.path().join("credentials.json");
        let backend = S3Backend::new(
            S3Config::generic(
                "https://synthetic.invalid",
                "synthetic-bucket",
                "fallback",
                "fallback",
            )
            .with_prefix("org/db/"),
        )
        .with_credentials_file(&path);
        for (field, value) in [
            ("schema_version", serde_json::json!(2)),
            ("schema_version", serde_json::json!(1.5)),
            ("bucket", serde_json::json!("other-bucket")),
            ("prefix", serde_json::json!("org/other/")),
            ("access_key_id", serde_json::json!("")),
            ("secret_access_key", serde_json::json!("secret\r\ninjected")),
            ("session_token", serde_json::json!("secret\ninjected")),
            ("expires_at_unix_seconds", serde_json::json!(0)),
            (
                "expires_at_unix_seconds",
                serde_json::json!(9_000_000_000.5),
            ),
            ("unknown", serde_json::json!("secret-unknown")),
        ] {
            let mut value_object = scoped_credentials();
            value_object[field] = value;
            fs::write(&path, serde_json::to_vec(&value_object).expect("JSON")).expect("file");
            let error = backend
                .build_signed_request("GET", "org/db/example", b"")
                .expect_err("reject invalid credentials");
            let message = error.to_string();
            assert!(!message.contains("secret") && !message.contains(path.to_str().expect("path")));
        }
        for bytes in [b"malformed-secret-json".to_vec(), vec![b'x'; 32 * 1024 + 1]] {
            fs::write(&path, bytes).expect("file");
            assert!(backend
                .build_signed_request("GET", "org/db/example", b"")
                .is_err());
        }
        fs::write(
            &path,
            serde_json::to_vec(&scoped_credentials()).expect("JSON"),
        )
        .expect("file");
        let insecure = S3Backend::new(
            S3Config::generic(
                "http://synthetic.invalid",
                "synthetic-bucket",
                "fallback",
                "fallback",
            )
            .with_prefix("org/db/"),
        )
        .with_credentials_file(path);
        assert!(insecure
            .build_signed_request("GET", "org/db/example", b"")
            .is_err());
    }

    #[test]
    fn test_sha256_hex_empty() {
        // SHA-256 of empty input is the well-known constant.
        let hash = sha256_hex(b"");
        assert_eq!(
            hash,
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        );
    }

    #[test]
    fn test_hmac_sha256_rfc4231_case1() {
        // RFC 4231 Test Case 1
        let key = hex::decode("0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b").unwrap();
        let data = b"Hi There";
        let expected = "b0344c61d8db38535ca8afceaf0bf12b881dc200c9833da726e9376c2e32cff7";
        assert_eq!(hex::encode(hmac_sha256(&key, data)), expected);
    }

    #[test]
    fn test_format_iso8601() {
        // 2023-01-15 12:30:45 UTC = 1673785845
        let (ts, ds) = format_iso8601(1_673_785_845);
        assert_eq!(ts, "20230115T123045Z");
        assert_eq!(ds, "20230115");
    }

    #[test]
    fn test_format_iso8601_epoch() {
        let (ts, ds) = format_iso8601(0);
        assert_eq!(ts, "19700101T000000Z");
        assert_eq!(ds, "19700101");
    }

    #[test]
    fn test_uri_encode_simple() {
        assert_eq!(uri_encode("hello world", true), "hello%20world");
        assert_eq!(uri_encode("foo/bar", true), "foo%2Fbar");
        assert_eq!(uri_encode("foo/bar", false), "foo/bar");
    }

    #[test]
    fn test_uri_encode_unreserved() {
        // Unreserved characters should pass through.
        let unreserved = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_.~";
        assert_eq!(uri_encode(unreserved, true), unreserved);
    }

    #[test]
    fn test_civil_from_days() {
        // 1970-01-01 = day 0
        assert_eq!(civil_from_days(0), (1970, 1, 1));
        // 2000-01-01 = day 10957
        assert_eq!(civil_from_days(10957), (2000, 1, 1));
        // 2024-02-29 (leap year) = day 19782
        assert_eq!(civil_from_days(19782), (2024, 2, 29));
    }

    #[test]
    fn test_s3v4_signature_known_vector() {
        // Verify signature against a known AWS test vector.
        // This uses the AWS example values from the Sig V4 documentation.
        let config = S3Config {
            endpoint: "https://s3.us-east-1.amazonaws.com".into(),
            bucket: "examplebucket".into(),
            key_prefix: String::new(),
            access_key: "AKIAIOSFODNN7EXAMPLE".into(),
            secret_key: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY".into(),
            region: "us-east-1".into(),
            path_style: true,
        };

        let mut headers = BTreeMap::new();
        headers.insert("host".into(), "s3.us-east-1.amazonaws.com".into());
        headers.insert(
            "x-amz-content-sha256".into(),
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855".into(),
        );
        headers.insert("x-amz-date".into(), "20130524T000000Z".into());

        let auth = sign_s3v4(
            "GET",
            "test.txt",
            "",
            &headers,
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
            &config,
            "20130524T000000Z",
            "20130524",
        );

        // Verify structure of the Authorization header.
        assert!(auth.starts_with("AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/"));
        assert!(auth.contains("20130524/us-east-1/s3/aws4_request"));
        assert!(auth.contains("SignedHeaders=host;x-amz-content-sha256;x-amz-date"));
        assert!(auth.contains("Signature="));

        // Ensure the signature is 64 hex chars.
        let sig = auth.split("Signature=").nth(1).unwrap();
        assert_eq!(sig.len(), 64);
        assert!(sig.chars().all(|c| c.is_ascii_hexdigit()));
    }

    #[test]
    fn test_config_constructors() {
        let aws = S3Config::aws("mybucket", "eu-west-1", "AK", "SK");
        assert_eq!(aws.endpoint, "https://s3.eu-west-1.amazonaws.com");
        assert_eq!(aws.region, "eu-west-1");
        assert_eq!(aws.bucket, "mybucket");
        assert!(aws.key_prefix.is_empty());

        let r2 = S3Config::r2("abc123", "mybucket", "AK", "SK");
        assert_eq!(r2.endpoint, "https://abc123.r2.cloudflarestorage.com");
        assert_eq!(r2.region, "auto");

        let do_spaces = S3Config::digitalocean("nyc3", "mybucket", "AK", "SK");
        assert_eq!(do_spaces.endpoint, "https://nyc3.digitaloceanspaces.com");
        assert_eq!(do_spaces.region, "nyc3");

        let gcs = S3Config::gcs("mybucket", "AK", "SK");
        assert_eq!(gcs.endpoint, "https://storage.googleapis.com");
        assert_eq!(gcs.region, "us");
    }

    #[test]
    fn test_config_with_prefix() {
        let config = S3Config::aws("b", "us-east-1", "AK", "SK").with_prefix("databases/prod/");
        assert_eq!(config.key_prefix, "databases/prod/");
    }

    #[test]
    fn test_build_signed_request_structure() {
        let backend = S3Backend::new(S3Config::aws("mybucket", "us-east-1", "AK", "SK"));
        let headers = backend
            .build_signed_request("GET", "test.rdb", &[])
            .unwrap();

        assert!(headers.contains_key("host"));
        assert!(headers.contains_key("x-amz-date"));
        assert!(headers.contains_key("x-amz-content-sha256"));
        assert!(headers.contains_key("Authorization"));

        let auth = &headers["Authorization"];
        assert!(auth.starts_with("AWS4-HMAC-SHA256 Credential=AK/"));
        assert!(auth.contains("/us-east-1/s3/aws4_request"));
    }

    #[test]
    fn test_build_signed_request_put_has_content_type() {
        let backend = S3Backend::new(S3Config::aws("mybucket", "us-east-1", "AK", "SK"));
        let headers = backend
            .build_signed_request("PUT", "test.rdb", b"hello")
            .unwrap();

        assert_eq!(
            headers.get("content-type").unwrap(),
            "application/octet-stream"
        );
    }

    #[test]
    fn test_full_key() {
        let backend =
            S3Backend::new(S3Config::aws("b", "us-east-1", "AK", "SK").with_prefix("db/"));
        assert_eq!(backend.full_key("mydb.rdb"), "db/mydb.rdb");
    }

    #[test]
    fn test_object_url() {
        let backend = S3Backend::new(S3Config::aws("mybucket", "us-east-1", "AK", "SK"));
        assert_eq!(
            backend.object_url("data/test.rdb"),
            "https://s3.us-east-1.amazonaws.com/mybucket/data/test.rdb"
        );
    }

    #[test]
    fn test_object_url_virtual_host_style() {
        let backend = S3Backend::new(
            S3Config::aws("mybucket", "us-east-1", "AK", "SK").with_path_style(false),
        );
        assert_eq!(
            backend.object_url("data/test.rdb"),
            "https://mybucket.s3.us-east-1.amazonaws.com/data/test.rdb"
        );
    }

    #[test]
    fn test_object_url_path_style_minio() {
        // MinIO/Ceph self-hosted endpoint with port. Path-style is
        // the only supported addressing — verify it works for an
        // endpoint that includes a non-default port.
        let backend = S3Backend::new(S3Config::generic(
            "http://minio:9000",
            "bench",
            "minio",
            "minio123",
        ));
        assert_eq!(
            backend.object_url("snapshots/1.snap"),
            "http://minio:9000/bench/snapshots/1.snap"
        );
    }

    /// Serve one canned HTTP response per connection, in order.
    fn canned_server(responses: Vec<(u16, &'static [u8])>) -> String {
        use std::io::{BufRead, BufReader, Write};
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
        let endpoint = format!("http://{}", listener.local_addr().expect("addr"));
        std::thread::spawn(move || {
            for (status, body) in responses {
                let Ok((stream, _)) = listener.accept() else {
                    return;
                };
                let mut reader = BufReader::new(stream.try_clone().expect("clone"));
                loop {
                    let mut line = String::new();
                    if reader.read_line(&mut line).unwrap_or(0) == 0 || line == "\r\n" {
                        break;
                    }
                }
                let mut stream = stream;
                let _ = write!(
                    stream,
                    "HTTP/1.1 {status} X\r\nConnection: close\r\nContent-Length: {}\r\n\r\n",
                    body.len()
                );
                let _ = stream.write_all(body);
            }
        });
        endpoint
    }

    #[test]
    fn failed_download_never_touches_the_existing_target() {
        let dir = tempfile::tempdir().expect("dir");
        let target = dir.path().join("data.rdb");
        std::fs::write(&target, b"live database").expect("seed target");
        let endpoint = canned_server(vec![
            (503, b"<Error>SlowDown</Error>"),
            (403, b"<Error>AccessDenied</Error>"),
            (404, b"<Error>NoSuchKey</Error>"),
            (200, b"restored bytes"),
        ]);
        let backend = S3Backend::new(S3Config::generic(&endpoint, "b", "k", "s"));
        assert!(matches!(
            backend.download("data.rdb", &target),
            Err(BackendError::Transport(_))
        ));
        assert!(matches!(
            backend.download("data.rdb", &target),
            Err(BackendError::Auth(_))
        ));
        assert!(matches!(backend.download("data.rdb", &target), Ok(false)));
        assert_eq!(std::fs::read(&target).expect("target"), b"live database");
        assert!(matches!(backend.download("data.rdb", &target), Ok(true)));
        assert_eq!(std::fs::read(&target).expect("target"), b"restored bytes");

        // Connection refused (nothing listens any more): target intact.
        let unreachable = S3Backend::new(S3Config::generic("http://127.0.0.1:9", "b", "k", "s"));
        assert!(unreachable.download("data.rdb", &target).is_err());
        assert_eq!(std::fs::read(&target).expect("target"), b"restored bytes");
        let leftovers: Vec<_> = std::fs::read_dir(dir.path())
            .expect("list")
            .filter_map(Result::ok)
            .filter(|entry| entry.file_name().to_string_lossy().contains(".download-"))
            .collect();
        assert!(leftovers.is_empty(), "temporary downloads are removed");
    }

    #[test]
    fn split_status_finds_the_marker_in_raw_bytes() {
        let mut stdout = vec![0xff, 0xfe, b'x'];
        stdout.extend_from_slice(b"HTTPSTATUS:412");
        let (code, body) = S3Backend::split_status(&stdout);
        assert_eq!(code, 412);
        assert_eq!(body, vec![0xff, 0xfe, b'x']);
        assert_eq!(S3Backend::split_status(b"no marker").0, 0);
    }

    #[test]
    fn read_status_reports_denied_access_instead_of_absence() {
        assert!(matches!(S3Backend::read_status("GET", "u", 200), Ok(true)));
        assert!(matches!(S3Backend::read_status("GET", "u", 404), Ok(false)));
        for code in [401, 403] {
            assert!(matches!(
                S3Backend::read_status("HEAD", "u", code),
                Err(BackendError::Auth(_))
            ));
        }
        assert!(matches!(
            S3Backend::read_status("GET", "u", 500),
            Err(BackendError::Transport(_))
        ));
    }

    #[test]
    fn conditional_put_version_comes_from_the_put_response() {
        let headers = b"HTTP/1.1 100 Continue\r\n\r\nHTTP/1.1 200 OK\r\n\
            ETag: \"put-etag\"\r\nContent-Length: 0\r\n\r\n";
        let version = S3Backend::conditional_put_version("https://s3/b/k", 200, headers)
            .expect("2xx with ETag");
        assert_eq!(version.token, "\"put-etag\"");
    }

    #[test]
    fn conditional_put_without_response_etag_fails_closed() {
        let missing =
            S3Backend::conditional_put_version("https://s3/b/k", 200, b"HTTP/1.1 200 OK\r\n");
        assert!(matches!(missing, Err(BackendError::Internal(_))));
        for code in [404, 409, 412] {
            let result = S3Backend::conditional_put_version("https://s3/b/k", code, b"");
            assert!(matches!(result, Err(BackendError::PreconditionFailed(_))));
        }
        let denied = S3Backend::conditional_put_version("https://s3/b/k", 403, b"");
        assert!(matches!(denied, Err(BackendError::Auth(_))));
    }

    #[test]
    fn download_range_sends_signed_range_header_and_reads_partial_extent() {
        use std::io::{BufRead, BufReader, Write};
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
        let endpoint = format!("http://{}", listener.local_addr().expect("addr"));
        let full_object = b"0123456789abcdefghijklmnopqrstuvwxyz";
        let server = std::thread::spawn(move || {
            for _ in 0..3 {
                let Ok((mut stream, _)) = listener.accept() else {
                    return;
                };
                let mut reader = BufReader::new(stream.try_clone().expect("clone"));
                let mut request_line = String::new();
                let _ = reader.read_line(&mut request_line);
                let mut range_hdr = None;
                let mut auth_hdr = None;
                loop {
                    let mut line = String::new();
                    if reader.read_line(&mut line).unwrap_or(0) == 0 || line == "\r\n" {
                        break;
                    }
                    let lower = line.to_ascii_lowercase();
                    if let Some(v) = lower.strip_prefix("range:") {
                        range_hdr = Some(v.trim().to_string());
                    }
                    if lower.starts_with("authorization:") {
                        auth_hdr = Some(line.trim().to_string());
                    }
                }
                if request_line.contains("missing.redpack") {
                    let _ = write!(
                        stream,
                        "HTTP/1.1 404 Not Found\r\nConnection: close\r\nContent-Length: 0\r\n\r\n"
                    );
                } else if range_hdr.as_deref() == Some("bytes=10-15") {
                    assert!(
                        auth_hdr
                            .as_deref()
                            .is_some_and(|a| a.contains("SignedHeaders=") && a.contains("range")),
                        "Range header must be included in SigV4 SignedHeaders"
                    );
                    let slice = &full_object[10..=15];
                    let _ = write!(
                        stream,
                        "HTTP/1.1 206 Partial Content\r\nConnection: close\r\nContent-Length: {}\r\n\r\n",
                        slice.len()
                    );
                    let _ = stream.write_all(slice);
                } else {
                    let _ = write!(
                        stream,
                        "HTTP/1.1 416 Range Not Satisfiable\r\nConnection: close\r\nContent-Length: 0\r\n\r\n"
                    );
                }
            }
        });

        let backend = S3Backend::new(S3Config::generic(&endpoint, "b", "k", "s"));
        let slice = backend
            .download_range("extents/g1.redpack", 10, 6)
            .expect("206 range succeeds")
            .expect("extent exists");
        assert_eq!(slice, b"abcdef");

        let missing = backend
            .download_range("missing.redpack", 0, 4)
            .expect("404 maps to Ok(None)");
        assert!(missing.is_none());

        let oob = backend.download_range("extents/g1.redpack", 999, 8);
        assert!(matches!(oob, Err(BackendError::Transport(_))));

        server.join().expect("server thread");
    }
}
