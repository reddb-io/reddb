//! Generic HTTP `RemoteBackend` (PLAN.md Phase 2.3).
//!
//! Speaks plain `PUT` / `GET` / `DELETE` against a configurable
//! base URL. The intent is maximum portability: any custom service
//! that exposes object storage over HTTP — IPFS gateways, in-house
//! storage proxies, ad-hoc backup hosts, anything that takes a body
//! on PUT and serves it back on GET — can serve as RedDB's backup
//! target without writing a new backend.
//!
//! Wire contract:
//!   - `PUT  {base}/{prefix}{key}` — body = file bytes
//!   - `GET  {base}/{prefix}{key}` — 200 returns body, 404 means
//!     "doesn't exist" (treated as `Ok(false)` by `download`)
//!   - `DELETE {base}/{prefix}{key}` — 200/204 ok, 404 ignored
//!   - `GET {base}/{prefix}?list=<sub-prefix>` — newline-delimited
//!     list of keys, one per line
//!
//! Auth: every request adds the `Authorization` header from
//! `HttpBackendConfig::auth_header`. The factory in service_cli
//! reads it from `RED_HTTP_AUTH_HEADER_FILE` so the actual token
//! never appears in env (Kubernetes Secrets / Vault Agent friendly).
//!
//! Transport: shells out to `curl(1)`, matching the S3 backend's
//! choice. No TLS crate baked in, no async runtime requirement,
//! universally available on every Linux/macOS/BSD distro.

use std::path::Path;
use std::process::Command;

use super::{
    conditional_status_error, header_value, null_device, split_http_status, uri_encode,
    AtomicRemoteBackend, BackendError, BackendObjectVersion, ConditionalDelete, ConditionalPut,
    RemoteBackend,
};

/// Configuration for the generic HTTP backend.
#[derive(Debug, Clone)]
pub struct HttpBackendConfig {
    /// Base URL (e.g. `https://storage.example.com`). No trailing slash.
    pub base_url: String,
    /// Prefix prepended to every key (e.g. `databases/prod/`).
    /// Empty string means "no prefix".
    pub prefix: String,
    /// Optional `Authorization: <value>` header. `None` means no auth.
    pub auth_header: Option<String>,
    /// Whether the server supports ETag + If-Match / If-None-Match.
    pub conditional_writes: bool,
}

impl HttpBackendConfig {
    pub fn new(base_url: impl Into<String>) -> Self {
        Self {
            base_url: base_url.into().trim_end_matches('/').to_string(),
            prefix: String::new(),
            auth_header: None,
            conditional_writes: false,
        }
    }

    pub fn with_prefix(mut self, prefix: impl Into<String>) -> Self {
        let mut p = prefix.into();
        if !p.is_empty() && !p.ends_with('/') {
            p.push('/');
        }
        self.prefix = p;
        self
    }

    pub fn with_auth_header(mut self, value: impl Into<String>) -> Self {
        self.auth_header = Some(value.into());
        self
    }

    pub fn with_conditional_writes(mut self, enabled: bool) -> Self {
        self.conditional_writes = enabled;
        self
    }
}

pub struct HttpBackend {
    config: HttpBackendConfig,
}

impl HttpBackend {
    pub fn new(config: HttpBackendConfig) -> Self {
        Self { config }
    }

    fn url_for(&self, key: &str) -> String {
        format!(
            "{}/{}{}",
            self.config.base_url,
            self.config.prefix,
            key.trim_start_matches('/')
        )
    }

    /// Run `curl` with the configured auth header and return its
    /// process output. The caller decides what to do with non-zero
    /// exit codes — for `download` a 404 is success-with-false, for
    /// `upload` any non-2xx is an error.
    fn curl(&self, args: &[&str]) -> Result<std::process::Output, BackendError> {
        let args = args.iter().map(|arg| (*arg).to_string()).collect();
        self.curl_owned(args, &[])
    }

    fn curl_owned(
        &self,
        args: Vec<String>,
        extra_headers: &[(&str, &str)],
    ) -> Result<std::process::Output, BackendError> {
        let mut cmd = Command::new("curl");
        cmd.arg("-sS"); // silent + show errors
        cmd.arg("-w").arg("HTTPSTATUS:%{http_code}");
        for a in args {
            cmd.arg(a);
        }
        if let Some(ref auth) = self.config.auth_header {
            cmd.arg("-H").arg(format!("Authorization: {}", auth));
        }
        for (name, value) in extra_headers {
            cmd.arg("-H").arg(format!("{name}: {value}"));
        }
        cmd.output()
            .map_err(|e| BackendError::Transport(format!("curl not available: {e}")))
    }

    fn run_checked(
        &self,
        op: &str,
        url: &str,
        args: Vec<String>,
        extra_headers: &[(&str, &str)],
    ) -> Result<(u16, Vec<u8>), BackendError> {
        let output = self.curl_owned(args, extra_headers)?;
        if !output.status.success() {
            return Err(BackendError::Transport(format!(
                "{op} {url}: curl failed: {}",
                String::from_utf8_lossy(&output.stderr)
            )));
        }
        Ok(split_http_status(&output.stdout))
    }
}

impl RemoteBackend for HttpBackend {
    fn name(&self) -> &str {
        "http"
    }

    fn download(&self, remote_key: &str, local_path: &Path) -> Result<bool, BackendError> {
        let url = self.url_for(remote_key);
        let local_path_str = local_path.to_string_lossy().to_string();
        let (code, _) = self.run_checked(
            "http GET",
            &url,
            vec![
                "-o".into(),
                local_path_str,
                "-X".into(),
                "GET".into(),
                url.clone(),
            ],
            &[],
        )?;
        match code {
            200..=299 => Ok(true),
            404 => {
                let _ = std::fs::remove_file(local_path);
                Ok(false)
            }
            _ => Err(BackendError::Transport(format!(
                "http GET {url} returned status {code}"
            ))),
        }
    }

    fn upload(&self, local_path: &Path, remote_key: &str) -> Result<(), BackendError> {
        let url = self.url_for(remote_key);
        let local_path_str = local_path.to_string_lossy().to_string();
        let (code, body) = self.run_checked(
            "http PUT",
            &url,
            vec![
                "-X".into(),
                "PUT".into(),
                "--data-binary".into(),
                format!("@{local_path_str}"),
                url.clone(),
            ],
            &[],
        )?;
        if !(200..=299).contains(&code) {
            return Err(BackendError::Transport(format!(
                "http PUT {url} returned status {code}: {}",
                String::from_utf8_lossy(&body)
            )));
        }
        Ok(())
    }

    fn exists(&self, remote_key: &str) -> Result<bool, BackendError> {
        let url = self.url_for(remote_key);
        let (code, _) = self.run_checked(
            "http HEAD",
            &url,
            vec!["-I".into(), "-X".into(), "HEAD".into(), url.clone()],
            &[],
        )?;
        match code {
            200..=299 => Ok(true),
            404 => Ok(false),
            other => Err(BackendError::Transport(format!(
                "http HEAD {url} returned status {other}"
            ))),
        }
    }

    fn delete(&self, remote_key: &str) -> Result<(), BackendError> {
        let url = self.url_for(remote_key);
        let (code, _) = self.run_checked(
            "http DELETE",
            &url,
            vec!["-X".into(), "DELETE".into(), url.clone()],
            &[],
        )?;
        match code {
            200..=299 | 404 => Ok(()),
            other => Err(BackendError::Transport(format!(
                "http DELETE {url} returned status {other}"
            ))),
        }
    }

    fn list(&self, prefix: &str) -> Result<Vec<String>, BackendError> {
        let url = format!(
            "{}/{}?list={}",
            self.config.base_url,
            self.config.prefix.trim_end_matches('/'),
            uri_encode(prefix, false)
        );
        let output = self.curl(&["-X", "GET", &url])?;
        if !output.status.success() {
            return Ok(Vec::new());
        }
        let (code, body) = split_http_status(&output.stdout);
        if !(200..=299).contains(&code) {
            return Ok(Vec::new());
        }
        Ok(String::from_utf8_lossy(&body)
            .lines()
            .map(|line| line.trim().to_string())
            .filter(|line| !line.is_empty())
            .collect())
    }
}

/// HTTP backend that promises CAS — only constructible when the
/// operator confirmed the upstream server honors RFC 7232
/// preconditions (`If-Match` / `If-None-Match`).
///
/// Wrapping `HttpBackend` rather than mutating it keeps the snapshot-
/// transport surface (download/upload/delete) callable on servers that
/// don't support CAS, while still preventing `LeaseStore` from binding
/// to a non-CAS HTTP server (the type system rejects it at compile).
pub struct AtomicHttpBackend {
    inner: HttpBackend,
}

impl AtomicHttpBackend {
    /// Build a CAS-capable HTTP backend. Returns `BackendError::Config`
    /// when `config.conditional_writes` is false — operators must
    /// explicitly opt in via `RED_HTTP_CONDITIONAL_WRITES=true` after
    /// confirming their server supports preconditions.
    pub fn try_new(config: HttpBackendConfig) -> Result<Self, BackendError> {
        if !config.conditional_writes {
            return Err(BackendError::Config(
                "AtomicHttpBackend requires HttpBackendConfig::conditional_writes=true \
                 (set RED_HTTP_CONDITIONAL_WRITES=true once your server is verified to \
                 honor If-Match / If-None-Match)"
                    .into(),
            ));
        }
        Ok(Self {
            inner: HttpBackend::new(config),
        })
    }

    pub fn inner(&self) -> &HttpBackend {
        &self.inner
    }
}

impl RemoteBackend for AtomicHttpBackend {
    fn name(&self) -> &str {
        self.inner.name()
    }
    fn download(&self, remote_key: &str, local_path: &Path) -> Result<bool, BackendError> {
        self.inner.download(remote_key, local_path)
    }
    fn upload(&self, local_path: &Path, remote_key: &str) -> Result<(), BackendError> {
        self.inner.upload(local_path, remote_key)
    }
    fn exists(&self, remote_key: &str) -> Result<bool, BackendError> {
        self.inner.exists(remote_key)
    }
    fn delete(&self, remote_key: &str) -> Result<(), BackendError> {
        self.inner.delete(remote_key)
    }
    fn list(&self, prefix: &str) -> Result<Vec<String>, BackendError> {
        self.inner.list(prefix)
    }
}

impl AtomicRemoteBackend for AtomicHttpBackend {
    fn object_version(
        &self,
        remote_key: &str,
    ) -> Result<Option<BackendObjectVersion>, BackendError> {
        let url = self.inner.url_for(remote_key);
        let (code, body) = self.inner.run_checked(
            "http HEAD",
            &url,
            vec![
                "-D".into(),
                "-".into(),
                "-o".into(),
                null_device().into(),
                "-X".into(),
                "HEAD".into(),
                url.clone(),
            ],
            &[],
        )?;
        match code {
            200..=299 => header_value(&body, "etag")
                .map(BackendObjectVersion::new)
                .map(Some)
                .ok_or_else(|| BackendError::Internal(format!("http HEAD {url} missing ETag"))),
            404 => Ok(None),
            401 | 403 => Err(BackendError::Auth(format!(
                "http HEAD {url} returned status {code}"
            ))),
            other => Err(BackendError::Transport(format!(
                "http HEAD {url} returned status {other}"
            ))),
        }
    }

    fn upload_conditional(
        &self,
        local_path: &Path,
        remote_key: &str,
        condition: ConditionalPut,
    ) -> Result<BackendObjectVersion, BackendError> {
        let url = self.inner.url_for(remote_key);
        let local_path_str = local_path.to_string_lossy().to_string();
        let condition_header = match &condition {
            ConditionalPut::IfAbsent => ("If-None-Match", "*"),
            ConditionalPut::IfVersion(version) => ("If-Match", version.token.as_str()),
        };
        let (code, body) = self.inner.run_checked(
            "http conditional PUT",
            &url,
            vec![
                "-X".into(),
                "PUT".into(),
                "--data-binary".into(),
                format!("@{local_path_str}"),
                url.clone(),
            ],
            &[condition_header],
        )?;
        match code {
            200..=299 => self.object_version(remote_key)?.ok_or_else(|| {
                BackendError::Internal(format!("http object '{remote_key}' missing after upload"))
            }),
            other => Err(conditional_status_error(
                "http conditional PUT",
                &url,
                other,
                Some(&body),
            )),
        }
    }

    fn delete_conditional(
        &self,
        remote_key: &str,
        condition: ConditionalDelete,
    ) -> Result<(), BackendError> {
        let url = self.inner.url_for(remote_key);
        let ConditionalDelete::IfVersion(version) = condition;
        let (code, _) = self.inner.run_checked(
            "http conditional DELETE",
            &url,
            vec!["-X".into(), "DELETE".into(), url.clone()],
            &[("If-Match", version.token.as_str())],
        )?;
        match code {
            200..=299 => Ok(()),
            other => Err(conditional_status_error(
                "http conditional DELETE",
                &url,
                other,
                None,
            )),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn url_for_strips_leading_slash() {
        let backend = HttpBackend::new(
            HttpBackendConfig::new("https://store.example/").with_prefix("dbs/prod"),
        );
        assert_eq!(
            backend.url_for("/snapshots/1.snap"),
            "https://store.example/dbs/prod/snapshots/1.snap"
        );
    }

    #[test]
    fn url_for_with_no_prefix() {
        let backend = HttpBackend::new(HttpBackendConfig::new("https://store.example"));
        assert_eq!(backend.url_for("a/b"), "https://store.example/a/b");
    }

    #[test]
    fn split_status_parses_curl_output() {
        let (code, body) = split_http_status(b"hello world\nHTTPSTATUS:200");
        assert_eq!(code, 200);
        assert_eq!(body, b"hello world\n");
    }

    #[test]
    fn split_status_handles_404() {
        let (code, body) = split_http_status(b"HTTPSTATUS:404");
        assert_eq!(code, 404);
        assert!(body.is_empty());
    }

    #[test]
    fn urlencode_keeps_path_separators() {
        assert_eq!(uri_encode("snapshots/2026", false), "snapshots/2026");
    }

    #[test]
    fn urlencode_escapes_spaces() {
        assert_eq!(uri_encode("hello world", false), "hello%20world");
    }
}
