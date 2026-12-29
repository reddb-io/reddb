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
use std::sync::Arc;
use std::time::Duration;

use super::{
    curl, AtomicRemoteBackend, BackendError, BackendObjectVersion, ConditionalDelete,
    ConditionalPut, RemoteBackend,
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
    /// Longest time for one request. `None` waits as long as it takes.
    request_limit: Option<Duration>,
}

impl HttpBackend {
    pub fn new(config: HttpBackendConfig) -> Self {
        Self {
            config,
            request_limit: None,
        }
    }

    fn url_for(&self, key: &str) -> String {
        format!(
            "{}/{}{}",
            self.config.base_url,
            self.config.prefix,
            key.trim_start_matches('/')
        )
    }

    /// The object of a request, for an error text. The address itself can
    /// hold a password, and an error text goes to the server log.
    fn place(&self, key: &str) -> String {
        let server = crate::utils::server_of_address(&self.config.base_url);
        format!("'{}{key}' on {server}", self.config.prefix)
    }

    /// What `curl` or the server answered, without the address.
    fn answer(&self, text: &[u8]) -> String {
        String::from_utf8_lossy(text).replace(&self.config.base_url, "the address")
    }

    /// Run `curl` with the configured auth header and return its
    /// process output. The caller decides what to do with non-zero
    /// exit codes — for `download` a 404 is success-with-false, for
    /// `upload` any non-2xx is an error.
    fn curl(&self, args: &[&str], url: &str) -> Result<std::process::Output, BackendError> {
        self.curl_with_headers(args, url, &[])
    }

    fn curl_with_headers(
        &self,
        args: &[&str],
        url: &str,
        extra_headers: &[(&str, &str)],
    ) -> Result<std::process::Output, BackendError> {
        let limit = self
            .request_limit
            .map(|limit| format!("{:.3}", limit.as_secs_f64()));
        // Silent, but with errors.
        let mut all = vec!["-sS", "-w", "HTTPSTATUS:%{http_code}"];
        if let Some(limit) = &limit {
            all.extend(["--max-time", limit.as_str()]);
        }
        all.extend(args);
        let auth = self.config.auth_header.as_deref();
        let auth = auth.map(|value| ("Authorization", value));
        let headers: Vec<_> = auth
            .into_iter()
            .chain(extra_headers.iter().copied())
            .collect();
        curl::run(&all, url, &headers, None)
    }

    /// Parse the trailing `HTTPSTATUS:NNN` token curl emits and
    /// return `(http_code, body_without_status)`.
    fn split_status(stdout: &[u8]) -> (u16, Vec<u8>) {
        let s = String::from_utf8_lossy(stdout);
        if let Some(idx) = s.rfind("HTTPSTATUS:") {
            let body = stdout[..idx].to_vec();
            let code: u16 = s[idx + "HTTPSTATUS:".len()..].trim().parse().unwrap_or(0);
            (code, body)
        } else {
            (0, stdout.to_vec())
        }
    }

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
            .next_back()
            .filter(|value| !value.is_empty())
    }

    #[inline]
    fn null_device() -> &'static str {
        #[cfg(windows)]
        {
            "NUL"
        }
        #[cfg(not(windows))]
        {
            "/dev/null"
        }
    }
}

impl RemoteBackend for HttpBackend {
    fn name(&self) -> &str {
        "http"
    }

    fn download(&self, remote_key: &str, local_path: &Path) -> Result<bool, BackendError> {
        let url = self.url_for(remote_key);
        let place = self.place(remote_key);
        // Stream body to a temp file via -o; we still want HTTPSTATUS
        // in stdout for the success/404 distinction.
        let local_path_str = local_path.to_string_lossy().to_string();
        let output = self.curl(&["-o", &local_path_str, "-X", "GET"], &url)?;
        if !output.status.success() {
            // curl exits non-zero on transport errors (DNS, connection
            // reset). Treat that as a hard failure regardless of HTTP
            // code, since stdout may be empty.
            let stderr = self.answer(&output.stderr);
            return Err(BackendError::Transport(format!(
                "http GET {place}: curl failed: {stderr}"
            )));
        }
        let (code, _body) = Self::split_status(&output.stdout);
        match code {
            200..=299 => Ok(true),
            404 => {
                // Make sure we don't leave a zero-byte file behind
                // that downstream code mistakes for a real download.
                let _ = std::fs::remove_file(local_path);
                Ok(false)
            }
            _ => Err(BackendError::Transport(format!(
                "http GET {place} returned status {code}"
            ))),
        }
    }

    fn upload(&self, local_path: &Path, remote_key: &str) -> Result<(), BackendError> {
        let url = self.url_for(remote_key);
        let place = self.place(remote_key);
        let local_path_str = local_path.to_string_lossy().to_string();
        let body = format!("@{local_path_str}");
        let output = self.curl(&["-X", "PUT", "--data-binary", &body], &url)?;
        if !output.status.success() {
            return Err(BackendError::Transport(format!(
                "http PUT {place}: curl failed: {}",
                self.answer(&output.stderr)
            )));
        }
        let (code, body) = Self::split_status(&output.stdout);
        if !(200..=299).contains(&code) {
            return Err(BackendError::Transport(format!(
                "http PUT {place} returned status {code}: {}",
                self.answer(&body)
            )));
        }
        Ok(())
    }

    fn exists(&self, remote_key: &str) -> Result<bool, BackendError> {
        let url = self.url_for(remote_key);
        let place = self.place(remote_key);
        let output = self.curl(&["-I", "-X", "HEAD"], &url)?;
        if !output.status.success() {
            return Err(BackendError::Transport(format!(
                "http HEAD {place}: curl failed: {}",
                self.answer(&output.stderr)
            )));
        }
        let (code, _) = Self::split_status(&output.stdout);
        match code {
            200..=299 => Ok(true),
            404 => Ok(false),
            other => Err(BackendError::Transport(format!(
                "http HEAD {place} returned status {other}"
            ))),
        }
    }

    fn delete(&self, remote_key: &str) -> Result<(), BackendError> {
        let url = self.url_for(remote_key);
        let place = self.place(remote_key);
        let output = self.curl(&["-X", "DELETE"], &url)?;
        if !output.status.success() {
            return Err(BackendError::Transport(format!(
                "http DELETE {place}: curl failed: {}",
                self.answer(&output.stderr)
            )));
        }
        let (code, _) = Self::split_status(&output.stdout);
        match code {
            200..=299 | 404 => Ok(()),
            other => Err(BackendError::Transport(format!(
                "http DELETE {place} returned status {other}"
            ))),
        }
    }

    fn list(&self, prefix: &str) -> Result<Vec<String>, BackendError> {
        // Convention: GET base/?list=<sub-prefix> returns
        // newline-delimited keys. Servers that don't implement this
        // can still serve the rest of the API; list will return an
        // empty vec and PITR / archiver code will treat it as "no
        // archived segments".
        let url = format!(
            "{}/{}?list={}",
            self.config.base_url,
            self.config.prefix.trim_end_matches('/'),
            urlencode_simple(prefix)
        );
        let output = self.curl(&["-X", "GET"], &url)?;
        if !output.status.success() {
            return Ok(Vec::new());
        }
        let (code, body) = Self::split_status(&output.stdout);
        if !(200..=299).contains(&code) {
            return Ok(Vec::new());
        }
        let text = String::from_utf8_lossy(&body);
        Ok(text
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
    fn with_request_limit(&self, limit: Duration) -> Option<Arc<dyn AtomicRemoteBackend>> {
        Some(Arc::new(Self {
            inner: HttpBackend {
                config: self.inner.config.clone(),
                request_limit: Some(limit),
            },
        }))
    }

    fn object_version(
        &self,
        remote_key: &str,
    ) -> Result<Option<BackendObjectVersion>, BackendError> {
        let url = self.inner.url_for(remote_key);
        let place = self.inner.place(remote_key);
        let args = ["-D", "-", "-o", HttpBackend::null_device(), "-X", "HEAD"];
        let output = self.inner.curl(&args, &url)?;
        if !output.status.success() {
            return Err(BackendError::Transport(format!(
                "http HEAD {place}: curl failed: {}",
                self.inner.answer(&output.stderr)
            )));
        }
        let (code, body) = HttpBackend::split_status(&output.stdout);
        match code {
            200..=299 => HttpBackend::header_value(&body, "etag")
                .map(BackendObjectVersion::new)
                .map(Some)
                .ok_or_else(|| BackendError::Internal(format!("http HEAD {place} missing ETag"))),
            404 => Ok(None),
            401 | 403 => Err(BackendError::Auth(format!(
                "http HEAD {place} returned status {code}"
            ))),
            other => Err(BackendError::Transport(format!(
                "http HEAD {place} returned status {other}"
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
        let place = self.inner.place(remote_key);
        let local_path_str = local_path.to_string_lossy().to_string();
        let condition_header = match &condition {
            ConditionalPut::IfAbsent => ("If-None-Match", "*"),
            ConditionalPut::IfVersion(version) => ("If-Match", version.token.as_str()),
        };
        let body = format!("@{local_path_str}");
        let output = self.inner.curl_with_headers(
            &["-X", "PUT", "--data-binary", &body],
            &url,
            &[condition_header],
        )?;
        if !output.status.success() {
            return Err(BackendError::Transport(format!(
                "http conditional PUT {place}: curl failed: {}",
                self.inner.answer(&output.stderr)
            )));
        }
        let (code, body) = HttpBackend::split_status(&output.stdout);
        match code {
            200..=299 => self.object_version(remote_key)?.ok_or_else(|| {
                BackendError::Internal(format!("http object '{}' missing after upload", remote_key))
            }),
            404 | 409 | 412 => Err(BackendError::PreconditionFailed(format!(
                "http conditional PUT {place} returned status {code}: {}",
                self.inner.answer(&body)
            ))),
            401 | 403 => Err(BackendError::Auth(format!(
                "http conditional PUT {place} returned status {code}"
            ))),
            other => Err(BackendError::Transport(format!(
                "http conditional PUT {place} returned status {other}: {}",
                self.inner.answer(&body)
            ))),
        }
    }

    fn delete_conditional(
        &self,
        remote_key: &str,
        condition: ConditionalDelete,
    ) -> Result<(), BackendError> {
        let url = self.inner.url_for(remote_key);
        let place = self.inner.place(remote_key);
        let ConditionalDelete::IfVersion(version) = condition;
        let output = self.inner.curl_with_headers(
            &["-X", "DELETE"],
            &url,
            &[("If-Match", version.token.as_str())],
        )?;
        if !output.status.success() {
            return Err(BackendError::Transport(format!(
                "http conditional DELETE {place}: curl failed: {}",
                self.inner.answer(&output.stderr)
            )));
        }
        let (code, _) = HttpBackend::split_status(&output.stdout);
        match code {
            200..=299 => Ok(()),
            404 | 409 | 412 => Err(BackendError::PreconditionFailed(format!(
                "http conditional DELETE {place} returned status {code}"
            ))),
            401 | 403 => Err(BackendError::Auth(format!(
                "http conditional DELETE {place} returned status {code}"
            ))),
            other => Err(BackendError::Transport(format!(
                "http conditional DELETE {place} returned status {other}"
            ))),
        }
    }
}

/// Minimal RFC3986 percent-encoder for the query-string `list=` value.
/// Doesn't pull in `url` or `percent-encoding` to keep the engine's
/// dependency surface flat.
fn urlencode_simple(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for byte in input.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' | b'/' => {
                out.push(byte as char);
            }
            other => {
                use std::fmt::Write;
                let _ = write!(out, "%{:02X}", other);
            }
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The store accepts the connection and never answers.
    #[test]
    fn a_request_with_a_limit_does_not_wait_for_a_silent_store() {
        let silent = std::net::TcpListener::bind("127.0.0.1:0").expect("listen");
        let address = silent.local_addr().expect("address");
        let config =
            HttpBackendConfig::new(format!("http://{address}")).with_conditional_writes(true);
        let backend = AtomicHttpBackend::try_new(config)
            .expect("conditional writes")
            .with_request_limit(Duration::from_millis(300))
            .expect("HTTP can limit a request");
        let started = std::time::Instant::now();
        let error = backend.object_version("leases/db").expect_err("no answer");
        assert!(matches!(error, BackendError::Transport(_)), "{error}");
        assert!(started.elapsed() < Duration::from_secs(10));
    }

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
    fn error_texts_name_the_key_and_the_server_only() {
        let base = "https://user:made-up@store.example:8443/files?signature=made-up";
        let backend = HttpBackend::new(HttpBackendConfig::new(base).with_prefix("prod"));
        let texts = [
            backend.place("a/b"),
            backend.answer(format!("no answer from {base}").as_bytes()),
        ];
        assert_eq!(texts[0], "'prod/a/b' on store.example:8443");
        assert_eq!(texts[1], "no answer from the address");
    }

    #[cfg(unix)]
    #[test]
    fn no_argument_of_curl_holds_a_secret() {
        let mut config = HttpBackendConfig::new("https://user:made-up@store.example")
            .with_auth_header("Bearer made-up")
            .with_conditional_writes(true);
        let atomic = AtomicHttpBackend::try_new(config.clone()).expect("backend");
        let delete = || {
            let version = BackendObjectVersion::new("\"v1\"");
            atomic.delete_conditional("a/b", ConditionalDelete::IfVersion(version))
        };
        let (result, seen) = curl::tests::with_stand_in("HTTPSTATUS:204", delete);
        result.expect("deleted");
        assert!(!seen.args.contains("made-up"), "{}", seen.args);
        assert!(seen.args.contains("-X\nDELETE\n"), "{}", seen.args);
        assert_eq!(
            seen.input,
            r#"url = "https://user:made-up@store.example/a/b"
header = "Authorization: Bearer made-up"
header = "If-Match: \"v1\""
"#
        );

        config.auth_header = Some("made-up\n".to_string());
        let backend = HttpBackend::new(config);
        let refused = backend.exists("a/b").expect_err("line break").to_string();
        assert!(!refused.contains("made-up"), "{refused}");
    }

    #[test]
    fn split_status_parses_curl_output() {
        let stdout = b"hello world\nHTTPSTATUS:200";
        let (code, body) = HttpBackend::split_status(stdout);
        assert_eq!(code, 200);
        assert_eq!(body, b"hello world\n");
    }

    #[test]
    fn split_status_handles_404() {
        let stdout = b"HTTPSTATUS:404";
        let (code, body) = HttpBackend::split_status(stdout);
        assert_eq!(code, 404);
        assert!(body.is_empty());
    }

    #[test]
    fn urlencode_keeps_path_separators() {
        // We use `/` in list prefixes; encoding it would break
        // server-side prefix matching.
        assert_eq!(urlencode_simple("snapshots/2026"), "snapshots/2026");
    }

    #[test]
    fn urlencode_escapes_spaces() {
        assert_eq!(urlencode_simple("hello world"), "hello%20world");
    }
}
