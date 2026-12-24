//! Serverless WAL archive drills (RPO ≤ 5 s) against the real `red` binary.
//!
//! Every node runs with the RedDB Cloud pod's engine flags
//! (`--vault true --bootstrap-preset cloud …`, a paged vault store with its
//! support directory) plus the serverless lease env, against an in-process
//! S3-compatible server that honors R2's conditional-write semantics
//! (`If-None-Match: *` / `If-Match` → 412, paginated ListObjectsV2). Nodes
//! share nothing but the bucket and the vault certificate, so a second node is
//! a "new node" whose local disk never saw the first one.

#![cfg(all(feature = "backend-s3", unix))]

use std::collections::{BTreeMap, BTreeSet};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

const BUCKET: &str = "reddb-archive-test";
const DATABASE_KEY: &str = "tenants/t-archive/data.rdb";
const HEAD_PASSWORD: &str = "HeadPassw0rd!archive-1";
const CUSTOMER_PASSWORD: &str = "CustPassw0rd!archive-1";
const ROWS_PER_BATCH: u64 = 5;
/// Default archive window: batches are sealed and uploaded at least this
/// often so the recovery point, upload included, stays within 5 s.
const ARCHIVE_WINDOW: Duration = Duration::from_secs(4);
/// Documented recovery point.
const RPO: Duration = Duration::from_secs(5);
/// "Plus one batch": one more upload/scheduling slot on a loaded CI host.
const ONE_BATCH_ALLOWANCE: Duration = Duration::from_millis(1_500);

// ---------------------------------------------------------------------------
// In-process S3-compatible object store with R2 conditional-write semantics.
// ---------------------------------------------------------------------------

mod fake_s3 {
    use super::*;

    struct Object {
        bytes: Arc<Vec<u8>>,
        etag: String,
    }

    #[derive(Default)]
    struct State {
        objects: BTreeMap<String, Object>,
        puts: Vec<(Instant, String)>,
        max_keys: usize,
        hold_prefix: Option<String>,
        held: u64,
        /// Behave like an S3-compatible API that ignores preconditions.
        ignore_conditions: bool,
    }

    pub struct FakeS3 {
        pub endpoint: String,
        state: Arc<(Mutex<State>, Condvar)>,
        stop: Arc<AtomicBool>,
    }

    impl FakeS3 {
        pub fn start() -> Self {
            let listener = TcpListener::bind("127.0.0.1:0").expect("bind fake s3");
            let endpoint = format!("http://{}", listener.local_addr().unwrap());
            listener.set_nonblocking(true).unwrap();
            let state = Arc::new((
                Mutex::new(State {
                    max_keys: 7,
                    ..State::default()
                }),
                Condvar::new(),
            ));
            let stop = Arc::new(AtomicBool::new(false));
            let accept_state = Arc::clone(&state);
            let accept_stop = Arc::clone(&stop);
            std::thread::spawn(move || {
                while !accept_stop.load(Ordering::Acquire) {
                    match listener.accept() {
                        Ok((stream, _)) => {
                            let state = Arc::clone(&accept_state);
                            std::thread::spawn(move || {
                                let _ = handle(stream, &state);
                            });
                        }
                        Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => {
                            std::thread::sleep(Duration::from_millis(2));
                        }
                        Err(_) => break,
                    }
                }
            });
            Self {
                endpoint,
                state,
                stop,
            }
        }

        pub fn keys(&self, prefix: &str) -> Vec<String> {
            let state = self.state.0.lock().unwrap();
            state
                .objects
                .keys()
                .filter(|key| key.starts_with(prefix))
                .cloned()
                .collect()
        }

        pub fn read(&self, key: &str) -> Option<Vec<u8>> {
            let state = self.state.0.lock().unwrap();
            state.objects.get(key).map(|obj| obj.bytes.as_ref().clone())
        }

        pub fn overwrite(&self, key: &str, bytes: Vec<u8>) {
            let mut state = self.state.0.lock().unwrap();
            let etag = etag_of(&bytes);
            state.objects.insert(
                key.to_string(),
                Object {
                    bytes: Arc::new(bytes),
                    etag,
                },
            );
        }

        pub fn remove(&self, key: &str) -> Option<Vec<u8>> {
            let mut state = self.state.0.lock().unwrap();
            state
                .objects
                .remove(key)
                .map(|obj| obj.bytes.as_ref().clone())
        }

        /// PUTs (Class A writes) whose key satisfies `filter`, with times.
        pub fn puts(&self, filter: impl Fn(&str) -> bool) -> Vec<(Instant, String)> {
            let state = self.state.0.lock().unwrap();
            state
                .puts
                .iter()
                .filter(|(_, key)| filter(key))
                .cloned()
                .collect()
        }

        /// Accept but do not apply PUTs under `prefix` until released.
        pub fn hold_puts(&self, prefix: &str) {
            self.state.0.lock().unwrap().hold_prefix = Some(prefix.to_string());
        }

        pub fn ignore_conditions(&self) {
            self.state.0.lock().unwrap().ignore_conditions = true;
        }

        pub fn held_puts(&self) -> u64 {
            self.state.0.lock().unwrap().held
        }

        pub fn release_puts(&self) {
            self.state.0.lock().unwrap().hold_prefix = None;
            self.state.1.notify_all();
        }
    }

    impl Drop for FakeS3 {
        fn drop(&mut self) {
            self.stop.store(true, Ordering::Release);
            self.release_puts();
        }
    }

    fn etag_of(bytes: &[u8]) -> String {
        // FNV-1a: content-derived like S3's MD5 ETag for single-part PUTs.
        let mut hash: u64 = 0xcbf29ce484222325;
        for byte in bytes {
            hash ^= u64::from(*byte);
            hash = hash.wrapping_mul(0x100000001b3);
        }
        format!("\"{hash:016x}{:08x}\"", bytes.len())
    }

    fn percent_decode(raw: &str) -> String {
        let bytes = raw.as_bytes();
        let mut out = Vec::with_capacity(bytes.len());
        let mut index = 0;
        while index < bytes.len() {
            if bytes[index] == b'%' && index + 3 <= bytes.len() {
                if let Ok(value) = u8::from_str_radix(&raw[index + 1..index + 3], 16) {
                    out.push(value);
                    index += 3;
                    continue;
                }
            }
            out.push(if bytes[index] == b'+' {
                b' '
            } else {
                bytes[index]
            });
            index += 1;
        }
        String::from_utf8_lossy(&out).to_string()
    }

    fn xml_escape(value: &str) -> String {
        value
            .replace('&', "&amp;")
            .replace('<', "&lt;")
            .replace('>', "&gt;")
    }

    fn respond(
        stream: &mut TcpStream,
        status: &str,
        headers: &[(&str, String)],
        body: &[u8],
        head_only: bool,
    ) -> std::io::Result<()> {
        let mut out = format!("HTTP/1.1 {status}\r\nConnection: close\r\n");
        for (name, value) in headers {
            out.push_str(&format!("{name}: {value}\r\n"));
        }
        out.push_str(&format!("Content-Length: {}\r\n\r\n", body.len()));
        stream.write_all(out.as_bytes())?;
        if !head_only {
            stream.write_all(body)?;
        }
        stream.flush()
    }

    fn handle(stream: TcpStream, state: &Arc<(Mutex<State>, Condvar)>) -> std::io::Result<()> {
        stream.set_nonblocking(false)?;
        let mut reader = BufReader::new(stream.try_clone()?);
        let mut stream = stream;
        let mut request_line = String::new();
        reader.read_line(&mut request_line)?;
        let mut parts = request_line.split_whitespace();
        let method = parts.next().unwrap_or("").to_string();
        let target = parts.next().unwrap_or("").to_string();
        let mut headers = BTreeMap::new();
        loop {
            let mut line = String::new();
            reader.read_line(&mut line)?;
            let line = line.trim_end();
            if line.is_empty() {
                break;
            }
            if let Some((name, value)) = line.split_once(':') {
                headers.insert(name.trim().to_ascii_lowercase(), value.trim().to_string());
            }
        }
        if headers
            .get("expect")
            .is_some_and(|value| value.eq_ignore_ascii_case("100-continue"))
        {
            stream.write_all(b"HTTP/1.1 100 Continue\r\n\r\n")?;
        }
        let length: usize = headers
            .get("content-length")
            .and_then(|value| value.parse().ok())
            .unwrap_or(0);
        let mut body = vec![0u8; length];
        reader.read_exact(&mut body)?;

        let (path, query) = target.split_once('?').unwrap_or((target.as_str(), ""));
        let bucket_prefix = format!("/{BUCKET}");
        let Some(rest) = path.strip_prefix(&bucket_prefix) else {
            return respond(&mut stream, "404 Not Found", &[], b"no such bucket", false);
        };
        let key = percent_decode(rest.trim_start_matches('/'));
        let (lock, wake) = &**state;

        if method == "GET" && key.is_empty() {
            let params: BTreeMap<String, String> = query
                .split('&')
                .filter_map(|pair| pair.split_once('='))
                .map(|(k, v)| (k.to_string(), percent_decode(v)))
                .collect();
            let prefix = params.get("prefix").cloned().unwrap_or_default();
            let after = params.get("continuation-token").cloned();
            let state = lock.lock().unwrap();
            let mut matched = state
                .objects
                .keys()
                .filter(|k| k.starts_with(&prefix))
                .filter(|k| {
                    after
                        .as_ref()
                        .is_none_or(|token| k.as_str() > token.as_str())
                });
            let page: Vec<String> = matched.by_ref().take(state.max_keys).cloned().collect();
            let truncated = matched.next().is_some();
            let mut xml =
                String::from("<?xml version=\"1.0\" encoding=\"UTF-8\"?><ListBucketResult>");
            for key in &page {
                xml.push_str(&format!(
                    "<Contents><Key>{}</Key></Contents>",
                    xml_escape(key)
                ));
            }
            xml.push_str(&format!("<IsTruncated>{truncated}</IsTruncated>"));
            if truncated {
                xml.push_str(&format!(
                    "<NextContinuationToken>{}</NextContinuationToken>",
                    xml_escape(page.last().unwrap())
                ));
            }
            xml.push_str("</ListBucketResult>");
            drop(state);
            return respond(&mut stream, "200 OK", &[], xml.as_bytes(), false);
        }

        match method.as_str() {
            "PUT" => {
                let mut state = lock.lock().unwrap();
                if state
                    .hold_prefix
                    .as_ref()
                    .is_some_and(|prefix| key.starts_with(prefix.as_str()))
                {
                    state.held += 1;
                    while state
                        .hold_prefix
                        .as_ref()
                        .is_some_and(|prefix| key.starts_with(prefix.as_str()))
                    {
                        state = wake.wait(state).unwrap();
                    }
                }
                state.puts.push((Instant::now(), key.clone()));
                let existing = state.objects.get(&key).map(|obj| obj.etag.clone());
                if state.ignore_conditions {
                    headers.remove("if-none-match");
                    headers.remove("if-match");
                }
                if headers.get("if-none-match").is_some_and(|v| v == "*") && existing.is_some() {
                    return respond(&mut stream, "412 Precondition Failed", &[], b"", false);
                }
                if let Some(expected) = headers.get("if-match") {
                    if existing.as_deref() != Some(expected.as_str()) {
                        return respond(&mut stream, "412 Precondition Failed", &[], b"", false);
                    }
                }
                let etag = etag_of(&body);
                state.objects.insert(
                    key,
                    Object {
                        bytes: Arc::new(body),
                        etag: etag.clone(),
                    },
                );
                drop(state);
                respond(&mut stream, "200 OK", &[("ETag", etag)], b"", false)
            }
            "GET" | "HEAD" => {
                let state = lock.lock().unwrap();
                match state.objects.get(&key) {
                    Some(obj) => {
                        let bytes = Arc::clone(&obj.bytes);
                        let etag = obj.etag.clone();
                        drop(state);
                        respond(
                            &mut stream,
                            "200 OK",
                            &[("ETag", etag)],
                            &bytes,
                            method == "HEAD",
                        )
                    }
                    None => {
                        drop(state);
                        respond(&mut stream, "404 Not Found", &[], b"", method == "HEAD")
                    }
                }
            }
            "DELETE" => {
                let mut state = lock.lock().unwrap();
                if let Some(expected) = headers.get("if-match") {
                    let existing = state.objects.get(&key).map(|obj| obj.etag.clone());
                    if existing.as_deref() != Some(expected.as_str()) {
                        return respond(&mut stream, "412 Precondition Failed", &[], b"", false);
                    }
                }
                state.objects.remove(&key);
                drop(state);
                respond(&mut stream, "204 No Content", &[], b"", false)
            }
            _ => respond(&mut stream, "405 Method Not Allowed", &[], b"", false),
        }
    }
}

use fake_s3::FakeS3;

// ---------------------------------------------------------------------------
// `red server` nodes configured like the RedDB Cloud pod.
// ---------------------------------------------------------------------------

/// `REDDB_ARCHIVE_RED_BIN` points the measurement at an optimized build.
fn red_binary() -> PathBuf {
    std::env::var_os("REDDB_ARCHIVE_RED_BIN")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from(env!("CARGO_BIN_EXE_red")))
}

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

struct Cluster {
    root: tempfile::TempDir,
    s3: FakeS3,
    lease_ttl_secs: u64,
    env: Vec<(String, String)>,
}

impl Cluster {
    fn new(lease_ttl_secs: u64) -> Self {
        let root = tempfile::Builder::new()
            .prefix("reddb-wal-archive-")
            .tempdir()
            .expect("cluster root");
        std::fs::write(root.path().join("head-password"), HEAD_PASSWORD).unwrap();
        std::fs::write(root.path().join("customer-password"), CUSTOMER_PASSWORD).unwrap();
        Self {
            root,
            s3: FakeS3::start(),
            lease_ttl_secs,
            env: Vec::new(),
        }
    }

    fn with_env(mut self, name: &str, value: &str) -> Self {
        self.env.push((name.to_string(), value.to_string()));
        self
    }

    fn node_dir(&self, name: &str) -> PathBuf {
        self.root.path().join(name)
    }

    /// Boot a node. `cert_from` copies the vault certificate of an earlier
    /// node, as the cloud pod restores it from its secret backup.
    fn spawn(&self, name: &str, cert_from: Option<&str>) -> Node {
        self.spawn_with_args(name, cert_from, &[])
    }

    fn spawn_with_args(&self, name: &str, cert_from: Option<&str>, args: &[&str]) -> Node {
        let dir = self.node_dir(name);
        std::fs::create_dir_all(dir.join("tmp")).unwrap();
        if let Some(source) = cert_from {
            std::fs::copy(self.node_dir(source).join("cert.pem"), dir.join("cert.pem"))
                .expect("copy vault certificate");
        }
        let http = format!("127.0.0.1:{}", free_port());
        let wire = format!("127.0.0.1:{}", free_port());
        let stderr_path = dir.join("stderr.log");
        let stderr = std::fs::File::create(&stderr_path).unwrap();
        let data = dir.join("data.rdb");
        let cert = dir.join("cert.pem");
        let mut command = Command::new(red_binary());
        command
            .args(["server", "--path"])
            .arg(&data)
            .args(["--vault", "true", "--http", "--http-bind", &http])
            .args(["--wire-bind", &wire])
            .args([
                "--bootstrap-preset",
                "cloud",
                "--cloud-head-admin",
                "red_admin",
            ])
            .arg("--cloud-head-admin-password-file")
            .arg(self.root.path().join("head-password"))
            .args(["--customer-admin", "admin"])
            .arg("--customer-admin-password-file")
            .arg(self.root.path().join("customer-password"))
            .arg("--bootstrap-cert-out")
            .arg(&cert)
            .arg("--no-log-file")
            .args(args)
            .env("REDDB_CERTIFICATE_FILE", &cert)
            .env("RED_LEASE_REQUIRED", "true")
            .env("RED_LEASE_TTL_SECS", self.lease_ttl_secs.to_string())
            .env("RED_LEASE_HOLDER_ID", name)
            .env("RED_BACKEND", "s3")
            .env("RED_S3_ENDPOINT", &self.s3.endpoint)
            .env("RED_S3_BUCKET", BUCKET)
            .env("RED_S3_ACCESS_KEY", "test-access")
            .env("RED_S3_SECRET_KEY", "test-secret")
            .env("RED_S3_REGION", "auto")
            .env("RED_S3_PATH_STYLE", "true")
            .env("RED_REMOTE_KEY", DATABASE_KEY)
            .env("TMPDIR", dir.join("tmp"))
            .env("RUST_LOG", "info")
            .env_remove("REDDB_CERTIFICATE")
            .env_remove("REDDB_USERNAME")
            .env_remove("REDDB_PASSWORD")
            .env_remove("REDDB_BOOTSTRAP_PRESET")
            .env_remove("REDDB_VAULT")
            .env_remove("REDDB_BACKUP_S3_ENDPOINT")
            .env("RED_SERVERLESS_WAL_ARCHIVE", "true")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::from(stderr));
        for (name, value) in &self.env {
            command.env(name, value);
        }
        let child = command.spawn().expect("spawn red server");
        Node {
            name: name.to_string(),
            child: Some(child),
            http,
            stderr_path,
            token: Mutex::new(None),
        }
    }

    /// Boot and wait until the node serves an authenticated query.
    fn boot(&self, name: &str, cert_from: Option<&str>) -> Node {
        let mut node = self.spawn(name, cert_from);
        node.wait_ready(Duration::from_secs(120));
        node
    }

    fn head(&self) -> serde_json::Value {
        let bytes = self
            .s3
            .read(&format!("{DATABASE_KEY}.serverless/HEAD.json"))
            .expect("HEAD.json exists");
        serde_json::from_slice(&bytes).expect("HEAD.json is JSON")
    }

    fn segment_keys(&self) -> Vec<String> {
        self.s3
            .keys(&format!("{DATABASE_KEY}.serverless/wal/"))
            .into_iter()
            .filter(|key| key.ends_with(".seg"))
            .collect()
    }

    fn backend(&self) -> reddb_server::storage::backend::S3Backend {
        reddb_server::storage::backend::S3Backend::new(
            reddb_server::storage::backend::S3Config::generic(
                &self.s3.endpoint,
                BUCKET,
                "test-access",
                "test-secret",
            )
            .with_region("auto"),
        )
    }
}

struct Node {
    name: String,
    child: Option<Child>,
    http: String,
    stderr_path: PathBuf,
    token: Mutex<Option<String>>,
}

impl Node {
    fn stderr(&self) -> String {
        std::fs::read_to_string(&self.stderr_path).unwrap_or_default()
    }

    fn pid(&self) -> u32 {
        self.child.as_ref().expect("running").id()
    }

    fn wait_ready(&mut self, timeout: Duration) {
        let deadline = Instant::now() + timeout;
        loop {
            if let Some(status) = self.child.as_mut().unwrap().try_wait().unwrap() {
                panic!(
                    "node {} exited during boot ({status}):\n{}",
                    self.name,
                    self.stderr()
                );
            }
            if self.login().is_ok() && self.query("SELECT 1").is_ok() {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "node {} not ready:\n{}",
                self.name,
                self.stderr()
            );
            std::thread::sleep(Duration::from_millis(200));
        }
    }

    /// Wait for the process to exit; `None` on timeout.
    fn wait_exit(&mut self, timeout: Duration) -> Option<std::process::ExitStatus> {
        let deadline = Instant::now() + timeout;
        while Instant::now() < deadline {
            if let Some(status) = self.child.as_mut()?.try_wait().unwrap() {
                return Some(status);
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        None
    }

    fn kill9(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }

    fn signal(&self, signal: &str) {
        let status = Command::new("kill")
            .arg(format!("-{signal}"))
            .arg(self.pid().to_string())
            .status()
            .expect("send signal");
        assert!(status.success(), "kill -{signal} failed");
    }

    fn login(&self) -> Result<(), String> {
        let body = format!(r#"{{"username":"admin","password":"{CUSTOMER_PASSWORD}"}}"#);
        let (status, text) = http(&self.http, "POST", "/auth/login", None, Some(&body))?;
        if status != 200 {
            return Err(format!("login {status}: {text}"));
        }
        let value: serde_json::Value = serde_json::from_str(&text).map_err(|e| e.to_string())?;
        let token = value["token"].as_str().ok_or("no token")?.to_string();
        *self.token.lock().unwrap() = Some(token);
        Ok(())
    }

    fn query(&self, sql: &str) -> Result<serde_json::Value, String> {
        let token = self.token.lock().unwrap().clone();
        let body = serde_json::json!({ "query": sql }).to_string();
        let (status, text) = http(&self.http, "POST", "/query", token.as_deref(), Some(&body))?;
        if status != 200 {
            return Err(format!("query {status}: {text}"));
        }
        serde_json::from_str(&text).map_err(|e| format!("{e}: {text}"))
    }

    /// Publish a generation through the dedicated checkpoint operation.
    fn checkpoint(&self) {
        let token = self.token.lock().unwrap().clone();
        let (status, text) =
            http(&self.http, "POST", "/checkpoint", token.as_deref(), None).expect("checkpoint");
        assert_eq!(status, 200, "{text}");
        assert!(!text.contains("\"ok\":false"), "{text}");
    }

    fn metrics(&self) -> BTreeMap<String, f64> {
        let token = self.token.lock().unwrap().clone();
        let (_, text) =
            http(&self.http, "GET", "/metrics", token.as_deref(), None).unwrap_or_default();
        text.lines()
            .filter(|line| line.starts_with("reddb_serverless_"))
            .filter_map(|line| {
                let (name, value) = line.rsplit_once(' ')?;
                Some((name.to_string(), value.parse().ok()?))
            })
            .collect()
    }

    fn create_ledger(&self) {
        self.query("CREATE TABLE ledger (batch INT, seq INT, note TEXT)")
            .expect("create ledger");
    }

    /// One multi-row statement: the batch must be all-or-nothing.
    fn insert_batch(&self, batch: u64, note: &str) -> Result<(), String> {
        let rows: Vec<String> = (0..ROWS_PER_BATCH)
            .map(|seq| format!("({batch}, {seq}, '{note}')"))
            .collect();
        self.query(&format!(
            "INSERT INTO ledger (batch, seq, note) VALUES {}",
            rows.join(", ")
        ))
        .map(|_| ())
    }

    /// `batch -> rows present` for the whole ledger.
    fn ledger(&self) -> BTreeMap<u64, u64> {
        let value = self
            .query("SELECT batch, seq FROM ledger")
            .expect("read ledger");
        let mut rows = BTreeMap::new();
        collect_rows(&value, &mut rows);
        rows
    }
}

impl Drop for Node {
    fn drop(&mut self) {
        self.kill9();
    }
}

fn collect_rows(value: &serde_json::Value, out: &mut BTreeMap<u64, u64>) {
    match value {
        serde_json::Value::Object(map) => {
            let batch = map.get("batch").and_then(|v| v.as_u64());
            let seq = map.get("seq").and_then(|v| v.as_u64());
            if let (Some(batch), Some(_)) = (batch, seq) {
                *out.entry(batch).or_insert(0) += 1;
                return;
            }
            for child in map.values() {
                collect_rows(child, out);
            }
        }
        serde_json::Value::Array(items) => {
            for child in items {
                collect_rows(child, out);
            }
        }
        _ => {}
    }
}

fn http(
    addr: &str,
    method: &str,
    path: &str,
    token: Option<&str>,
    body: Option<&str>,
) -> Result<(u16, String), String> {
    let mut stream = TcpStream::connect(addr).map_err(|e| e.to_string())?;
    // A generation checkpoint uploads the entire database before replying.
    let timeout = if path == "/checkpoint" { 900 } else { 60 };
    stream
        .set_read_timeout(Some(Duration::from_secs(timeout)))
        .map_err(|e| e.to_string())?;
    let body = body.unwrap_or("");
    let mut request = format!(
        "{method} {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n",
        body.len()
    );
    if let Some(token) = token {
        request.push_str(&format!("Authorization: Bearer {token}\r\n"));
    }
    request.push_str("\r\n");
    request.push_str(body);
    stream
        .write_all(request.as_bytes())
        .map_err(|e| e.to_string())?;
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).map_err(|e| e.to_string())?;
    let text = String::from_utf8_lossy(&raw).to_string();
    let (head, body) = text.split_once("\r\n\r\n").ok_or("malformed response")?;
    let status = head
        .split_whitespace()
        .nth(1)
        .and_then(|code| code.parse().ok())
        .ok_or("no status")?;
    let body = if head
        .to_ascii_lowercase()
        .contains("transfer-encoding: chunked")
    {
        dechunk(body)
    } else {
        body.to_string()
    };
    Ok((status, body))
}

fn dechunk(mut body: &str) -> String {
    let mut out = String::new();
    while let Some((size, rest)) = body.split_once("\r\n") {
        let Ok(size) = usize::from_str_radix(size.trim(), 16) else {
            break;
        };
        if size == 0 || rest.len() < size {
            break;
        }
        out.push_str(&rest[..size]);
        body = rest[size..].trim_start_matches("\r\n");
    }
    out
}

/// Acknowledged batches with their acknowledgement time.
#[derive(Default)]
struct AckLog {
    acks: Mutex<Vec<(u64, Instant)>>,
    sent: AtomicU64,
}

/// Write batches `first..` from a background thread until `stop`.
fn start_writer(
    node: Arc<Node>,
    first: u64,
    pause: Duration,
    stop: Arc<AtomicBool>,
    log: Arc<AckLog>,
) -> std::thread::JoinHandle<()> {
    std::thread::spawn(move || {
        let mut batch = first;
        while !stop.load(Ordering::Acquire) {
            log.sent.store(batch + 1, Ordering::Release);
            match node.insert_batch(batch, "w") {
                Ok(()) => log.acks.lock().unwrap().push((batch, Instant::now())),
                Err(_) => return,
            }
            batch += 1;
            if !pause.is_zero() {
                std::thread::sleep(pause);
            }
        }
    })
}

/// Restored state must be an exact committed prefix: batches `0..k` with no
/// holes and no partially applied batch.
fn assert_exact_prefix(rows: &BTreeMap<u64, u64>, first: u64) -> u64 {
    let mut expected = first;
    for (batch, count) in rows.range(first..) {
        assert_eq!(*batch, expected, "hole before batch {batch}: {rows:?}");
        assert_eq!(
            *count, ROWS_PER_BATCH,
            "batch {batch} is half-applied ({count} rows)"
        );
        expected += 1;
    }
    expected
}

fn wait_lease_expiry(cluster: &Cluster) {
    std::thread::sleep(Duration::from_millis(cluster.lease_ttl_secs * 1000 + 1500));
}

// ---------------------------------------------------------------------------
// Drills
// ---------------------------------------------------------------------------

/// kill -9 the writer mid-write, restore on a new node: everything up to the
/// last archived LSN survives, nothing after it is half-applied, and the loss
/// stays inside the archive window. Small generation thresholds make
/// generations, checkpoint truncation, and segment GC happen mid-run.
#[test]
fn kill9_during_writes_restores_an_exact_committed_prefix() {
    // Refresh runs at one third of the lease. Leave room for a full archive
    // window even just before refresh. The takeover drill uses a short lease.
    let cluster = Cluster::new(10).with_env("RED_SERVERLESS_GENERATION_WAL_BYTES", "65536");
    let a = Arc::new(cluster.boot("a", None));
    a.create_ledger();
    let stop = Arc::new(AtomicBool::new(false));
    let log = Arc::new(AckLog::default());
    // A scheduler stall longer than the old three-second lease used to fence
    // the writer before the DDL reached the bucket. Count the first batch
    // against the same recovery bound as every subsequent acknowledgement.
    a.insert_batch(0, "w").expect("seed committed batch");
    log.acks.lock().unwrap().push((0, Instant::now()));
    a.signal("STOP");
    std::thread::sleep(ARCHIVE_WINDOW);
    a.signal("CONT");
    let writer = start_writer(
        Arc::clone(&a),
        1,
        Duration::from_millis(20),
        Arc::clone(&stop),
        Arc::clone(&log),
    );
    std::thread::sleep(Duration::from_secs(14));
    // This is a mid-write crash drill. A lease lost or a writer stopped
    // before the kill would exercise a different failure mode.
    let writer_active = !writer.is_finished();
    let killed_at = Instant::now();
    a.signal("KILL");
    stop.store(true, Ordering::Release);
    writer.join().expect("writer panicked");
    let mut a = writer_join_owned(a);
    a.kill9();
    let acks = log.acks.lock().unwrap().clone();
    assert!(
        writer_active && acks.len() > 1,
        "writer did not stay active through SIGKILL ({} acks): {}",
        acks.len(),
        a.stderr()
    );
    let generations = cluster.s3.puts(|key| key.ends_with("MANIFEST.json")).len();
    assert!(generations >= 2, "mid-run generations were published");

    wait_lease_expiry(&cluster);
    let b = cluster.boot("b", Some("a"));
    let rows = b.ledger();
    let restored = assert_exact_prefix(&rows, 0);
    let sent = log.sent.load(Ordering::Acquire);
    assert!(restored <= sent, "restored batches that were never sent");
    let lost: Vec<&(u64, Instant)> = acks
        .iter()
        .filter(|(batch, _)| *batch >= restored)
        .collect();
    let lost_window = lost
        .first()
        .map(|(_, at)| killed_at.saturating_duration_since(*at))
        .unwrap_or_default();
    eprintln!(
        "kill -9: acked={} restored={} lost_acked={} lost_window={:?} generations={generations}",
        acks.len(),
        restored,
        lost.len(),
        lost_window
    );
    assert!(
        lost_window <= RPO + ONE_BATCH_ALLOWANCE,
        "lost {lost_window:?} of acknowledged writes; bound is {:?}, writer_active={writer_active}\n{}",
        RPO + ONE_BATCH_ALLOWANCE,
        a.stderr()
    );
    // The restored node keeps writing and archiving under its own epoch.
    b.insert_batch(restored, "after-restore")
        .expect("restored node accepts writes");
}

fn writer_join_owned(arc: Arc<Node>) -> Node {
    let deadline = Instant::now() + Duration::from_secs(30);
    let mut arc = arc;
    loop {
        match Arc::try_unwrap(arc) {
            Ok(node) => return node,
            Err(back) => {
                assert!(Instant::now() < deadline, "writer thread did not stop");
                std::thread::sleep(Duration::from_millis(50));
                arc = back;
            }
        }
    }
}

/// Node loss: no shutdown, local disk deleted. The writes lost are bounded by
/// the archive window plus one batch upload.
#[test]
fn node_loss_is_bounded_by_the_archive_window() {
    let cluster = Cluster::new(3);
    let a = Arc::new(cluster.boot("a", None));
    a.create_ledger();
    let stop = Arc::new(AtomicBool::new(false));
    let log = Arc::new(AckLog::default());
    let writer = start_writer(
        Arc::clone(&a),
        0,
        Duration::from_millis(50),
        Arc::clone(&stop),
        Arc::clone(&log),
    );
    std::thread::sleep(Duration::from_secs(17));
    let pid = a.pid();
    let lost_at = Instant::now();
    Command::new("kill")
        .args(["-KILL", &pid.to_string()])
        .status()
        .unwrap();
    stop.store(true, Ordering::Release);
    let _ = writer.join();
    let mut a = writer_join_owned(a);
    a.kill9();
    std::fs::remove_dir_all(cluster.node_dir("a").join("tmp")).ok();
    for entry in std::fs::read_dir(cluster.node_dir("a")).unwrap() {
        let path = entry.unwrap().path();
        if path.file_name().is_some_and(|name| name != "cert.pem") {
            let _ = std::fs::remove_dir_all(&path).or_else(|_| std::fs::remove_file(&path));
        }
    }
    let acks = log.acks.lock().unwrap().clone();

    wait_lease_expiry(&cluster);
    let b = cluster.boot("b", Some("a"));
    let rows = b.ledger();
    let restored = assert_exact_prefix(&rows, 0);
    let first_lost = acks.iter().find(|(batch, _)| *batch >= restored);
    let lost_window = first_lost
        .map(|(_, at)| lost_at.saturating_duration_since(*at))
        .unwrap_or_default();
    let lost_acked = acks.iter().filter(|(batch, _)| *batch >= restored).count();
    let metrics = b.metrics();
    eprintln!(
        "node loss: acked={} restored={restored} lost_acked={lost_acked} lost_window={lost_window:?} restore_s={:?} replayed_segments={:?}",
        acks.len(),
        metrics.get("reddb_serverless_restore_duration_seconds"),
        cluster.segment_keys().len(),
    );
    assert!(restored > 0, "archived writes survived node loss");
    assert!(
        lost_window <= RPO + ONE_BATCH_ALLOWANCE,
        "lost {lost_window:?} of acknowledged writes; bound is {:?}",
        RPO + ONE_BATCH_ALLOWANCE
    );
}

/// The disk survives: every acknowledged write is there after each crash, also
/// those that never reached the bucket.
#[test]
fn a_restart_on_the_same_disk_loses_nothing() {
    let cluster = Cluster::new(3);
    let mut a = cluster.boot("a", None);
    a.create_ledger();
    for batch in 0..3 {
        a.insert_batch(batch, "w").expect("acknowledged");
        a.kill9();
        wait_lease_expiry(&cluster);
        a = cluster.boot("a", None);
        assert_eq!(
            assert_exact_prefix(&a.ledger(), 0),
            batch + 1,
            "{}",
            a.stderr()
        );
    }
    a.kill9();
    wait_lease_expiry(&cluster);
    // Each start published what it found on the disk.
    let b = cluster.boot("b", Some("a"));
    assert_eq!(assert_exact_prefix(&b.ledger(), 0), 3);
}

/// A bucket that accepts writes whose If-Match / If-None-Match no longer
/// hold (as OCI's S3-compatible API does) cannot fence a lease: boot fails.
#[test]
fn boot_refuses_a_bucket_that_ignores_conditional_writes() {
    let cluster = Cluster::new(30);
    cluster.s3.ignore_conditions();
    let mut a = cluster.spawn("a", None);
    let status = a
        .wait_exit(Duration::from_secs(60))
        .expect("boot fails instead of running unfenced");
    assert!(!status.success());
    assert!(
        a.stderr().contains("cannot fence a writer lease"),
        "{}",
        a.stderr()
    );
    assert!(
        cluster
            .s3
            .keys(&format!("{DATABASE_KEY}.serverless/"))
            .is_empty(),
        "nothing was published"
    );
}

/// Graceful sleep (SIGTERM) and move to another node lose nothing, twice.
#[test]
fn graceful_sleep_and_move_lose_nothing() {
    let cluster = Cluster::new(30);
    let mut a = cluster.boot("a", None);
    a.create_ledger();
    for batch in 0..40 {
        a.insert_batch(batch, "a").unwrap();
    }
    a.signal("TERM");
    let status = a.wait_exit(Duration::from_secs(60)).expect("a exits");
    assert!(
        status.success(),
        "graceful shutdown failed:\n{}",
        a.stderr()
    );
    // No lease wait: the sleeping writer released it after verifying.
    let mut b = cluster.boot("b", Some("a"));
    let rows = b.ledger();
    assert_eq!(assert_exact_prefix(&rows, 0), 40, "{rows:?}");
    for batch in 40..55 {
        b.insert_batch(batch, "b").unwrap();
    }
    b.signal("TERM");
    let status = b.wait_exit(Duration::from_secs(60)).expect("b exits");
    assert!(
        status.success(),
        "graceful shutdown failed:\n{}",
        b.stderr()
    );
    let c = cluster.boot("c", Some("a"));
    assert_eq!(assert_exact_prefix(&c.ledger(), 0), 55);
}

/// The writer is frozen with an archive upload in flight, a successor takes
/// over, and the stale upload lands afterwards. Restore must follow the
/// successor's epoch only, and the stale writer must not accept writes.
#[test]
fn lease_takeover_fences_the_stale_writer() {
    let cluster = Cluster::new(3);
    let a = cluster.boot("a", None);
    a.create_ledger();
    for batch in 0..20 {
        a.insert_batch(batch, "a").unwrap();
    }
    // Let those batches reach the bucket.
    std::thread::sleep(ARCHIVE_WINDOW + Duration::from_secs(2));
    let epoch_a = cluster.head()["wal_epochs"][0]["epoch"].as_u64().unwrap();
    let stale_prefix = format!("{DATABASE_KEY}.serverless/wal/{epoch_a:020}/");
    cluster.s3.hold_puts(&stale_prefix);
    for batch in 20..30 {
        a.insert_batch(batch, "stale").unwrap();
    }
    let deadline = Instant::now() + Duration::from_secs(15);
    while cluster.s3.held_puts() == 0 {
        assert!(
            Instant::now() < deadline,
            "stale segment upload never started"
        );
        std::thread::sleep(Duration::from_millis(100));
    }
    a.signal("STOP");
    wait_lease_expiry(&cluster);

    let b = cluster.boot("b", Some("a"));
    let rows_b = b.ledger();
    assert_eq!(assert_exact_prefix(&rows_b, 0), 20, "{rows_b:?}");
    for batch in 1000..1010 {
        b.insert_batch(batch, "b").unwrap();
    }
    let head = cluster.head();
    let epochs = head["wal_epochs"].as_array().unwrap().clone();
    let successor = epochs.last().unwrap();
    let successor_start = successor["start_lsn"].as_u64().unwrap();
    assert!(successor["epoch"].as_u64().unwrap() > epoch_a);

    // The frozen writer wakes up: its held upload lands now.
    a.signal("CONT");
    cluster.s3.release_puts();
    let deadline = Instant::now() + Duration::from_secs(20);
    let stale_landed = loop {
        let landed: Vec<String> = cluster
            .s3
            .keys(&stale_prefix)
            .into_iter()
            .filter(|key| {
                key.rsplit('/')
                    .next()
                    .and_then(|file| file.split('-').next())
                    .and_then(|first| first.parse::<u64>().ok())
                    .is_some_and(|first| first >= successor_start)
            })
            .collect();
        if !landed.is_empty() {
            break landed;
        }
        assert!(Instant::now() < deadline, "stale upload never landed");
        std::thread::sleep(Duration::from_millis(100));
    };
    eprintln!("stale segments in bucket after takeover: {stale_landed:?}");
    // No split brain: the stale writer refuses writes once it sees its lease
    // is gone.
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        if a.insert_batch(5000, "split-brain").is_err() {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "stale writer kept accepting writes"
        );
        std::thread::sleep(Duration::from_millis(200));
    }
    std::thread::sleep(ARCHIVE_WINDOW + Duration::from_secs(2));
    drop(b);
    wait_lease_expiry(&cluster);
    let c = cluster.boot("c", Some("a"));
    let rows_c = c.ledger();
    let expected: BTreeMap<u64, u64> = (0..20)
        .chain(1000..1010)
        .map(|batch| (batch, ROWS_PER_BATCH))
        .collect();
    assert_eq!(
        rows_c, expected,
        "restore follows the successor's epoch only"
    );
    assert!(
        !rows_c.contains_key(&5000) && (20..30).all(|batch| !rows_c.contains_key(&batch)),
        "stale writer's frames were replayed: {rows_c:?}"
    );
}

/// Replay is idempotent: restoring the same head twice yields byte-identical
/// files, and two independent boots from the bucket see the same state.
#[test]
fn restore_is_deterministic_and_replay_is_idempotent() {
    use reddb_server::runtime::serverless_wal_archive::restore_generation;
    let cluster = Cluster::new(3).with_env("RED_SERVERLESS_GENERATION_WAL_BYTES", "0");
    let mut a = cluster.boot("a", None);
    a.create_ledger();
    for window in 0..3u64 {
        for batch in window * 10..window * 10 + 10 {
            a.insert_batch(batch, "x").unwrap();
        }
        std::thread::sleep(ARCHIVE_WINDOW + Duration::from_secs(1));
    }
    a.kill9();
    assert!(
        cluster.segment_keys().len() >= 3,
        "several archived segments"
    );

    let head = reddb_file::decode_serverless_snapshot_head_json(
        &cluster
            .s3
            .read(&format!("{DATABASE_KEY}.serverless/HEAD.json"))
            .unwrap(),
    )
    .unwrap();
    let backend = cluster.backend();
    let first = tempfile::tempdir().unwrap();
    let second = tempfile::tempdir().unwrap();
    let one = restore_generation(&backend, &head, first.path()).expect("first restore");
    let two = restore_generation(&backend, &head, second.path()).expect("second restore");
    assert_eq!(one.last_lsn, two.last_lsn);
    assert!(one.frames_replayed > 0);
    for entry in walk(first.path()) {
        let relative = entry.strip_prefix(first.path()).unwrap();
        assert_eq!(
            std::fs::read(&entry).unwrap(),
            std::fs::read(second.path().join(relative)).unwrap(),
            "{} differs between restores",
            relative.display()
        );
    }
    // Restoring into a populated directory refuses instead of double-applying.
    assert!(restore_generation(&backend, &head, first.path()).is_err());

    wait_lease_expiry(&cluster);
    let mut b = cluster.boot("b", Some("a"));
    let state_b = b.ledger();
    assert_eq!(assert_exact_prefix(&state_b, 0), 30);
    b.kill9();
    wait_lease_expiry(&cluster);
    let c = cluster.boot("c", Some("a"));
    assert_eq!(c.ledger(), state_b, "second replay changed the state");
}

fn walk(root: &Path) -> Vec<PathBuf> {
    let mut out = Vec::new();
    for entry in std::fs::read_dir(root).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            out.extend(walk(&path));
        } else {
            out.push(path);
        }
    }
    out
}

/// A corrupted or missing segment fails the restore closed; the node refuses
/// to boot instead of opening with a gap.
#[test]
fn corrupted_or_missing_segment_fails_closed() {
    use reddb_server::runtime::serverless_wal_archive::restore_generation;
    let cluster = Cluster::new(3).with_env("RED_SERVERLESS_GENERATION_WAL_BYTES", "0");
    let mut a = cluster.boot("a", None);
    a.create_ledger();
    for window in 0..3u64 {
        for batch in window * 10..window * 10 + 10 {
            a.insert_batch(batch, "x").unwrap();
        }
        std::thread::sleep(ARCHIVE_WINDOW + Duration::from_secs(1));
    }
    a.kill9();
    let head_bytes = cluster
        .s3
        .read(&format!("{DATABASE_KEY}.serverless/HEAD.json"))
        .unwrap();
    let head = reddb_file::decode_serverless_snapshot_head_json(&head_bytes).unwrap();
    let generation_lsn = head.generation.as_ref().unwrap().wal_lsn;
    // Only segments after the generation are needed; the last one cannot be
    // told apart from "never uploaded", so damage one before it.
    let mut needed: Vec<(u64, String)> = cluster
        .segment_keys()
        .into_iter()
        .filter_map(|key| {
            let (_, first, _) = reddb_file::parse_serverless_wal_segment_key(&key)?;
            (first > generation_lsn).then_some((first, key))
        })
        .collect();
    needed.sort();
    assert!(needed.len() >= 2, "{needed:?}");
    let middle = needed[0].1.clone();
    let backend = cluster.backend();

    let original = cluster.s3.read(&middle).unwrap();
    let mut corrupted = original.clone();
    let flip = corrupted.len() / 2;
    corrupted[flip] ^= 0x5a;
    cluster.s3.overwrite(&middle, corrupted);
    let err = restore_generation(&backend, &head, tempfile::tempdir().unwrap().path())
        .expect_err("corruption detected");
    assert!(err.contains("checksum"), "{err}");

    wait_lease_expiry(&cluster);
    let mut b = cluster.spawn("b", Some("a"));
    let status = b
        .wait_exit(Duration::from_secs(60))
        .expect("node refuses to boot from a corrupted archive");
    assert!(!status.success());
    assert!(b.stderr().contains("restore failed"), "{}", b.stderr());

    cluster.s3.overwrite(&middle, original);
    cluster.s3.remove(&middle).unwrap();
    let err = restore_generation(&backend, &head, tempfile::tempdir().unwrap().path())
        .expect_err("gap detected");
    assert!(err.contains("gap"), "{err}");
    let mut c = cluster.spawn("c", Some("a"));
    let status = c
        .wait_exit(Duration::from_secs(60))
        .expect("node refuses to boot across a WAL gap");
    assert!(!status.success());
}

/// Idle databases issue no archive writes; steady writes issue at most one
/// segment PUT per archive window. Prints PUTs/hour for the report.
#[test]
fn archive_put_rate_is_zero_when_idle_and_windowed_under_writes() {
    let cluster = Cluster::new(30);
    let a = Arc::new(cluster.boot("a", None));
    a.create_ledger();
    a.insert_batch(0, "warm").unwrap();
    std::thread::sleep(ARCHIVE_WINDOW + Duration::from_secs(2));
    let wal = |key: &str| key.contains(".serverless/wal/");
    let lease = |key: &str| key.starts_with("leases/");
    let idle_start = Instant::now();
    let wal_before = cluster.s3.puts(wal).len();
    let all_before = cluster.s3.puts(|_| true).len();
    std::thread::sleep(Duration::from_secs(20));
    let idle = idle_start.elapsed();
    let idle_wal = cluster.s3.puts(wal).len() - wal_before;
    let idle_all = cluster.s3.puts(|_| true).len() - all_before;
    let idle_lease = cluster
        .s3
        .puts(lease)
        .iter()
        .filter(|(at, _)| *at >= idle_start)
        .count();
    assert_eq!(idle_wal, 0, "idle database uploaded WAL segments");

    let stop = Arc::new(AtomicBool::new(false));
    let log = Arc::new(AckLog::default());
    let busy_start = Instant::now();
    let wal_before = cluster.s3.puts(wal).len();
    let writer = start_writer(
        Arc::clone(&a),
        1,
        Duration::from_millis(25),
        Arc::clone(&stop),
        Arc::clone(&log),
    );
    std::thread::sleep(Duration::from_secs(30));
    stop.store(true, Ordering::Release);
    let _ = writer.join();
    let busy = busy_start.elapsed();
    let busy_wal = cluster.s3.puts(wal).len() - wal_before;
    let max_windows =
        usize::try_from(busy.as_millis() / ARCHIVE_WINDOW.as_millis()).unwrap_or(usize::MAX) + 2;
    let per_hour = |count: usize, span: Duration| count as f64 * 3600.0 / span.as_secs_f64();
    eprintln!(
        "PUTs/hour idle: wal={:.0} all={:.0} (lease renewals {:.0}); steady writes: wal={:.0} ({} batches acked)",
        per_hour(idle_wal, idle),
        per_hour(idle_all, idle),
        per_hour(idle_lease, idle),
        per_hour(busy_wal, busy),
        log.acks.lock().unwrap().len()
    );
    assert!(busy_wal >= 3, "steady writes are archived");
    assert!(
        busy_wal <= max_windows,
        "{busy_wal} segment PUTs in {busy:?} exceeds one per window"
    );
    let metrics = a.metrics();
    assert!(metrics["reddb_serverless_wal_archive_segments_total"] >= busy_wal as f64);
    assert!(
        metrics["reddb_serverless_wal_archive_lag_seconds"] <= 2.0 * ARCHIVE_WINDOW.as_secs_f64()
    );
}

#[test]
fn archived_batches_survive_both_wal_and_generation_restore() {
    restore_bulk(8);
}

/// Manual measurement on a ~500 MB database: archive lag under load,
/// generation publication, and restore time on a new node.
/// `cargo test --features backend-s3 --test serverless_wal_archive -- --ignored --nocapture`
#[test]
#[ignore = "manual 500 MB measurement"]
fn measure_500mb_archive_lag_and_restore() {
    let target_bytes: u64 = std::env::var("REDDB_ARCHIVE_MEASURE_BYTES")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(600 * 1024 * 1024);
    restore_bulk(target_bytes / (BULK_ROWS * 1000));
}

const BULK_ROWS: u64 = 500;

fn restore_bulk(statements: u64) {
    let cluster = Cluster::new(30).with_env("RED_SERVERLESS_GENERATION_WAL_BYTES", "0");
    let mut a = cluster.boot("a", None);
    a.query("CREATE TABLE bulk (id INT, payload TEXT)").unwrap();
    a.query("CREATE TABLE archive_fence (tag TEXT)").unwrap();
    // Pseudo-random payloads so page compression cannot shrink the store
    // far below the logical size.
    const ALPHABET: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+-*/=<>()[]{}!?#$%&@^_~:;,.";
    let mut seed = 0x9e37_79b9_7f4a_7c15u64;
    let mut payload = || {
        (0..1000)
            .map(|_| {
                seed ^= seed << 13;
                seed ^= seed >> 7;
                seed ^= seed << 17;
                ALPHABET[(seed % ALPHABET.len() as u64) as usize] as char
            })
            .collect::<String>()
    };
    let rows_per_statement = BULK_ROWS;
    let started = Instant::now();
    let mut max_lag = 0f64;
    let mut max_lag_bytes = 0f64;
    let mut lag_samples = Vec::new();
    for statement in 0..statements {
        let values: Vec<String> = (0..rows_per_statement)
            .map(|row| {
                format!(
                    "({}, '{}')",
                    statement * rows_per_statement + row,
                    payload()
                )
            })
            .collect();
        a.query(&format!(
            "INSERT INTO bulk (id, payload) VALUES {}",
            values.join(", ")
        ))
        .unwrap_or_else(|error| panic!("bulk insert {statement} failed: {error}\n{}", a.stderr()));
        if statement % 20 == 0 {
            let metrics = a.metrics();
            let lag = metrics["reddb_serverless_wal_archive_lag_seconds"];
            lag_samples.push(lag);
            max_lag = max_lag.max(lag);
            max_lag_bytes = max_lag_bytes.max(metrics["reddb_serverless_wal_archive_lag_bytes"]);
        }
    }
    let load = started.elapsed();
    // Capture and upload run asynchronously. Both LSNs can still describe
    // an earlier batch, even when the pending-byte gauge is zero. Fence the
    // crash on a later transaction observed in the remote WAL itself.
    const MARKER: &str = "after_last_bulk_commit_42fb9b6e";
    let mut inspected: std::collections::HashSet<_> = cluster.segment_keys().into_iter().collect();
    a.query(&format!(
        "INSERT INTO archive_fence (tag) VALUES ('{MARKER}')"
    ))
    .expect("append the restore fence");
    let deadline = Instant::now() + Duration::from_secs(120);
    let metrics = loop {
        let uploaded = cluster.segment_keys().into_iter().any(|key| {
            if !inspected.insert(key.clone()) {
                return false;
            }
            let bytes = cluster.s3.read(&key).expect("archived segment");
            bytes
                .windows(MARKER.len())
                .any(|part| part == MARKER.as_bytes())
        });
        if uploaded {
            break a.metrics();
        }
        assert!(
            Instant::now() < deadline,
            "restore fence did not reach storage"
        );
        std::thread::sleep(Duration::from_millis(200));
    };
    eprintln!(
        "load: {statements} statements x {rows_per_statement} rows in {load:?}; archive lag max={max_lag:.2}s p50={:.2}s max_bytes={max_lag_bytes}; segments={} archived_bytes={}",
        median(&mut lag_samples),
        metrics["reddb_serverless_wal_archive_segments_total"],
        metrics["reddb_serverless_wal_archive_bytes_total"],
    );
    // Restore #1: generation 1 (tiny) + the whole WAL stream.
    a.kill9();
    wait_lease_expiry(&cluster);
    let boot = Instant::now();
    // Allow the checkpoint handler to upload the full store within the
    // same budget as the bulk HTTP client.
    let mut b = cluster.spawn_with_args("b", Some("a"), &["--http-handler-timeout-ms", "900000"]);
    b.wait_ready(Duration::from_secs(900));
    let restore_wal = boot.elapsed();
    let b_metrics = b.metrics();
    let count_rows = |node: &Node| {
        let response = node.query("SELECT COUNT(*) AS n FROM bulk").unwrap();
        let count = &response["result"]["records"][0]["values"]["n"];
        assert_eq!(
            count.as_u64(),
            Some(statements * rows_per_statement),
            "{response}"
        );
        statements * rows_per_statement
    };
    count_rows(&b);
    eprintln!(
        "restore from WAL stream: ready in {restore_wal:?} (download+replay {:.2}s)",
        b_metrics["reddb_serverless_restore_duration_seconds"]
    );
    // Publish a full generation, then sleep (WAL flush only).
    let generation_started = Instant::now();
    b.checkpoint();
    let generation_time = generation_started.elapsed();
    let sleep_started = Instant::now();
    b.signal("TERM");
    assert!(b.wait_exit(Duration::from_secs(600)).unwrap().success());
    eprintln!(
        "generation publish (checkpoint + upload): {generation_time:?}; graceful sleep afterwards: {:?}",
        sleep_started.elapsed()
    );
    let head = reddb_file::decode_serverless_snapshot_head_json(
        &cluster
            .s3
            .read(&format!("{DATABASE_KEY}.serverless/HEAD.json"))
            .unwrap(),
    )
    .unwrap();
    let manifest = reddb_file::decode_serverless_generation_manifest_json(
        &cluster
            .s3
            .read(&head.generation.unwrap().manifest_key)
            .unwrap(),
    )
    .unwrap();
    let generation_bytes = manifest.total_bytes();
    let boot = Instant::now();
    let mut c = cluster.spawn("c", Some("a"));
    c.wait_ready(Duration::from_secs(900));
    let restore_generation = boot.elapsed();
    let c_metrics = c.metrics();
    let count = count_rows(&c);
    eprintln!(
        "restore from generation ({generation_bytes} B in {} files): ready in {restore_generation:?} (download {:.2}s); rows={count}",
        manifest.files.len(),
        c_metrics["reddb_serverless_restore_duration_seconds"]
    );
}

fn median(samples: &mut [f64]) -> f64 {
    if samples.is_empty() {
        return 0.0;
    }
    samples.sort_by(|a, b| a.partial_cmp(b).unwrap());
    samples[samples.len() / 2]
}

/// Only the database's archive, credential registry and leases belong in the bucket.
#[test]
fn archive_objects_stay_under_the_database_root() {
    let cluster = Cluster::new(30);
    let a = cluster.boot("a", None);
    a.create_ledger();
    a.insert_batch(0, "x").unwrap();
    std::thread::sleep(ARCHIVE_WINDOW + Duration::from_secs(2));
    let support = reddb_file::support_dir_for(&cluster.node_dir("a").join("data.rdb"));
    let scratch = support.join(reddb_file::host::SCRATCH_DIR_NAME);
    std::fs::create_dir_all(&scratch).unwrap();
    std::fs::write(
        scratch.join("reddb-lease-wal-segment-canary.json"),
        b"temporary",
    )
    .unwrap();
    a.checkpoint();
    let keys = cluster.s3.keys("");
    let root = format!("{DATABASE_KEY}.serverless/");
    let registry = format!("{DATABASE_KEY}.credentials.v1/");
    let unexpected: BTreeSet<&String> = keys
        .iter()
        .filter(|key| {
            let credential = key.strip_prefix(&registry).is_some_and(|owner| {
                owner.len() == 64 && owner.bytes().all(|byte| byte.is_ascii_hexdigit())
            });
            !key.starts_with(&root) && !key.starts_with("leases/") && !credential
        })
        .collect();
    assert!(unexpected.is_empty(), "{unexpected:?}");
    let head = cluster.head();
    assert_eq!(head["format_version"], 2, "{head}");
    let bytes = cluster
        .s3
        .read(head["generation_manifest_key"].as_str().unwrap())
        .expect("published manifest");
    let manifest = reddb_file::decode_serverless_generation_manifest_json(&bytes).unwrap();
    assert!(
        !manifest.files.iter().any(|file| file
            .relative_path
            .contains("reddb-lease-wal-segment-canary")),
        "a generation must never contain the writer's scratch files"
    );
}
