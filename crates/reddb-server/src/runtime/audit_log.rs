use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{mpsc, Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use crate::crypto::{os_random, sha256};
use crate::json::{Map, Value as JsonValue};
use reddb_types::encoding::base64_encode;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AuditAuthSource {
    ApiKey,
    Session,
    Password,
    Oauth,
    ClientCert,
    Anonymous,
    System,
}

impl AuditAuthSource {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::ApiKey => "api_key",
            Self::Session => "session",
            Self::Password => "password",
            Self::Oauth => "oauth",
            Self::ClientCert => "client_cert",
            Self::Anonymous => "anonymous",
            Self::System => "system",
        }
    }
    pub fn parse(s: &str) -> Option<Self> {
        Some(match s {
            "api_key" => Self::ApiKey,
            "session" => Self::Session,
            "password" => Self::Password,
            "oauth" => Self::Oauth,
            "client_cert" => Self::ClientCert,
            "anonymous" => Self::Anonymous,
            "system" => Self::System,
            _ => return None,
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    Success,
    Denied,
    Error,
}

impl Outcome {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Success => "success",
            Self::Denied => "denied",
            Self::Error => "error",
        }
    }
    pub fn parse(s: &str) -> Option<Self> {
        Some(match s {
            "success" | "ok" => Self::Success,
            "denied" | "deny" => Self::Denied,
            "error" | "err" => Self::Error,
            _ => return None,
        })
    }
}

#[derive(Debug, Clone)]
pub struct AuditEvent {
    pub ts: u128,
    pub event_id: String,
    pub principal: Option<String>,
    pub source: AuditAuthSource,
    pub tenant: Option<String>,
    pub action: String,
    pub resource: Option<String>,
    pub outcome: Outcome,
    pub detail: JsonValue,
    pub remote_addr: Option<String>,
    pub correlation_id: Option<String>,
}

impl AuditEvent {
    pub fn builder(action: impl Into<String>) -> AuditEventBuilder {
        AuditEventBuilder {
            inner: AuditEvent {
                ts: crate::utils::now_unix_millis() as u128,
                event_id: new_event_id(),
                principal: None,
                source: AuditAuthSource::System,
                tenant: None,
                action: action.into(),
                resource: None,
                outcome: Outcome::Success,
                detail: JsonValue::Null,
                remote_addr: None,
                correlation_id: None,
            },
        }
    }
    fn with_login(self) -> Self {
        let Some(login) = crate::runtime::execution_context::current_auth_principal() else {
            return self;
        };
        if self.principal.as_ref() != Some(&login.username) || self.tenant == login.tenant {
            return self;
        }
        let login = AuditFieldEscaper::field("login", login.to_string());
        AuditEventBuilder { inner: self }.field(login).build()
    }
    pub fn from_legacy(
        action: &str,
        principal: &str,
        target: &str,
        result: &str,
        details: JsonValue,
    ) -> Self {
        let outcome = if result == "ok" {
            Outcome::Success
        } else if result.starts_with("err") {
            Outcome::Error
        } else if result.starts_with("denied") || result.starts_with("deny") {
            Outcome::Denied
        } else {
            Outcome::Success
        };
        let mut detail = details;
        if !result.is_empty() && result != "ok" {
            let mut obj = match detail {
                JsonValue::Object(map) => map,
                JsonValue::Null => Map::new(),
                other => {
                    let mut m = Map::new();
                    m.insert("legacy".to_string(), other);
                    m
                }
            };
            obj.entry("result_text".to_string())
                .or_insert(JsonValue::String(result.to_string()));
            detail = JsonValue::Object(obj);
        }
        Self {
            ts: crate::utils::now_unix_millis() as u128,
            event_id: new_event_id(),
            principal: if principal.is_empty() || principal == "system" {
                None
            } else {
                Some(principal.to_string())
            },
            source: if principal == "system" {
                AuditAuthSource::System
            } else if principal.is_empty() {
                AuditAuthSource::Anonymous
            } else {
                AuditAuthSource::Password
            },
            tenant: None,
            action: action.to_string(),
            resource: if target.is_empty() {
                None
            } else {
                Some(target.to_string())
            },
            outcome,
            detail,
            remote_addr: None,
            correlation_id: None,
        }
    }
    pub fn to_json_line(&self, prev_hash: Option<&str>) -> String {
        let mut object = crate::json_map!({
            "ts": self.ts as f64,
            "ts_iso": format_iso8601(self.ts as u64),
            "event_id": self.event_id.clone(),
        });
        if let Some(p) = &self.principal {
            object.insert("principal".to_string(), JsonValue::String(p.clone()));
        }
        object.insert(
            "source".to_string(),
            JsonValue::String(self.source.as_str().to_string()),
        );
        if let Some(t) = &self.tenant {
            object.insert("tenant".to_string(), JsonValue::String(t.clone()));
        }
        object.insert("action".to_string(), JsonValue::String(self.action.clone()));
        if let Some(r) = &self.resource {
            object.insert("resource".to_string(), JsonValue::String(r.clone()));
        }
        object.insert(
            "outcome".to_string(),
            JsonValue::String(self.outcome.as_str().to_string()),
        );
        if !matches!(self.detail, JsonValue::Null) {
            object.insert("detail".to_string(), self.detail.clone());
        }
        if let Some(ip) = &self.remote_addr {
            object.insert("remote_addr".to_string(), JsonValue::String(ip.clone()));
        }
        if let Some(cid) = &self.correlation_id {
            object.insert("correlation_id".to_string(), JsonValue::String(cid.clone()));
        }
        if let Some(h) = prev_hash {
            object.insert("prev_hash".to_string(), JsonValue::String(h.to_string()));
        }
        JsonValue::Object(object).to_string_compact()
    }
    pub fn parse_line(line: &str) -> Option<Self> {
        let v: JsonValue = crate::json::from_str(line).ok()?;
        let action = v.get("action")?.as_str()?.to_string();
        let outcome_s = v.get("outcome").and_then(|n| n.as_str()).unwrap_or("");
        let outcome = Outcome::parse(outcome_s)?;
        let ts = v.get("ts").and_then(|n| n.as_f64()).unwrap_or(0.0) as u128;
        let event_id = v
            .get("event_id")
            .and_then(|n| n.as_str())
            .unwrap_or("")
            .to_string();
        let source = v
            .get("source")
            .and_then(|n| n.as_str())
            .and_then(AuditAuthSource::parse)
            .unwrap_or(AuditAuthSource::System);
        Some(Self {
            ts,
            event_id,
            principal: v
                .get("principal")
                .and_then(|n| n.as_str())
                .map(|s| s.to_string()),
            source,
            tenant: v
                .get("tenant")
                .and_then(|n| n.as_str())
                .map(|s| s.to_string()),
            action,
            resource: v
                .get("resource")
                .and_then(|n| n.as_str())
                .map(|s| s.to_string()),
            outcome,
            detail: v.get("detail").cloned().unwrap_or(JsonValue::Null),
            remote_addr: v
                .get("remote_addr")
                .and_then(|n| n.as_str())
                .map(|s| s.to_string()),
            correlation_id: v
                .get("correlation_id")
                .and_then(|n| n.as_str())
                .map(|s| s.to_string()),
        })
    }
}

pub struct AuditEventBuilder {
    inner: AuditEvent,
}

impl AuditEventBuilder {
    pub fn principal(mut self, principal: impl Into<String>) -> Self {
        self.inner.principal = Some(principal.into());
        self
    }
    pub fn principal_opt(mut self, principal: Option<String>) -> Self {
        self.inner.principal = principal;
        self
    }
    pub fn source(mut self, source: AuditAuthSource) -> Self {
        self.inner.source = source;
        self
    }
    pub fn tenant(mut self, tenant: impl Into<String>) -> Self {
        self.inner.tenant = Some(tenant.into());
        self
    }
    pub fn resource(mut self, resource: impl Into<String>) -> Self {
        self.inner.resource = Some(resource.into());
        self
    }
    pub fn outcome(mut self, outcome: Outcome) -> Self {
        self.inner.outcome = outcome;
        self
    }
    pub fn detail(mut self, detail: JsonValue) -> Self {
        self.inner.detail = detail;
        self
    }
    pub fn field(mut self, field: AuditField) -> Self {
        let mut obj = match std::mem::replace(&mut self.inner.detail, JsonValue::Null) {
            JsonValue::Object(map) => map,
            JsonValue::Null => Map::new(),
            other => {
                let mut m = Map::new();
                m.insert("legacy_detail".to_string(), other);
                m
            }
        };
        obj.insert(field.name.to_string(), field.value.into_json_value());
        self.inner.detail = JsonValue::Object(obj);
        self
    }
    pub fn fields(mut self, fields: impl IntoIterator<Item = AuditField>) -> Self {
        for f in fields {
            self = self.field(f);
        }
        self
    }
    pub fn remote_addr(mut self, addr: impl Into<String>) -> Self {
        self.inner.remote_addr = Some(addr.into());
        self
    }
    pub fn correlation_id(mut self, cid: impl Into<String>) -> Self {
        self.inner.correlation_id = Some(cid.into());
        self
    }
    pub fn build(self) -> AuditEvent {
        self.inner
    }
}

#[derive(Debug, Clone)]
pub enum AuditValue {
    String(String),
    Bytes(Vec<u8>),
    Number(i64),
    Bool(bool),
    Null,
}

impl AuditValue {
    fn into_json_value(self) -> JsonValue {
        match self {
            AuditValue::String(s) => JsonValue::String(s),
            AuditValue::Bytes(bytes) => JsonValue::String(base64_encode(&bytes)),
            AuditValue::Number(n) => JsonValue::Number(n as f64),
            AuditValue::Bool(b) => JsonValue::Bool(b),
            AuditValue::Null => JsonValue::Null,
        }
    }
}

impl From<String> for AuditValue {
    fn from(value: String) -> Self {
        AuditValue::String(value)
    }
}

impl From<&str> for AuditValue {
    fn from(value: &str) -> Self {
        AuditValue::String(value.to_string())
    }
}

impl From<&String> for AuditValue {
    fn from(value: &String) -> Self {
        AuditValue::String(value.clone())
    }
}

impl From<Vec<u8>> for AuditValue {
    fn from(value: Vec<u8>) -> Self {
        AuditValue::Bytes(value)
    }
}

impl From<&[u8]> for AuditValue {
    fn from(value: &[u8]) -> Self {
        AuditValue::Bytes(value.to_vec())
    }
}

impl From<i64> for AuditValue {
    fn from(value: i64) -> Self {
        AuditValue::Number(value)
    }
}

impl From<u64> for AuditValue {
    fn from(value: u64) -> Self {
        AuditValue::Number(if value > i64::MAX as u64 {
            i64::MAX
        } else {
            value as i64
        })
    }
}

impl From<u32> for AuditValue {
    fn from(value: u32) -> Self {
        AuditValue::Number(value as i64)
    }
}

impl From<usize> for AuditValue {
    fn from(value: usize) -> Self {
        AuditValue::Number(if value > i64::MAX as usize {
            i64::MAX
        } else {
            value as i64
        })
    }
}

impl From<bool> for AuditValue {
    fn from(value: bool) -> Self {
        AuditValue::Bool(value)
    }
}

impl<T: Into<AuditValue>> From<Option<T>> for AuditValue {
    fn from(value: Option<T>) -> Self {
        match value {
            Some(v) => v.into(),
            None => AuditValue::Null,
        }
    }
}

#[derive(Debug, Clone)]
pub struct AuditField {
    name: &'static str,
    value: AuditValue,
}

impl AuditField {
    pub fn name(&self) -> &'static str {
        self.name
    }
    pub fn value(&self) -> &AuditValue {
        &self.value
    }
}

pub struct AuditFieldEscaper;

impl AuditFieldEscaper {
    pub fn field(name: &'static str, value: impl Into<AuditValue>) -> AuditField {
        AuditField {
            name,
            value: value.into(),
        }
    }
}

fn new_event_id() -> String {
    const ALPHABET: &[u8; 32] = b"0123456789ABCDEFGHJKMNPQRSTVWXYZ";
    let now_ms = crate::utils::now_unix_millis();
    let mut rand_bytes = [0u8; 10];
    let _ = os_random::fill_bytes(&mut rand_bytes);
    let mut out = String::with_capacity(26);
    for i in (0..10).rev() {
        let shift = (i as u32) * 5;
        let idx = ((now_ms >> shift) & 0x1f) as usize;
        out.push(ALPHABET[idx] as char);
    }
    let mut acc: u128 = 0;
    for &b in &rand_bytes {
        acc = (acc << 8) | (b as u128);
    }
    for i in (0..16).rev() {
        let shift = (i as u32) * 5;
        let idx = ((acc >> shift) & 0x1f) as usize;
        out.push(ALPHABET[idx] as char);
    }
    out
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FsyncMode {
    Off,
    Every,
    Periodic,
}

impl FsyncMode {
    fn from_env() -> Self {
        match std::env::var("RED_AUDIT_FSYNC")
            .unwrap_or_default()
            .to_ascii_lowercase()
            .as_str()
        {
            "every" | "strong" | "on" => Self::Every,
            "off" | "none" => Self::Off,
            _ => Self::Periodic,
        }
    }
}

enum WriterMsg {
    Event(Box<AuditEvent>),
    Flush(mpsc::Sender<()>),
    Shutdown,
}

#[derive(Debug)]
pub struct AuditLogger {
    path: PathBuf,
    tx: Mutex<Option<mpsc::SyncSender<WriterMsg>>>,
    fallback_lock: Mutex<()>,
    last_hash: Arc<Mutex<Option<String>>>,
    max_bytes: u64,
    fsync_mode: FsyncMode,
    stream_url: Option<String>,
    writer_started: AtomicBool,
    writer_alive: Arc<AtomicBool>,
    pending: Arc<AtomicU64>,
    handle: Mutex<Option<JoinHandle<()>>>,
}

impl AuditLogger {
    pub(crate) fn stderr() -> Self {
        Self::with_settings(PathBuf::new(), 0, FsyncMode::Periodic, None)
    }
    pub fn for_data_path(data_path: &Path) -> Self {
        Self::with_path(reddb_file::layout::legacy_audit_log_path(data_path))
    }
    pub fn for_destination(
        dest: &crate::storage::layout::LogDestination,
        fallback_data_path: &Path,
    ) -> Self {
        use crate::storage::layout::LogDestination;
        match dest {
            LogDestination::File(path) => {
                if !path.as_os_str().is_empty() {
                    if let Some(parent) = path.parent() {
                        if !parent.as_os_str().is_empty() {
                            let _ = reddb_file::host::create_private_dir(parent);
                        }
                    }
                    let _ = open_active(path);
                }
                Self::with_path(path.clone())
            }
            LogDestination::Stderr => Self::for_data_path(fallback_data_path),
            LogDestination::Syslog => {
                tracing::warn!(
                    target: "reddb::audit",
                    "audit LogDestination::Syslog requested; sink not implemented, falling back to file next to data path"
                );
                Self::for_data_path(fallback_data_path)
            }
        }
    }
    pub fn with_path(path: PathBuf) -> Self {
        let max_bytes = std::env::var("RED_AUDIT_MAX_BYTES")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(64 * 1024 * 1024);
        let fsync_mode = FsyncMode::from_env();
        let stream_url = std::env::var("RED_AUDIT_STREAM_URL")
            .ok()
            .filter(|s| !s.is_empty());
        Self::with_settings(path, max_bytes, fsync_mode, stream_url)
    }
    pub fn with_max_bytes(path: PathBuf, max_bytes: u64) -> Self {
        Self::with_settings(path, max_bytes, FsyncMode::Periodic, None)
    }
    fn with_settings(
        path: PathBuf,
        max_bytes: u64,
        fsync_mode: FsyncMode,
        stream_url: Option<String>,
    ) -> Self {
        let writer_alive = Arc::new(AtomicBool::new(false));
        let pending = Arc::new(AtomicU64::new(0));
        let mut seed: Option<String> = None;
        if !path.as_os_str().is_empty() {
            if let Ok(body) = std::fs::read_to_string(&path) {
                if let Some(line) = body.lines().last() {
                    seed = Some(crate::utils::to_hex(&sha256::sha256(line.as_bytes())));
                }
            }
        }
        let last_hash = Arc::new(Mutex::new(seed));
        Self {
            path,
            tx: Mutex::new(None),
            fallback_lock: Mutex::new(()),
            last_hash,
            max_bytes,
            fsync_mode,
            stream_url,
            writer_started: AtomicBool::new(false),
            writer_alive: Arc::clone(&writer_alive),
            pending: Arc::clone(&pending),
            handle: Mutex::new(None),
        }
    }
    pub fn path(&self) -> &Path {
        &self.path
    }
    pub fn max_bytes(&self) -> u64 {
        self.max_bytes
    }
    #[cfg(not(target_family = "wasm"))]
    fn ensure_writer_started_locked(&self, tx_slot: &mut Option<mpsc::SyncSender<WriterMsg>>) {
        if tx_slot.is_some()
            || self.path.as_os_str().is_empty()
            || self.writer_started.swap(true, Ordering::AcqRel)
        {
            return;
        }
        let (tx, rx) = mpsc::sync_channel::<WriterMsg>(1024);
        *tx_slot = Some(tx);
        let path = self.path.clone();
        let max_bytes = self.max_bytes;
        let fsync_mode = self.fsync_mode;
        let stream_url = self.stream_url.clone();
        let writer_alive = Arc::clone(&self.writer_alive);
        let pending = Arc::clone(&self.pending);
        let last_hash = Arc::clone(&self.last_hash);
        writer_alive.store(true, Ordering::SeqCst);
        let handle = thread::Builder::new()
            .name("reddb-audit-writer".to_string())
            .spawn(move || {
                writer_loop(
                    rx,
                    path,
                    max_bytes,
                    fsync_mode,
                    stream_url,
                    writer_alive,
                    pending,
                    last_hash,
                );
            })
            .expect("spawn audit writer thread");
        *self.handle.lock().unwrap_or_else(|e| e.into_inner()) = Some(handle);
    }
    pub fn current_hash(&self) -> Option<String> {
        self.last_hash
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }
    pub fn wait_idle(&self, timeout: Duration) -> bool {
        let deadline = Instant::now() + timeout;
        let tx_guard = self.tx.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(tx) = tx_guard.as_ref() {
            let (back_tx, back_rx) = mpsc::channel();
            if tx.send(WriterMsg::Flush(back_tx)).is_err() {
                return false;
            }
            drop(tx_guard);
            let remaining = deadline.saturating_duration_since(Instant::now());
            return back_rx.recv_timeout(remaining).is_ok();
        }
        !self.path.as_os_str().is_empty() && !self.writer_started.load(Ordering::Acquire)
    }
    pub fn record(
        &self,
        action: &str,
        principal: &str,
        target: &str,
        result: &str,
        details: JsonValue,
    ) {
        let event = AuditEvent::from_legacy(action, principal, target, result, details);
        self.record_event(event);
    }
    pub fn record_event(&self, event: AuditEvent) {
        let event = event.with_login();
        #[allow(unused_mut)]
        let mut tx_guard = self.tx.lock().unwrap_or_else(|e| e.into_inner());
        #[cfg(not(target_family = "wasm"))]
        self.ensure_writer_started_locked(&mut tx_guard);
        let recovered_event: AuditEvent;
        if let Some(tx) = tx_guard.as_ref() {
            self.pending.fetch_add(1, Ordering::SeqCst);
            match tx.try_send(WriterMsg::Event(Box::new(event))) {
                Ok(()) => return,
                Err(mpsc::TrySendError::Full(msg)) => {
                    self.pending.fetch_sub(1, Ordering::SeqCst);
                    tracing::warn!(
                        target: "reddb::audit",
                        "audit channel saturated; falling back to sync write"
                    );
                    recovered_event = match msg {
                        WriterMsg::Event(ev) => *ev,
                        _ => return,
                    };
                }
                Err(mpsc::TrySendError::Disconnected(msg)) => {
                    self.pending.fetch_sub(1, Ordering::SeqCst);
                    recovered_event = match msg {
                        WriterMsg::Event(ev) => *ev,
                        _ => return,
                    };
                }
            }
        } else {
            recovered_event = event;
        }
        drop(tx_guard);
        self.write_direct(recovered_event);
    }
    fn write_direct(&self, event: AuditEvent) {
        let _g = self.fallback_lock.lock().unwrap_or_else(|e| e.into_inner());
        let prev = self
            .last_hash
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        let line = event.to_json_line(prev.as_deref());
        let written = if self.path.as_os_str().is_empty() {
            writeln!(std::io::stderr().lock(), "{line}").map(|()| None)
        } else {
            append_line_with_rotation(&self.path, &line, self.max_bytes)
        };
        let pruned = match written {
            Ok(pruned) => pruned,
            Err(err) => {
                tracing::warn!(
                    target: "reddb::audit",
                    error = %err,
                    path = %self.path.display(),
                    "direct audit append failed"
                );
                return;
            }
        };
        let mut new_hash = crate::utils::to_hex(&sha256::sha256(line.as_bytes()));
        if let Some(url) = &self.stream_url {
            stream_post(url, &line);
        }
        tracing::info!(target: "reddb::audit", "{line}");
        if let Some(pruned) = pruned {
            let line = archive_pruned_event(&pruned).to_json_line(Some(&new_hash));
            if append_line_with_rotation(&self.path, &line, u64::MAX).is_ok() {
                new_hash = crate::utils::to_hex(&sha256::sha256(line.as_bytes()));
                tracing::info!(target: "reddb::audit", "{line}");
            }
        }
        if let Ok(mut g) = self.last_hash.lock() {
            *g = Some(new_hash);
        }
    }
}

impl Drop for AuditLogger {
    fn drop(&mut self) {
        let mut tx_guard = self.tx.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(tx) = tx_guard.take() {
            let _ = tx.send(WriterMsg::Shutdown);
        }
        drop(tx_guard);
        if let Some(handle) = self.handle.lock().unwrap_or_else(|e| e.into_inner()).take() {
            let _ = handle.join();
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn writer_loop(
    rx: mpsc::Receiver<WriterMsg>,
    path: PathBuf,
    max_bytes: u64,
    fsync_mode: FsyncMode,
    stream_url: Option<String>,
    writer_alive: Arc<AtomicBool>,
    pending: Arc<AtomicU64>,
    last_hash: Arc<Mutex<Option<String>>>,
) {
    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            let _ = reddb_file::host::create_private_dir(parent);
        }
    }
    let mut writer = match open_active(&path) {
        Ok(w) => w,
        Err(err) => {
            tracing::error!(target: "reddb::audit", error = %err, "audit writer init failed");
            writer_alive.store(false, Ordering::SeqCst);
            return;
        }
    };
    let mut bytes_written: u64 = std::fs::metadata(&path).map(|m| m.len()).unwrap_or(0);
    let periodic_interval = Duration::from_millis(250);
    let mut last_flush = Instant::now();
    let mut buffered_since_fsync: u64 = 0;
    loop {
        let recv_timeout = match fsync_mode {
            FsyncMode::Periodic => periodic_interval,
            FsyncMode::Every | FsyncMode::Off => Duration::from_secs(1),
        };
        match rx.recv_timeout(recv_timeout) {
            Ok(WriterMsg::Event(event)) => {
                let prev = last_hash.lock().unwrap_or_else(|e| e.into_inner()).clone();
                let line = event.to_json_line(prev.as_deref());
                let line_bytes = line.len() as u64 + 1;
                if let Err(err) = write_line(&mut writer, &line) {
                    tracing::warn!(
                        target: "reddb::audit",
                        error = %err,
                        "audit write failed; reopening"
                    );
                    if let Ok(w2) = open_active(&path) {
                        writer = w2;
                        let _ = write_line(&mut writer, &line);
                    }
                }
                bytes_written = bytes_written.saturating_add(line_bytes);
                let new_hash = crate::utils::to_hex(&sha256::sha256(line.as_bytes()));
                if let Ok(mut g) = last_hash.lock() {
                    *g = Some(new_hash);
                }
                if let Some(url) = &stream_url {
                    stream_post(url, &line);
                }
                tracing::info!(target: "reddb::audit", "{line}");
                pending.fetch_sub(1, Ordering::SeqCst);
                buffered_since_fsync += 1;
                match fsync_mode {
                    FsyncMode::Every => {
                        let _ = writer.flush();
                        let _ = writer.get_ref().sync_data();
                        buffered_since_fsync = 0;
                    }
                    FsyncMode::Periodic => {
                        if last_flush.elapsed() >= periodic_interval {
                            let _ = writer.flush();
                            let _ = writer.get_ref().sync_data();
                            last_flush = Instant::now();
                            buffered_since_fsync = 0;
                        }
                    }
                    FsyncMode::Off => {}
                }
                if bytes_written >= max_bytes {
                    let _ = writer.flush();
                    let _ = writer.get_ref().sync_data();
                    let pruned = match rotate(&path) {
                        Ok(pruned) => pruned,
                        Err(err) => {
                            tracing::warn!(
                                target: "reddb::audit",
                                error = %err,
                                "audit rotation failed; continuing in-place"
                            );
                            None
                        }
                    };
                    match open_active(&path) {
                        Ok(w2) => writer = w2,
                        Err(err) => {
                            tracing::error!(
                                target: "reddb::audit",
                                error = %err,
                                "audit reopen failed after rotate"
                            );
                            break;
                        }
                    }
                    last_flush = Instant::now();
                    buffered_since_fsync = 0;
                    bytes_written = 0;
                    if let Some(pruned) = pruned {
                        let prev = last_hash.lock().unwrap_or_else(|e| e.into_inner()).clone();
                        let line = archive_pruned_event(&pruned).to_json_line(prev.as_deref());
                        if write_line(&mut writer, &line).is_ok() {
                            bytes_written = line.len() as u64 + 1;
                            if let Ok(mut g) = last_hash.lock() {
                                *g = Some(crate::utils::to_hex(&sha256::sha256(line.as_bytes())));
                            }
                            tracing::info!(target: "reddb::audit", "{line}");
                        }
                    }
                }
            }
            Ok(WriterMsg::Flush(ack)) => {
                let _ = writer.flush();
                let _ = writer.get_ref().sync_data();
                last_flush = Instant::now();
                buffered_since_fsync = 0;
                let _ = ack.send(());
            }
            Ok(WriterMsg::Shutdown) => {
                let _ = writer.flush();
                let _ = writer.get_ref().sync_data();
                break;
            }
            Err(mpsc::RecvTimeoutError::Timeout) => {
                if buffered_since_fsync > 0 {
                    let _ = writer.flush();
                    let _ = writer.get_ref().sync_data();
                    last_flush = Instant::now();
                    buffered_since_fsync = 0;
                }
            }
            Err(mpsc::RecvTimeoutError::Disconnected) => {
                let _ = writer.flush();
                let _ = writer.get_ref().sync_data();
                break;
            }
        }
    }
    writer_alive.store(false, Ordering::SeqCst);
}

fn open_active(path: &Path) -> std::io::Result<BufWriter<std::fs::File>> {
    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            reddb_file::host::create_private_dir(parent)?;
        }
    }
    let f = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)?;
    Ok(BufWriter::new(f))
}

fn write_line(writer: &mut BufWriter<std::fs::File>, line: &str) -> std::io::Result<()> {
    writer.write_all(line.as_bytes())?;
    writer.write_all(b"\n")?;
    Ok(())
}

fn append_line_with_rotation(
    path: &Path,
    line: &str,
    max_bytes: u64,
) -> std::io::Result<Option<reddb_file::AuditArchivePrune>> {
    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            reddb_file::host::create_private_dir(parent)?;
        }
    }
    let mut file = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)?;
    file.write_all(line.as_bytes())?;
    file.write_all(b"\n")?;
    file.sync_data()?;
    drop(file);
    if let Ok(meta) = std::fs::metadata(path) {
        if meta.len() >= max_bytes {
            return Ok(rotate(path).ok().flatten());
        }
    }
    Ok(None)
}

fn rotate(active: &Path) -> std::io::Result<Option<reddb_file::AuditArchivePrune>> {
    let ts = crate::utils::now_unix_nanos();
    let rotation = reddb_file::rotate_audit_log(active, ts)?;
    if let Some(err) = rotation.compression_error {
        tracing::warn!(
            target: "reddb::audit",
            error = %err,
            "audit rotation: zstd compress failed; leaving plaintext"
        );
    }
    let keep = archive_retention();
    if keep == 0 {
        return Ok(None);
    }
    match reddb_file::prune_audit_log_archives(active, keep) {
        Ok(pruned) => Ok(pruned),
        Err(err) => {
            tracing::warn!(
                target: "reddb::audit",
                error = %err,
                "audit rotation: pruning old archives failed"
            );
            Ok(None)
        }
    }
}

fn archive_pruned_event(pruned: &reddb_file::AuditArchivePrune) -> AuditEvent {
    let archives: Vec<JsonValue> = pruned
        .removed
        .iter()
        .filter_map(|path| path.file_name()?.to_str())
        .map(|name| JsonValue::String(name.to_string()))
        .collect();
    let mut detail = Map::new();
    detail.insert(
        "removed".to_string(),
        JsonValue::Number(archives.len() as f64),
    );
    detail.insert("archives".to_string(), JsonValue::Array(archives));
    detail.insert(
        "last_removed_hash".to_string(),
        pruned
            .last_removed_hash
            .clone()
            .map_or(JsonValue::Null, JsonValue::String),
    );
    AuditEvent::builder("audit.archive_pruned")
        .principal("system")
        .detail(JsonValue::Object(detail))
        .build()
}

fn archive_retention() -> usize {
    std::env::var("RED_AUDIT_MAX_ARCHIVES")
        .ok()
        .and_then(|value| value.parse::<usize>().ok())
        .unwrap_or(DEFAULT_AUDIT_MAX_ARCHIVES)
}

const DEFAULT_AUDIT_MAX_ARCHIVES: usize = 16;

fn stream_post(url: &str, line: &str) {
    #[cfg(feature = "http-client")]
    {
        let url = url.to_string();
        let line = line.to_string();
        let _ = thread::Builder::new()
            .name("reddb-audit-siem".to_string())
            .spawn(move || {
                let agent: ureq::Agent = ureq::Agent::config_builder()
                    .timeout_connect(Some(Duration::from_secs(2)))
                    .timeout_send_request(Some(Duration::from_secs(3)))
                    .timeout_recv_response(Some(Duration::from_secs(3)))
                    .http_status_as_error(false)
                    .build()
                    .into();
                let _ = agent
                    .post(&url)
                    .header("content-type", "application/x-ndjson")
                    .send(line.as_bytes());
            });
    }
    #[cfg(not(feature = "http-client"))]
    {
        let _ = (url, line);
    }
}

fn format_iso8601(ms_since_epoch: u64) -> String {
    let secs = ms_since_epoch / 1000;
    let ms = ms_since_epoch % 1000;
    let days = secs / 86_400;
    let rem = secs % 86_400;
    let (y, mo, d) = civil_from_days(days as i64);
    let h = rem / 3600;
    let mi = (rem % 3600) / 60;
    let s = rem % 60;
    format!(
        "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}.{:03}Z",
        y, mo, d, h, mi, s, ms
    )
}

fn civil_from_days(z: i64) -> (i64, u32, u32) {
    let z = z + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = (yoe as i64) + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = (if mp < 10 { mp + 3 } else { mp - 9 }) as u32;
    (if m <= 2 { y + 1 } else { y }, m, d)
}

#[cfg(test)]
mod tests {
    use super::*;
    fn temp_data_path(tag: &str) -> PathBuf {
        let mut p = std::env::temp_dir();
        p.push(format!(
            "reddb-audit-{}-{}-{}",
            tag,
            std::process::id(),
            crate::utils::now_unix_nanos()
        ));
        std::fs::create_dir_all(&p).unwrap();
        p.push("data.rdb");
        p
    }
    fn drain(logger: &AuditLogger) {
        assert!(logger.wait_idle(Duration::from_secs(30)));
    }
    #[test]
    fn lazy_writer_starts_only_on_first_event() {
        let data = temp_data_path("lazy-start");
        let logger = AuditLogger::for_data_path(&data);
        assert!(!logger.writer_started.load(Ordering::Acquire));
        assert!(logger.wait_idle(Duration::from_secs(1)));
        assert!(!logger.path().exists());
        logger.record("admin/ping", "op", "instance", "ok", JsonValue::Null);
        assert!(logger.writer_started.load(Ordering::Acquire));
        drain(&logger);
        let body = std::fs::read_to_string(logger.path()).unwrap();
        assert_eq!(body.lines().count(), 1);
        assert!(body.contains("\"action\":\"admin/ping\""));
    }
    #[test]
    fn record_writes_one_line_per_call() {
        let data = temp_data_path("one-line");
        let logger = AuditLogger::for_data_path(&data);
        logger.record(
            "admin/readonly",
            "operator",
            "instance",
            "ok",
            JsonValue::Null,
        );
        drain(&logger);
        let body = std::fs::read_to_string(logger.path()).unwrap();
        let lines: Vec<&str> = body.lines().collect();
        assert_eq!(lines.len(), 1);
        assert!(lines[0].contains("\"action\":\"admin/readonly\""));
        assert!(lines[0].contains("\"outcome\":\"success\""));
    }
    #[test]
    fn record_appends_across_calls() {
        let data = temp_data_path("append");
        let logger = AuditLogger::for_data_path(&data);
        logger.record("admin/drain", "op", "instance", "ok", JsonValue::Null);
        logger.record("admin/shutdown", "op", "instance", "ok", JsonValue::Null);
        drain(&logger);
        let lines = std::fs::read_to_string(logger.path()).unwrap();
        assert_eq!(lines.lines().count(), 2);
    }
    #[test]
    fn record_event_emits_full_schema() {
        let data = temp_data_path("schema");
        let logger = AuditLogger::for_data_path(&data);
        let mut detail = Map::new();
        detail.insert("ms".to_string(), JsonValue::Number(412.0));
        let ev = AuditEvent::builder("admin/shutdown")
            .principal("alice@acme")
            .source(AuditAuthSource::Session)
            .tenant("acme")
            .resource("instance")
            .outcome(Outcome::Success)
            .detail(JsonValue::Object(detail))
            .remote_addr("203.0.113.5")
            .correlation_id("req-42")
            .build();
        logger.record_event(ev);
        drain(&logger);
        let body = std::fs::read_to_string(logger.path()).unwrap();
        assert!(body.contains("\"action\":\"admin/shutdown\""));
        assert!(body.contains("\"principal\":\"alice@acme\""));
        assert!(body.contains("\"tenant\":\"acme\""));
        assert!(body.contains("\"source\":\"session\""));
        assert!(body.contains("\"correlation_id\":\"req-42\""));
        assert!(body.contains("\"remote_addr\":\"203.0.113.5\""));
        assert!(body.contains("\"event_id\":\""));
        assert!(body.contains("\"prev_hash\":") || body.lines().count() == 1);
    }
    #[test]
    fn hash_chain_links_every_event() {
        let data = temp_data_path("chain");
        let logger = AuditLogger::for_data_path(&data);
        for i in 0..5 {
            logger.record_event(
                AuditEvent::builder(format!("test/event/{i}"))
                    .principal("tester")
                    .build(),
            );
        }
        drain(&logger);
        let body = std::fs::read_to_string(logger.path()).unwrap();
        let lines: Vec<&str> = body.lines().collect();
        assert_eq!(lines.len(), 5);
        let mut prev: Option<String> = None;
        for (idx, line) in lines.iter().enumerate() {
            let parsed: JsonValue = crate::json::from_str(line).unwrap();
            let stored_prev = parsed
                .get("prev_hash")
                .and_then(|v| v.as_str())
                .map(|s| s.to_string());
            assert_eq!(stored_prev, prev);
            prev = Some(crate::utils::to_hex(&sha256::sha256(line.as_bytes())));
        }
    }
    #[test]
    fn legacy_record_back_compat_maps_outcomes() {
        let data = temp_data_path("legacy");
        let logger = AuditLogger::for_data_path(&data);
        logger.record(
            "admin/restore",
            "operator",
            "instance",
            "err: disk full",
            JsonValue::Null,
        );
        drain(&logger);
        let body = std::fs::read_to_string(logger.path()).unwrap();
        assert!(body.contains("\"outcome\":\"error\""));
        assert!(body.contains("\"result_text\":\"err: disk full\""));
    }
    #[test]
    fn iso8601_formats_known_epoch() {
        assert_eq!(
            format_iso8601(1_709_210_096_789),
            "2024-02-29T12:34:56.789Z"
        );
    }
    #[test]
    fn rotation_at_threshold() {
        let data = temp_data_path("rotate");
        let parent = data.parent().unwrap().to_path_buf();
        let logger = AuditLogger::with_max_bytes(parent.join(".audit.log"), 1024);
        for i in 0..30 {
            logger.record_event(
                AuditEvent::builder(format!("test/rotate/{i}"))
                    .principal("rotator")
                    .detail(JsonValue::String(
                        "lorem ipsum dolor sit amet consectetur padding padding padding"
                            .to_string(),
                    ))
                    .build(),
            );
        }
        drain(&logger);
        let parent = logger.path().parent().unwrap();
        let rotated: Vec<_> = std::fs::read_dir(parent)
            .unwrap()
            .filter_map(|e| e.ok())
            .filter(|e| {
                e.file_name()
                    .to_str()
                    .map(|n| n.starts_with(".audit.log.") && n.ends_with(".zst"))
                    .unwrap_or(false)
            })
            .collect();
        assert!(!rotated.is_empty());
    }
    #[test]
    fn retention_prunes_old_archives_and_records_the_anchor() {
        let directory = tempfile::tempdir().expect("");
        let logger = AuditLogger::with_max_bytes(directory.path().join("audit.log"), 256);
        for i in 0..200 {
            logger.record_event(
                AuditEvent::builder(format!("test/retention/{i}"))
                    .principal("rotator")
                    .build(),
            );
        }
        drain(&logger);
        let mut archives = Vec::new();
        let mut text = std::fs::read_to_string(logger.path()).unwrap();
        for entry in std::fs::read_dir(directory.path()).unwrap() {
            let path = entry.unwrap().path();
            if path.extension().is_some_and(|ext| ext == "zst") {
                let bytes = std::fs::read(&path).unwrap();
                text.push_str(&String::from_utf8(zstd::decode_all(&bytes[..]).unwrap()).unwrap());
                archives.push(path);
            }
        }
        assert!(archives.len() <= DEFAULT_AUDIT_MAX_ARCHIVES);
        let pruned = text
            .lines()
            .filter_map(|line| crate::serde_json::from_str::<crate::serde_json::Value>(line).ok())
            .find(|event| {
                event.get("action").and_then(|v| v.as_str()) == Some("audit.archive_pruned")
            })
            .expect("");
        let anchor = pruned
            .get("detail")
            .and_then(|detail| detail.get("last_removed_hash"))
            .and_then(|hash| hash.as_str())
            .expect("");
        assert_eq!(anchor.len(), 64);
    }
    #[test]
    fn parse_line_round_trips() {
        let ev = AuditEvent::builder("auth/login.ok")
            .principal("alice")
            .source(AuditAuthSource::Password)
            .tenant("acme")
            .outcome(Outcome::Success)
            .build();
        let line = ev.to_json_line(None);
        let parsed = AuditEvent::parse_line(&line).expect("");
        assert_eq!(parsed.action, "auth/login.ok");
        assert_eq!(parsed.principal.as_deref(), Some("alice"));
        assert_eq!(parsed.tenant.as_deref(), Some("acme"));
        assert_eq!(parsed.outcome, Outcome::Success);
        assert_eq!(parsed.source, AuditAuthSource::Password);
    }
    #[test]
    fn event_id_is_lexicographically_sortable_by_time() {
        let a = new_event_id();
        std::thread::sleep(Duration::from_millis(2));
        let b = new_event_id();
        assert!(a < b);
    }
    #[test]
    fn audit_field_escaper_typed_string() {
        let f = AuditFieldEscaper::field("collection", "users");
        assert_eq!(f.name(), "collection");
        match f.value() {
            AuditValue::String(s) => assert_eq!(s, "users"),
            other => panic!("{:?}", other),
        }
    }
    #[test]
    fn audit_field_escaper_bytes_emit_base64() {
        let bytes = vec![0xDEu8, 0xAD, 0xBE, 0xEF];
        let f = AuditFieldEscaper::field("blob", bytes);
        let ev = AuditEvent::builder("test/bytes").field(f).build();
        let line = ev.to_json_line(None);
        assert!(line.contains("\"blob\":\"3q2+7w==\""));
    }
    #[test]
    fn audit_field_escaper_number_bool_null() {
        let ev = AuditEvent::builder("test/types")
            .field(AuditFieldEscaper::field("count", 42i64))
            .field(AuditFieldEscaper::field("ok", true))
            .field(AuditFieldEscaper::field("missing", AuditValue::Null))
            .build();
        let line = ev.to_json_line(None);
        assert!(line.contains("\"count\":42"));
        assert!(line.contains("\"ok\":true"));
        assert!(line.contains("\"missing\":null"));
    }
    #[test]
    fn audit_field_escaper_adversarial_corpus_preserves_structure() {
        let cases: &[(&str, &str)] = &[
            ("crlf", "line1\r\nline2"),
            ("nul", "before\0after"),
            ("quote", "she said \"hi\""),
            ("semicolon", "a;b;c"),
            ("json_in_json", r#"{"injected":"yes"}"#),
            ("low_ctrl", "\x01\x02\x03\x07\x1f"),
            ("backslash", "C:\\path\\file"),
            ("mixed", "name=\"x\"\n\\path\t\x01end"),
            ("empty", ""),
        ];
        let mut survivors = 0usize;
        for (label, payload) in cases {
            let f = AuditFieldEscaper::field("user_input", *payload);
            let ev = AuditEvent::builder(format!("test/adv/{label}"))
                .principal("attacker")
                .field(f)
                .build();
            let line = ev.to_json_line(None);
            assert!(!line.contains('\n'));
            let parsed: JsonValue =
                crate::json::from_str(&line).unwrap_or_else(|err| panic!("{label} {err} {line:?}"));
            let detail = parsed.get("detail").expect("");
            let recovered = detail.get("user_input").and_then(|v| v.as_str()).unwrap();
            assert_eq!(recovered, *payload);
            survivors += 1;
        }
        assert_eq!(survivors, cases.len());
    }
    #[test]
    fn audit_emission_emits_one_line_per_call_through_guard() {
        let data = temp_data_path("guard-emission");
        let logger = AuditLogger::for_data_path(&data);
        let attacker = "users\";DROP\r\n{\"x\":1}\0";
        logger.record_event(
            AuditEvent::builder("admin/scan")
                .principal("evil")
                .field(AuditFieldEscaper::field("collection", attacker))
                .build(),
        );
        drain(&logger);
        let body = std::fs::read_to_string(logger.path()).unwrap();
        let lines: Vec<&str> = body.lines().collect();
        assert_eq!(lines.len(), 1);
        let parsed: JsonValue = crate::json::from_str(lines[0]).unwrap();
        let recovered = parsed
            .get("detail")
            .and_then(|d| d.get("collection"))
            .and_then(|v| v.as_str())
            .unwrap();
        assert_eq!(recovered, attacker);
    }
    #[test]
    fn audit_field_escaper_chains_via_builder_fields() {
        let ev = AuditEvent::builder("test/multi")
            .fields([
                AuditFieldEscaper::field("a", "x"),
                AuditFieldEscaper::field("b", 7i64),
                AuditFieldEscaper::field("c", true),
            ])
            .build();
        let line = ev.to_json_line(None);
        let parsed: JsonValue = crate::json::from_str(&line).unwrap();
        let d = parsed.get("detail").unwrap();
        assert_eq!(d.get("a").and_then(|v| v.as_str()), Some("x"));
        assert_eq!(d.get("b").and_then(|v| v.as_i64()), Some(7));
        assert_eq!(d.get("c").and_then(|v| v.as_bool()), Some(true));
    }
    proptest::proptest! {
        #[test]
        fn prop_audit_field_round_trips_arbitrary_strings(
            payload in proptest::string::string_regex("[\\x00-\\x7f]{0,128}").unwrap()
        ) {
            let f = AuditFieldEscaper::field("p", payload.as_str());
            let ev = AuditEvent::builder("prop/test").field(f).build();
            let line = ev.to_json_line(None);
            proptest::prop_assert!(!line.contains('\n'));
            let parsed: JsonValue = crate::json::from_str(&line)
                .expect("");
            let recovered = parsed
                .get("detail")
                .and_then(|d| d.get("p"))
                .and_then(|v| v.as_str())
                .unwrap();
            proptest::prop_assert_eq!(recovered, payload.as_str());
        }
        #[test]
        fn prop_audit_field_bytes_base64_round_trip(
            bytes in proptest::collection::vec(proptest::bits::u8::ANY, 0..64)
        ) {
            let f = AuditFieldEscaper::field("b", bytes.clone());
            let ev = AuditEvent::builder("prop/bytes").field(f).build();
            let line = ev.to_json_line(None);
            proptest::prop_assert!(!line.contains('\n'));
            let parsed: JsonValue = crate::json::from_str(&line).unwrap();
            let recovered_b64 = parsed
                .get("detail")
                .and_then(|d| d.get("b"))
                .and_then(|v| v.as_str())
                .unwrap()
                .to_string();
            proptest::prop_assert_eq!(recovered_b64, base64_encode(&bytes));
        }
    }
}
