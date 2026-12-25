//! Hot-reload watcher for the server config file.
//!
//! Watches the config file (default `/etc/reddb/config.json`, override
//! via `REDDB_CONFIG_FILE`) for changes and applies hot-reloadable keys
//! to `red.config` without a server restart.
//!
//! **Hot-reloadable:** `disk_space.critical_pct`.
//!
//! **Restart-required:** everything else. Detected changes to non-hot-reloadable
//! fields emit `OperatorEvent::ConfigChangeRequiresRestart` and don't change the
//! running server. Changes to `logging.*` are stored for the next start.
//! Hot-reloadable fields in the same reload ARE applied.
//!
//! Atomicity: if JSON parse fails, nothing is applied (parse-then-apply).
//!
//! Linux: inotify on the parent directory catches atomic rename-swaps
//! (vim's default save pattern: write temp → `rename(2)` → `IN_MOVED_TO`).
//! Non-Linux: falls back to a 5-second poll loop.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use super::disk_space_monitor::CRITICAL_PCT_KEY;
use crate::serde_json::Value as JsonValue;
use crate::storage::UnifiedStore;

const POLL_INTERVAL: Duration = Duration::from_secs(5);

/// Fields updatable in a live process without restart. Only names that the
/// running server reads again belong here.
const HOT_RELOAD_WHITELIST: &[&str] = &[CRITICAL_PCT_KEY];

/// Fields read once at start. A change is stored right away, because at start
/// the file only fills in names that `red.config` doesn't have yet.
const STORED_FOR_NEXT_START: &[&str] = &[
    "logging.level",
    "logging.format",
    "logging.keep_days",
    "logging.dir",
    "logging.file_prefix",
];

/// The variable to use for a setting that is only read from the environment.
pub(super) fn environment_variable(key: &str) -> Option<&'static str> {
    match key {
        "slow_query.threshold_ms" | "slow_query_threshold_ms" => {
            Some("RED_SLOW_QUERY_THRESHOLD_MS")
        }
        "slow_query.sample_pct" | "slow_query_sample_pct" => Some("RED_SLOW_QUERY_SAMPLE_PCT"),
        _ => None,
    }
}

/// Background watcher that hot-reloads the server config file on change.
pub struct ConfigWatcher {
    path: PathBuf,
    store_provider: Arc<dyn Fn() -> Arc<UnifiedStore> + Send + Sync>,
}

impl ConfigWatcher {
    pub fn new(path: impl Into<PathBuf>, store: Arc<UnifiedStore>) -> Self {
        Self::with_store_provider(path, move || Arc::clone(&store))
    }

    /// Build a watcher that fetches the active store dynamically on each reload
    /// so it never pins a pre-swap `UnifiedStore` across online rebootstrap.
    pub fn with_store_provider<F>(path: impl Into<PathBuf>, provider: F) -> Self
    where
        F: Fn() -> Arc<UnifiedStore> + Send + Sync + 'static,
    {
        Self {
            path: path.into(),
            store_provider: Arc::new(provider),
        }
    }

    /// Spawn the watcher as a detached background thread (lives until
    /// process exit — no cancellation handle needed).
    pub fn spawn(self) -> std::thread::JoinHandle<()> {
        std::thread::Builder::new()
            .name("reddb-config-watcher".into())
            .spawn(move || run(self.path, self.store_provider))
            .expect("config watcher thread spawn")
    }
}

fn run(path: PathBuf, store_provider: Arc<dyn Fn() -> Arc<UnifiedStore> + Send + Sync>) {
    #[cfg(target_os = "linux")]
    {
        if run_inotify(&path, &*store_provider) {
            return;
        }
        // inotify_init1 or inotify_add_watch failed — fall through to poll.
    }
    run_poll(&path, &*store_provider);
}

// ---------------------------------------------------------------------------
// Linux: inotify path (catches atomic rename-swaps)
// ---------------------------------------------------------------------------

#[cfg(target_os = "linux")]
fn run_inotify(
    path: &std::path::Path,
    store_provider: &(dyn Fn() -> Arc<UnifiedStore> + Send + Sync),
) -> bool {
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt;

    let fd = unsafe { libc::inotify_init1(libc::O_CLOEXEC) };
    if fd < 0 {
        return false;
    }

    let dir = path
        .parent()
        .filter(|d| !d.as_os_str().is_empty())
        .map(|d| d.to_path_buf())
        .unwrap_or_else(|| PathBuf::from("."));

    let file_name = match path.file_name() {
        Some(n) => n.to_os_string(),
        None => {
            unsafe { libc::close(fd) };
            return false;
        }
    };

    let dir_cstr = match CString::new(dir.as_os_str().as_bytes()) {
        Ok(s) => s,
        Err(_) => {
            unsafe { libc::close(fd) };
            return false;
        }
    };

    // Watch for both direct writes and atomic renames (vim).
    let mask = libc::IN_CLOSE_WRITE | libc::IN_MOVED_TO;
    let wd = unsafe { libc::inotify_add_watch(fd, dir_cstr.as_ptr(), mask) };
    if wd < 0 {
        unsafe { libc::close(fd) };
        return false;
    }

    // Blocking read loop — owns the fd until process exit or read error.
    let mut buf = vec![0u8; 4096];
    loop {
        let n = unsafe { libc::read(fd, buf.as_mut_ptr() as *mut libc::c_void, buf.len()) };
        if n <= 0 {
            break;
        }
        let mut offset = 0usize;
        let n = n as usize;
        while offset + 16 <= n {
            // inotify_event layout: wd(4) mask(4) cookie(4) len(4) name(len)
            let len = u32::from_ne_bytes([
                buf[offset + 12],
                buf[offset + 13],
                buf[offset + 14],
                buf[offset + 15],
            ]) as usize;
            let name_end = offset + 16 + len;
            if name_end > n {
                break;
            }
            if len > 0 {
                let name_bytes = &buf[offset + 16..name_end];
                let nul = name_bytes
                    .iter()
                    .position(|&b| b == 0)
                    .unwrap_or(name_bytes.len());
                let name = std::ffi::OsStr::from_bytes(&name_bytes[..nul]);
                if name == file_name.as_os_str() {
                    let store = store_provider();
                    apply_hot_reload(path, &store);
                }
            }
            offset = name_end;
        }
    }

    unsafe { libc::close(fd) };
    true
}

// ---------------------------------------------------------------------------
// Polling fallback (non-Linux or when inotify is unavailable)
// ---------------------------------------------------------------------------

fn run_poll(
    path: &std::path::Path,
    store_provider: &(dyn Fn() -> Arc<UnifiedStore> + Send + Sync),
) {
    let mut last_mtime: Option<std::time::SystemTime> = None;
    loop {
        std::thread::sleep(POLL_INTERVAL);
        let mtime = path.metadata().ok().and_then(|m| m.modified().ok());
        if mtime.is_some() && mtime != last_mtime {
            if last_mtime.is_some() {
                // Only reload on actual changes, not the first observation.
                let store = store_provider();
                apply_hot_reload(path, &store);
            }
            last_mtime = mtime;
        }
    }
}

// ---------------------------------------------------------------------------
// Hot-reload logic
// ---------------------------------------------------------------------------

/// Returns the changed fields that need a restart.
fn apply_hot_reload(path: &std::path::Path, store: &UnifiedStore) -> Vec<String> {
    let raw = match std::fs::read_to_string(path) {
        Ok(s) => s,
        Err(err) => {
            tracing::warn!(path = %path.display(), error = %err, "config watcher: read failed");
            return Vec::new();
        }
    };

    // Parse-then-apply: if parse fails, nothing is applied.
    let parsed: JsonValue = match crate::serde_json::from_str(&raw) {
        Ok(v) => v,
        Err(err) => {
            tracing::warn!(
                path = %path.display(),
                error = %err,
                "config watcher: JSON parse failed — not applying"
            );
            return Vec::new();
        }
    };
    let JsonValue::Object(_) = &parsed else {
        tracing::warn!(
            path = %path.display(),
            "config watcher: root must be JSON object — not applying"
        );
        return Vec::new();
    };

    let mut flat: Vec<(String, JsonValue)> = Vec::new();
    flatten_json("", &parsed, &mut flat);

    let changed_by = format!("config_watcher::{}", path.display());
    let mut non_hot: Vec<String> = Vec::new();

    for (key, new_json) in flat {
        if let Some(variable) = environment_variable(&key) {
            tracing::warn!("{key} has no effect in the config file; set {variable} and restart");
            continue;
        }
        let new_str = json_to_str(&new_json);
        let old_str = store
            .get_config(&key)
            .as_ref()
            .map(schema_value_to_str)
            .unwrap_or_default();
        if old_str == new_str {
            continue;
        }
        let hot = HOT_RELOAD_WHITELIST.contains(&key.as_str());
        if hot || STORED_FOR_NEXT_START.contains(&key.as_str()) {
            if let Err(error) = store.try_set_config_tree(&key, &new_json) {
                tracing::warn!(%key, %error, "config watcher: cannot store the new value");
                continue;
            }
        }
        if hot {
            crate::telemetry::operator_event::OperatorEvent::ConfigChanged {
                key,
                old_value: old_str,
                new_value: new_str,
                changed_by: changed_by.clone(),
            }
            .emit_global();
        } else {
            non_hot.push(key);
        }
    }

    if !non_hot.is_empty() {
        crate::telemetry::operator_event::OperatorEvent::ConfigChangeRequiresRestart {
            fields_changed: non_hot.join(", "),
        }
        .emit_global();
    }
    non_hot
}

pub(super) fn json_to_str(v: &JsonValue) -> String {
    match v {
        JsonValue::String(s) => s.clone(),
        other => other.to_string(),
    }
}

pub(super) fn schema_value_to_str(v: &reddb_types::Value) -> String {
    match v {
        // Displayed in quotes, so it would never be the text of the file.
        reddb_types::Value::Text(text) => text.to_string(),
        other => format!("{other}"),
    }
}

/// Flatten a JSON object to dotted key-value pairs (mirrors `config_overlay`).
fn flatten_json(prefix: &str, value: &JsonValue, out: &mut Vec<(String, JsonValue)>) {
    match value {
        JsonValue::Object(map) => {
            for (k, v) in map {
                let key = if prefix.is_empty() {
                    k.clone()
                } else {
                    format!("{prefix}.{k}")
                };
                flatten_json(&key, v, out);
            }
        }
        _ if !prefix.is_empty() => out.push((prefix.to_string(), value.clone())),
        _ => {}
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_listed_setting_has_a_reader() {
        let runtime = crate::RedDBRuntime::in_memory().expect("runtime");
        let folder = tempfile::tempdir().expect("folder");
        let file = folder.path().join("config.json");
        std::fs::write(
            &file,
            r#"{
                "disk_space": {"critical_pct": 42},
                "logging": {
                    "level": "debug", "format": "json", "keep_days": 3,
                    "dir": "/logs", "file_prefix": "other.log"
                },
                "slow_query": {"threshold_ms": 5, "sample_pct": 50}
            }"#,
        )
        .expect("config file");

        let mut restart = apply_hot_reload(&file, &runtime.db().store());

        let logging = crate::service_cli::merge_telemetry_with_config(
            crate::telemetry::TelemetryConfig::default(),
            &runtime,
        );
        for name in HOT_RELOAD_WHITELIST.iter().chain(STORED_FOR_NEXT_START) {
            let new_value_is_read = match *name {
                CRITICAL_PCT_KEY => runtime.config_u64(CRITICAL_PCT_KEY, 90) == 42,
                "logging.level" => logging.level_filter == "debug",
                "logging.format" => logging.format == crate::telemetry::LogFormat::Json,
                "logging.keep_days" => logging.rotation_keep_days == 3,
                "logging.dir" => logging.log_dir.as_deref() == Some(std::path::Path::new("/logs")),
                "logging.file_prefix" => logging.file_prefix == "other.log",
                other => panic!("nothing reads {other}"),
            };
            assert!(new_value_is_read, "{name}");
        }

        // What the running server doesn't read again is reported as such.
        let mut expected = STORED_FOR_NEXT_START.to_vec();
        expected.sort_unstable();
        restart.sort_unstable();
        assert_eq!(restart, expected);
    }

    #[test]
    fn flatten_json_produces_dotted_keys() {
        let raw =
            r#"{"logging":{"level":"info","format":"json"},"slow_query":{"threshold_ms":500}}"#;
        let json: JsonValue = crate::serde_json::from_str(raw).unwrap();
        let mut flat = Vec::new();
        flatten_json("", &json, &mut flat);
        let keys: Vec<&str> = flat.iter().map(|(k, _)| k.as_str()).collect();
        assert!(keys.contains(&"logging.level"));
        assert!(keys.contains(&"logging.format"));
        assert!(keys.contains(&"slow_query.threshold_ms"));
    }

    #[test]
    fn flatten_json_nested_object() {
        let raw = r#"{"a":{"b":1}}"#;
        let json: JsonValue = crate::serde_json::from_str(raw).unwrap();
        let mut out = Vec::new();
        flatten_json("", &json, &mut out);
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].0, "a.b");
    }

    #[test]
    fn json_to_str_unquotes_strings() {
        assert_eq!(json_to_str(&JsonValue::String("info".into())), "info");
        // Numbers and bools render without quotes
        let raw = r#"{"n":42,"b":true}"#;
        let v: JsonValue = crate::serde_json::from_str(raw).unwrap();
        if let JsonValue::Object(map) = v {
            assert_eq!(json_to_str(map.get("n").unwrap()), "42");
            assert_eq!(json_to_str(map.get("b").unwrap()), "true");
        } else {
            panic!("expected object");
        }
    }

    #[test]
    fn schema_value_to_str_matches_the_text_of_the_file() {
        use reddb_types::Value;
        assert_eq!(schema_value_to_str(&Value::text("info")), "info");
        assert_eq!(schema_value_to_str(&Value::Integer(-1)), "-1");
        assert_eq!(schema_value_to_str(&Value::UnsignedInteger(42)), "42");
        assert_eq!(schema_value_to_str(&Value::Boolean(true)), "true");
    }
}
