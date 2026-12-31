use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use super::disk_space_monitor::CRITICAL_PCT_KEY;
use crate::serde_json::Value as JsonValue;
use crate::storage::UnifiedStore;

const POLL_INTERVAL: Duration = Duration::from_secs(5);

const HOT_RELOAD_WHITELIST: &[&str] = &[CRITICAL_PCT_KEY];

const STORED_FOR_NEXT_START: &[&str] = &[
    "logging.level",
    "logging.format",
    "logging.keep_days",
    "logging.dir",
    "logging.file_prefix",
];

pub(super) fn environment_variable(key: &str) -> Option<&'static str> {
    match key {
        "slow_query.threshold_ms" | "slow_query_threshold_ms" => {
            Some("RED_SLOW_QUERY_THRESHOLD_MS")
        }
        "slow_query.sample_pct" | "slow_query_sample_pct" => Some("RED_SLOW_QUERY_SAMPLE_PCT"),
        _ => None,
    }
}

#[derive(Clone)]
pub struct ConfigWatcher {
    path: PathBuf,
    initial_mtime: Option<std::time::SystemTime>,
    store_provider: Arc<dyn Fn() -> Arc<UnifiedStore> + Send + Sync>,
    stopped: Arc<parking_lot::Mutex<bool>>,
}

impl ConfigWatcher {
    pub fn new(path: impl Into<PathBuf>, store: Arc<UnifiedStore>) -> Self {
        Self::with_store_provider(path, move || Arc::clone(&store))
    }
    pub fn with_store_provider<F>(path: impl Into<PathBuf>, provider: F) -> Self
    where
        F: Fn() -> Arc<UnifiedStore> + Send + Sync + 'static,
    {
        let path = path.into();
        Self {
            initial_mtime: path.metadata().and_then(|m| m.modified()).ok(),
            path,
            store_provider: Arc::new(provider),
            stopped: Arc::default(),
        }
    }
    #[cfg(all(feature = "server", not(target_family = "wasm")))]
    pub(crate) fn stop_handle(&self) -> impl FnOnce() + Send + 'static {
        let stopped = Arc::clone(&self.stopped);
        move || *stopped.lock() = true
    }
    #[cfg(all(feature = "server", not(target_family = "wasm")))]
    pub fn spawn(self) -> std::thread::JoinHandle<()> {
        std::thread::Builder::new()
            .name("reddb-config-watcher".into())
            .spawn(move || {
                tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .expect("config watcher runtime")
                    .block_on(self.run());
            })
            .expect("config watcher thread spawn")
    }
    #[cfg(all(feature = "server", not(target_family = "wasm")))]
    pub(crate) async fn run(self) {
        #[cfg(target_os = "linux")]
        self.run_inotify().await;
        self.run_poll(POLL_INTERVAL).await;
    }
    #[cfg(all(feature = "server", target_os = "linux"))]
    async fn run_inotify(&self) {
        use std::io::Read;
        let Some(file_name) = self.path.file_name() else {
            return;
        };
        let config = self.clone();
        let Ok(Some(watcher)) = tokio::task::spawn_blocking(move || {
            let watcher = open_inotify(&config.path)?;
            config.reload_if_changed(config.initial_mtime);
            Some(watcher)
        })
        .await
        else {
            return;
        };
        let mut buf = vec![0u8; 4096];
        while let Ok(n @ 1..) = watcher
            .async_io(tokio::io::Interest::READABLE, |mut file| {
                file.read(&mut buf)
            })
            .await
        {
            if contains_file(&buf[..n], file_name) {
                let watcher = self.clone();
                if let Err(error) = tokio::task::spawn_blocking(move || watcher.reload()).await {
                    tracing::warn!(%error, "config watcher reload failed");
                }
            }
        }
    }
    async fn run_poll(&self, interval: Duration) {
        let mut last_mtime = self.initial_mtime;
        loop {
            tokio::time::sleep(interval).await;
            let watcher = self.clone();
            match tokio::task::spawn_blocking(move || watcher.reload_if_changed(last_mtime)).await {
                Ok(mtime) => last_mtime = mtime,
                Err(error) => tracing::warn!(%error, "config watcher poll failed"),
            }
        }
    }
    fn reload_if_changed(
        &self,
        previous: Option<std::time::SystemTime>,
    ) -> Option<std::time::SystemTime> {
        let modified = self.path.metadata().and_then(|m| m.modified()).ok();
        if modified.is_some() && modified != previous {
            self.reload();
        }
        modified
    }
    fn reload(&self) {
        let stopped = self.stopped.lock();
        if !*stopped {
            apply_hot_reload(&self.path, &(self.store_provider)());
        }
    }
}

#[cfg(all(feature = "server", target_os = "linux"))]
fn open_inotify(path: &std::path::Path) -> Option<tokio::io::unix::AsyncFd<std::fs::File>> {
    use std::ffi::CString;
    use std::os::fd::FromRawFd;
    use std::os::unix::ffi::OsStrExt;
    let dir = path
        .parent()
        .filter(|d| !d.as_os_str().is_empty())
        .unwrap_or(std::path::Path::new("."));
    let dir_cstr = CString::new(dir.as_os_str().as_bytes()).ok()?;
    let fd = unsafe { libc::inotify_init1(libc::O_CLOEXEC | libc::O_NONBLOCK) };
    if fd < 0 {
        return None;
    }
    let file = unsafe { std::fs::File::from_raw_fd(fd) };
    let mask = libc::IN_CLOSE_WRITE | libc::IN_MOVED_TO;
    let wd = unsafe { libc::inotify_add_watch(fd, dir_cstr.as_ptr(), mask) };
    if wd < 0 {
        return None;
    }
    // SAFETY: The nonblocking descriptor is owned exclusively by file for the registration's lifetime.
    unsafe { tokio::io::unix::AsyncFd::register(file) }.ok()
}

#[cfg(all(feature = "server", target_os = "linux"))]
fn contains_file(mut events: &[u8], file_name: &std::ffi::OsStr) -> bool {
    use std::os::unix::ffi::OsStrExt;
    while events.len() >= 16 {
        let len = u32::from_ne_bytes([events[12], events[13], events[14], events[15]]) as usize;
        events = &events[16..];
        if len > events.len() {
            break;
        }
        let (name, rest) = events.split_at(len);
        if name.split(|&b| b == 0).next() == Some(file_name.as_bytes()) {
            return true;
        }
        events = rest;
    }
    false
}

fn apply_hot_reload(path: &std::path::Path, store: &UnifiedStore) -> Vec<String> {
    let mut options = std::fs::OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NONBLOCK);
    }
    let raw = match options.open(path).and_then(std::io::read_to_string) {
        Ok(s) => s,
        Err(err) => {
            tracing::warn!(path = %path.display(), error = %err, "config watcher: read failed");
            return Vec::new();
        }
    };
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
        reddb_types::Value::Text(text) => text.to_string(),
        other => format!("{other}"),
    }
}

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

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn polling_waits_for_a_change_and_reloads_off_the_async_worker() {
        assert_eq!(POLL_INTERVAL, Duration::from_secs(5));
        let runtime = crate::RedDBRuntime::mem();
        let folder = tempfile::tempdir().expect("config directory");
        let path = folder.path().join("config.json");
        std::fs::write(&path, r#"{"disk_space":{"critical_pct":47}}"#).expect("initial config");
        let store = runtime.db().store();
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let watcher = ConfigWatcher::with_store_provider(&path, move || {
            let _ = tx.send(std::thread::current().id());
            Arc::clone(&store)
        });
        let interval = Duration::from_millis(20);
        let start = tokio::time::Instant::now();
        let task = tokio::spawn(async move { watcher.run_poll(interval).await });
        std::fs::OpenOptions::new()
            .write(true)
            .open(&path)
            .expect("open config")
            .set_modified(std::time::SystemTime::now() + Duration::from_secs(5))
            .expect("change timestamp before first poll");
        tokio::time::timeout(Duration::from_secs(5), async {
            while runtime.config_u64(CRITICAL_PCT_KEY, 90) != 47 {
                tokio::time::sleep(interval).await;
            }
        })
        .await
        .expect("config change detected");
        let worker = rx.try_recv().expect("reload worker");
        assert!(start.elapsed() >= interval);
        assert_ne!(worker, std::thread::current().id());
        task.abort();
        assert!(task.await.expect_err("cancel poll").is_cancelled());
    }
    #[cfg(all(feature = "server", target_os = "linux"))]
    #[tokio::test]
    async fn inotify_reloads_closed_and_replaced_files_and_stops_on_shutdown() {
        let runtime = crate::RedDBRuntime::mem();
        let folder = tempfile::tempdir().expect("config directory");
        let path = folder.path().join("config.json");
        let watcher = ConfigWatcher::new(&path, runtime.db().store());
        runtime.register_shutdown_hook(watcher.stop_handle());
        let task = tokio::spawn(watcher.clone().run());
        for threshold in [41, 42] {
            let json = format!(r#"{{"disk_space":{{"critical_pct":{threshold}}}}}"#);
            if threshold == 41 {
                std::fs::write(&path, &json).expect("close config");
            } else {
                let pending = path.with_extension("tmp");
                std::fs::write(&pending, &json).expect("stage config");
                std::fs::rename(&pending, &path).expect("replace config");
            }
            tokio::time::timeout(Duration::from_secs(4), async {
                while runtime.config_u64(CRITICAL_PCT_KEY, 90) != threshold {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("inotify should beat the polling interval");
        }
        let stopping = runtime.clone();
        tokio::task::spawn_blocking(move || stopping.graceful_shutdown(false))
            .await
            .expect("shutdown worker")
            .expect("graceful shutdown");
        std::fs::write(&path, r#"{"disk_space":{"critical_pct":43}}"#)
            .expect("edit after shutdown");
        watcher.reload();
        task.abort();
        assert!(task.await.expect_err("cancel watcher").is_cancelled());
        assert_eq!(runtime.config_u64(CRITICAL_PCT_KEY, 90), 42);
    }
    #[test]
    fn every_listed_setting_has_a_reader() {
        let runtime = crate::RedDBRuntime::mem();
        let folder = tempfile::tempdir().expect("");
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
        .expect("");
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
                other => panic!("{other}"),
            };
            assert!(new_value_is_read);
        }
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
        let raw = r#"{"n":42,"b":true}"#;
        let v: JsonValue = crate::serde_json::from_str(raw).unwrap();
        if let JsonValue::Object(map) = v {
            assert_eq!(json_to_str(map.get("n").unwrap()), "42");
            assert_eq!(json_to_str(map.get("b").unwrap()), "true");
        } else {
            panic!();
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
