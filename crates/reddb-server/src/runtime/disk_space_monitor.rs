use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::telemetry::operator_event::OperatorEvent;

const DEBOUNCE: Duration = Duration::from_secs(30);

const POLL_INTERVAL: Duration = Duration::from_secs(30);

pub const CRITICAL_PCT_KEY: &str = "disk_space.critical_pct";
pub const DEFAULT_CRITICAL_PCT: u64 = 90;

type CriticalPct = dyn Fn() -> u64 + Send + Sync;

pub struct DiskSpaceMonitor {
    path: PathBuf,
    critical_pct: Box<CriticalPct>,
}

fn threshold(critical_pct: &CriticalPct) -> u8 {
    critical_pct().clamp(1, 99) as u8
}

impl DiskSpaceMonitor {
    pub fn new(
        path: impl Into<PathBuf>,
        critical_pct: impl Fn() -> u64 + Send + Sync + 'static,
    ) -> Self {
        Self {
            path: path.into(),
            critical_pct: Box::new(critical_pct),
        }
    }
    pub fn spawn(self) {
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(self.run());
            return;
        }
        std::thread::Builder::new()
            .name("reddb-disk-space-monitor".into())
            .spawn(move || {
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .expect("disk space monitor runtime");
                runtime.block_on(self.run());
            })
            .expect("disk space monitor thread spawn");
    }
    pub(crate) async fn run(self) {
        let monitor = Arc::new(self);
        let mut last_emit = None;
        #[cfg(all(feature = "server", target_os = "linux"))]
        monitor.run_fanotify(&mut last_emit).await;
        let mut interval = tokio::time::interval(POLL_INTERVAL);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            interval.tick().await;
            monitor.check_space(&mut last_emit).await;
        }
    }
    async fn check_space(self: &Arc<Self>, last_emit: &mut Option<Instant>) {
        let monitor = Arc::clone(self);
        let mut last = *last_emit;
        match tokio::task::spawn_blocking(move || {
            check(&monitor.path, threshold(&*monitor.critical_pct), &mut last);
            last
        })
        .await
        {
            Ok(last) => *last_emit = last,
            Err(error) => tracing::warn!(%error, "disk space check failed"),
        }
    }
}

fn check(path: &Path, critical_pct: u8, last_emit: &mut Option<Instant>) -> bool {
    let (free, total) = match disk_free_total(path) {
        Some(pair) => pair,
        None => return false,
    };
    if total == 0 {
        return false;
    }
    let used = total.saturating_sub(free);
    let used_pct = used as f64 / total as f64 * 100.0;
    if used_pct >= critical_pct as f64 {
        let should_emit = last_emit.is_none_or(|t| t.elapsed() >= DEBOUNCE);
        if should_emit {
            let threshold_bytes = (total as f64 * ((100 - critical_pct) as f64 / 100.0)) as u64;
            OperatorEvent::DiskSpaceCritical {
                path: path.to_string_lossy().into_owned(),
                available_bytes: free,
                threshold_bytes,
            }
            .emit_global();
            *last_emit = Some(Instant::now());
        }
        return true;
    }
    false
}

#[cfg(target_family = "wasm")]
fn disk_free_total(_path: &Path) -> Option<(u64, u64)> {
    None
}

#[cfg(not(target_family = "wasm"))]
fn disk_free_total(path: &Path) -> Option<(u64, u64)> {
    let free = fs2::free_space(path).ok()?;
    let total = fs2::total_space(path).ok()?;
    Some((free, total))
}

#[cfg(all(feature = "server", target_os = "linux"))]
impl DiskSpaceMonitor {
    async fn run_fanotify(self: &Arc<Self>, last_emit: &mut Option<Instant>) {
        use std::io::Read;
        let path = self.path.clone();
        let Ok(Some(watcher)) = tokio::task::spawn_blocking(move || open_fanotify(&path)).await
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
            close_event_files(&buf[..n]);
            self.check_space(last_emit).await;
        }
    }
}

#[cfg(all(feature = "server", target_os = "linux"))]
fn open_fanotify(path: &Path) -> Option<tokio::io::unix::AsyncFd<std::fs::File>> {
    use std::ffi::CString;
    use std::os::fd::FromRawFd;
    use std::os::unix::ffi::OsStrExt;
    let path = CString::new(path.as_os_str().as_bytes()).ok()?;
    let fd = unsafe {
        libc::fanotify_init(
            libc::FAN_CLOEXEC | libc::FAN_CLASS_NOTIF | libc::FAN_NONBLOCK,
            (libc::O_RDONLY | libc::O_CLOEXEC | libc::O_NONBLOCK) as libc::c_uint,
        )
    };
    if fd < 0 {
        return None;
    }
    let file = unsafe { std::fs::File::from_raw_fd(fd) };
    let rc = unsafe {
        libc::fanotify_mark(
            fd,
            libc::FAN_MARK_ADD | libc::FAN_MARK_MOUNT,
            libc::FAN_CLOSE_WRITE,
            libc::AT_FDCWD,
            path.as_ptr(),
        )
    };
    if rc < 0 {
        return None;
    }
    // SAFETY: The nonblocking descriptor is owned exclusively by file for the registration's lifetime.
    unsafe { tokio::io::unix::AsyncFd::register(file) }.ok()
}

#[cfg(all(feature = "server", target_os = "linux"))]
fn close_event_files(mut events: &[u8]) {
    const METADATA_LEN: usize = 24;
    while let Some(event) = events.first_chunk::<METADATA_LEN>() {
        let fd = i32::from_ne_bytes([event[16], event[17], event[18], event[19]]);
        if fd >= 0 {
            unsafe { libc::close(fd) };
        }
        let len = u32::from_ne_bytes([event[0], event[1], event[2], event[3]]) as usize;
        if len < METADATA_LEN || len > events.len() {
            break;
        }
        events = &events[len..];
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Instant;
    #[tokio::test]
    async fn polling_checks_immediately_off_the_async_worker_and_then_waits() {
        assert_eq!(POLL_INTERVAL, Duration::from_secs(30));
        assert_eq!(DEBOUNCE, Duration::from_secs(30));
        let dir = tempfile::tempdir().expect("watch directory");
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let monitor = DiskSpaceMonitor::new(dir.path().join("missing"), move || {
            let _ = tx.send(std::thread::current().id());
            DEFAULT_CRITICAL_PCT
        });
        let task = tokio::spawn(monitor.run());
        let worker = tokio::time::timeout(Duration::from_secs(5), rx.recv())
            .await
            .expect("first check is immediate")
            .expect("disk worker");
        assert_ne!(worker, std::thread::current().id());
        assert!(tokio::time::timeout(Duration::from_millis(20), rx.recv())
            .await
            .is_err());
        task.abort();
        assert!(task.await.expect_err("cancel poll").is_cancelled());
        assert!(tokio::time::timeout(Duration::from_secs(5), rx.recv())
            .await
            .expect("disk worker released")
            .is_none());
    }
    #[cfg(all(feature = "server", target_os = "linux"))]
    #[test]
    fn fanotify_closes_every_reported_file() {
        use std::io::Read;
        use std::os::fd::IntoRawFd;
        use std::os::unix::net::UnixStream;
        let mut events = [0u8; 72];
        let mut peers = Vec::new();
        for (index, event) in events.chunks_exact_mut(24).enumerate() {
            let fd = if index == 1 {
                -1
            } else {
                let (file, peer) = UnixStream::pair().expect("paired sockets");
                peers.push(peer);
                file.into_raw_fd()
            };
            event[..4].copy_from_slice(&24u32.to_ne_bytes());
            event[16..20].copy_from_slice(&fd.to_ne_bytes());
        }
        close_event_files(&events);
        for mut peer in peers {
            peer.set_nonblocking(true).expect("nonblocking socket");
            assert_eq!(peer.read(&mut [0]).expect("event file closed"), 0);
        }
    }
    #[test]
    fn check_no_emit_below_threshold() {
        let path = std::env::temp_dir();
        let mut last: Option<Instant> = None;
        let fired = check(&path, 99, &mut last);
        if !fired {
            assert!(last.is_none());
        }
    }
    #[test]
    fn a_changed_threshold_applies_to_the_next_check() {
        let runtime = crate::RedDBRuntime::mem();
        let store = runtime.db().store();
        let monitor = DiskSpaceMonitor::new("/tmp", move || {
            runtime.config_u64(CRITICAL_PCT_KEY, DEFAULT_CRITICAL_PCT)
        });
        assert_eq!(threshold(&*monitor.critical_pct), 90);
        for (configured, used) in [(80_u64, 80), (0, 1), (100, 99)] {
            store.set_config_tree(CRITICAL_PCT_KEY, &crate::json!(configured));
            assert_eq!(threshold(&*monitor.critical_pct), used);
        }
    }
    #[test]
    fn debounce_suppresses_second_emit() {
        let temp = tempfile::tempdir().unwrap();
        let mut last = None;
        assert!(check(temp.path(), 0, &mut last));
        let first = last.expect("");
        assert!(check(temp.path(), 0, &mut last));
        assert_eq!(last, Some(first));
    }
    #[test]
    fn disk_free_total_returns_values_for_tmp() {
        let result = disk_free_total(&std::env::temp_dir());
        assert!(result.is_some());
        let (free, total) = result.unwrap();
        assert!(total > 0);
        assert!(free <= total);
    }
}
