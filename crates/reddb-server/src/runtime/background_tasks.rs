//! Foreground handles own periodic workers and drain them before releasing storage.
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc, OnceLock,
};
use std::thread::{self, Builder, JoinHandle, Thread};

use super::RedDBRuntime;

#[derive(Default)]
pub(super) struct RuntimeBackgroundTasks {
    stopped: Arc<AtomicBool>,
    workers: parking_lot::Mutex<Vec<JoinHandle<()>>>,
    volume_checkpointer: OnceLock<Arc<VolumeCheckpointer>>,
}

#[derive(Default)]
pub(super) struct VolumeCheckpointer {
    worker: OnceLock<Thread>,
    requested: AtomicBool,
}

impl VolumeCheckpointer {
    pub(super) fn request(&self) {
        if let Some(worker) = self.worker.get() {
            if !self.requested.swap(true, Ordering::AcqRel) {
                worker.unpark();
            }
        }
    }
}

impl RuntimeBackgroundTasks {
    pub(super) fn volume_checkpointer(&self) -> Option<&VolumeCheckpointer> {
        if self.stopped.load(Ordering::Acquire) {
            return None;
        }
        self.volume_checkpointer
            .get()
            .map(Arc::as_ref)
            .filter(|checkpointer| checkpointer.worker.get().is_some())
    }

    pub(super) fn spawn(
        &self,
        builder: Builder,
        work: impl FnOnce(Arc<AtomicBool>) + Send + 'static,
    ) {
        let mut workers = self.workers.lock();
        if self.stopped.load(Ordering::Acquire) {
            return;
        }
        let stopped = Arc::clone(&self.stopped);
        if let Ok(worker) = builder.spawn(move || work(stopped)) {
            workers.push(worker);
        }
    }

    pub(super) fn shutdown(&self) {
        self.stopped.store(true, Ordering::Release);
        let workers = {
            let mut workers = self.workers.lock();
            for worker in workers.iter() {
                worker.thread().unpark();
            }
            workers.drain(..).collect::<Vec<_>>()
        };
        for worker in workers {
            if worker.join().is_err() {
                tracing::warn!("runtime background worker panicked before shutdown completed");
            }
        }
    }
}

impl RedDBRuntime {
    pub(super) fn start_volume_checkpointer(&self) {
        let store = self.inner.db.store();
        if self.inner.db.options().read_only
            || !store.is_paged()
            || store.config().resident_memory_bytes_max.is_none()
            || self.inner.db.remote_backend.is_some()
        {
            return;
        }
        let Some(tasks) = &self.background_tasks else {
            return;
        };
        let checkpointer = Arc::new(VolumeCheckpointer::default());
        if tasks
            .volume_checkpointer
            .set(Arc::clone(&checkpointer))
            .is_err()
        {
            return;
        }
        let weak = Arc::downgrade(&self.inner);
        tasks.spawn(
            Builder::new().name("reddb-volume-checkpoint".into()),
            move |stopped| {
                let _ = checkpointer.worker.set(thread::current());
                while !stopped.load(Ordering::Acquire) {
                    if !checkpointer.requested.load(Ordering::Acquire) {
                        thread::park();
                        continue;
                    }
                    let Some(inner) = weak.upgrade() else {
                        break;
                    };
                    let runtime = RedDBRuntime { inner, background_tasks: None };
                    if runtime.inner.lifecycle.phase() == super::lifecycle::Phase::Ready
                        && runtime.inner.db.store().background_checkpoint_due()
                    {
                        if let Err(error) = runtime.checkpoint_background_volume() {
                            tracing::warn!(target: "reddb::checkpoint", %error, "background volume checkpoint failed");
                        }
                    }
                    // Requests during a checkpoint are covered by the next
                    // foreground sample if the checkpoint left work behind.
                    checkpointer.requested.store(false, Ordering::Release);
                }
            },
        );
    }
}

impl Drop for RuntimeBackgroundTasks {
    fn drop(&mut self) {
        self.shutdown();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::cache::{BlobCachePolicy, BlobCachePut, L1Admission};
    use crate::{RedDBOptions, RedDBRuntime, StorageDeployPreset};
    use std::sync::mpsc;
    use std::time::{Duration, Instant};

    #[test]
    fn volume_checkpointer_publishes_before_the_inline_threshold() {
        use crate::storage::unified::store::{
            BACKGROUND_DELTA_CHECKPOINT_ROWS, MAINTENANCE_PACED_FROM_ROWS,
        };

        let directory = tempfile::tempdir().expect("checkpoint fixture");
        let options = RedDBOptions::persistent(directory.path().join("volume.rdb"))
            .with_memory_budget(256 * 1024 * 1024)
            .with_bounded_disk_residency(true);
        let runtime = RedDBRuntime::with_options(options.clone()).expect("runtime");
        runtime
            .execute_query("CREATE TABLE volume_rows (id INTEGER PRIMARY KEY)")
            .unwrap();
        let insert = |from: usize, to: usize| {
            for start in (from..to).step_by(512) {
                let rows = (start..(start + 512).min(to))
                    .map(|id| format!("({id})"))
                    .collect::<Vec<_>>()
                    .join(",");
                runtime
                    .execute_query(&format!("INSERT INTO volume_rows (id) VALUES {rows}"))
                    .unwrap();
            }
        };
        let published = MAINTENANCE_PACED_FROM_ROWS as usize + 256;
        insert(0, published);
        runtime.checkpoint().unwrap();
        let checkpoints = || {
            runtime
                .inner
                .checkpoint_projection_stats
                .snapshot(0)
                .checkpoints_completed
        };
        let before = checkpoints();
        let total = published + BACKGROUND_DELTA_CHECKPOINT_ROWS;
        insert(published, total);
        assert_eq!(checkpoints(), before, "the inline checkpoint is not due");

        runtime.start_volume_checkpointer();
        let deadline = Instant::now() + Duration::from_secs(30);
        while checkpoints() == before && Instant::now() < deadline {
            runtime
                .checkpoint_before_statement()
                .expect("signal checkpoint");
            thread::sleep(Duration::from_millis(20));
        }
        assert_eq!(checkpoints(), before + 1);
        drop(runtime);
        let reopened = RedDBRuntime::with_options(options).expect("reopen");
        let count = reopened
            .execute_query("SELECT COUNT(*) AS n FROM volume_rows")
            .unwrap();
        assert_eq!(
            count.result.records[0].get("n").unwrap().display_string(),
            total.to_string()
        );
    }

    #[test]
    fn last_foreground_handle_drains_a_worker_that_owns_the_storage_lock() {
        let directory = tempfile::tempdir().expect("temporary database");
        let path = directory.path().join("close.rdb");
        let options = RedDBOptions::persistent(&path)
            .with_storage_profile(StorageDeployPreset::PrimaryReplicaProductionHa.selection())
            .expect("paged profile");
        let runtime = RedDBRuntime::with_options(options.clone()).expect("runtime");
        runtime
            .execute_query("CREATE TABLE close_rows (id INT)")
            .expect("table");
        runtime
            .execute_query("INSERT INTO close_rows (id) VALUES (7)")
            .expect("row");
        runtime.checkpoint().expect("checkpoint");
        let weak = Arc::downgrade(&runtime.inner);
        let (started, ready) = mpsc::channel();
        runtime
            .background_tasks
            .as_ref()
            .expect("foreground owner")
            .spawn(
                Builder::new().name("reddb-close-regression".into()),
                move |stopped| {
                    let inner = weak.upgrade().expect("live runtime");
                    started.send(()).expect("worker started");
                    while !stopped.load(Ordering::Acquire) {
                        std::thread::park_timeout(Duration::from_secs(30));
                    }
                    drop(inner);
                },
            );
        ready
            .recv_timeout(Duration::from_secs(5))
            .expect("worker owns inner");

        let clone = runtime.clone();
        let stopped = Arc::clone(&runtime.background_tasks.as_ref().unwrap().stopped);
        drop(runtime);
        assert!(
            !stopped.load(Ordering::Acquire),
            "a live foreground clone must retain workers"
        );
        drop(clone);
        assert!(stopped.load(Ordering::Acquire));

        let reopened =
            RedDBRuntime::with_options(options).expect("lock released before drop returns");
        let result = reopened
            .execute_query("SELECT * FROM close_rows")
            .expect("persisted row");
        assert_eq!(result.result.len(), 1);
    }

    #[test]
    fn graceful_shutdown_drains_workers_before_the_final_checkpoint() {
        let directory = tempfile::tempdir().expect("temporary database");
        let path = directory.path().join("graceful-close.rdb");
        let options = RedDBOptions::persistent(&path)
            .with_storage_profile(StorageDeployPreset::PrimaryReplicaProductionHa.selection())
            .expect("paged profile");
        let runtime = RedDBRuntime::with_options(options.clone()).expect("runtime");
        runtime
            .execute_query("CREATE TABLE close_rows (id INT)")
            .expect("table");
        let exited = Arc::new(AtomicBool::new(false));
        let worker_exited = Arc::clone(&exited);
        runtime
            .background_tasks
            .as_ref()
            .expect("foreground owner")
            .spawn(
                Builder::new().name("reddb-graceful-close-regression".into()),
                move |stopped| {
                    while !stopped.load(Ordering::Acquire) {
                        std::thread::park_timeout(Duration::from_secs(30));
                    }
                    worker_exited.store(true, Ordering::Release);
                },
            );

        runtime.graceful_shutdown(false).expect("graceful shutdown");
        assert!(
            runtime
                .background_tasks
                .as_ref()
                .expect("foreground owner")
                .stopped
                .load(Ordering::Acquire),
            "graceful shutdown must stop periodic workers before returning",
        );
        assert!(
            exited.load(Ordering::Acquire),
            "graceful shutdown must join periodic workers before returning",
        );
        drop(runtime);
        RedDBRuntime::with_options(options).expect("reopen after final checkpoint");
    }

    #[test]
    fn blob_cache_worker_reclaims_unread_expired_entries() {
        let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
        runtime
            .result_blob_cache()
            .put(
                "sessions",
                "expired",
                BlobCachePut::new(b"payload".to_vec()).with_policy(
                    BlobCachePolicy::default()
                        .expires_at_unix_ms(1)
                        .l1_admission(L1Admission::Never),
                ),
            )
            .expect("cache put");
        assert_eq!(runtime.result_blob_cache().stats().entries(), 0);
        assert!(runtime.result_blob_cache().stats().l2_bytes_in_use() > 0);

        let deadline = std::time::Instant::now() + Duration::from_secs(2);
        while runtime.result_blob_cache().stats().l2_bytes_in_use() != 0
            && std::time::Instant::now() < deadline
        {
            std::thread::sleep(Duration::from_millis(10));
        }

        let stats = runtime.result_blob_cache().stats();
        assert_eq!(
            stats.entries(),
            0,
            "background sweep must leave no L1 entry"
        );
        assert_eq!(stats.bytes_in_use(), 0);
        assert_eq!(stats.l2_bytes_in_use(), 0);
        assert_eq!(stats.expirations(), 1);
    }
}
