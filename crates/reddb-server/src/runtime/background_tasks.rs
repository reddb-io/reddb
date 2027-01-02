use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Weak,
};
use std::thread::{Builder, JoinHandle};

use super::RuntimeInner;
use crate::storage::unified::store::{FirstPublicationHandoff, VolumeDeltaHandoff};

enum PublicationJob {
    FirstPublication(FirstPublicationHandoff),
    VolumeDelta(VolumeDeltaHandoff),
}

#[derive(Default)]
struct FirstPublicationQueue {
    pending: parking_lot::Mutex<Vec<PublicationJob>>,
    notify: parking_lot::Condvar,
}

#[derive(Default)]
pub(crate) struct RuntimeBackgroundTasks {
    stopped: Arc<AtomicBool>,
    shutdown_notify: Arc<tokio::sync::Notify>,
    workers: parking_lot::Mutex<Vec<JoinHandle<()>>>,
    shutdown_hooks: parking_lot::Mutex<Vec<Box<dyn FnOnce() + Send>>>,
    first_publication_queue: parking_lot::Mutex<Option<Arc<FirstPublicationQueue>>>,
}

#[cfg(not(target_family = "wasm"))]
impl super::RedDBRuntime {
    pub(crate) fn register_shutdown_hook(&self, hook: impl FnOnce() + Send + 'static) {
        self.background_tasks
            .as_ref()
            .expect("foreground runtime")
            .register_shutdown_hook(hook);
    }
}

impl RuntimeBackgroundTasks {
    pub(super) fn new(enabled: bool) -> Self {
        let tasks = Self::default();
        tasks.stopped.store(!enabled, Ordering::Release);
        tasks
    }
    pub(super) fn is_stopped(&self) -> bool {
        self.stopped.load(Ordering::Acquire)
    }
    fn ensure_publication_queue(
        &self,
        inner: &Arc<RuntimeInner>,
    ) -> Option<Arc<FirstPublicationQueue>> {
        if self.stopped.load(Ordering::Acquire) {
            return None;
        }
        let mut slot = self.first_publication_queue.lock();
        if self.stopped.load(Ordering::Acquire) {
            return None;
        }
        if let Some(existing) = slot.as_ref() {
            return Some(Arc::clone(existing));
        }
        let queue = Arc::new(FirstPublicationQueue::default());
        let worker_queue = Arc::clone(&queue);
        let shutdown_queue = Arc::clone(&queue);
        let weak: Weak<RuntimeInner> = Arc::downgrade(inner);
        self.register_shutdown_hook(move || {
            let mut pending = shutdown_queue.pending.lock();
            pending.clear();
            shutdown_queue.notify.notify_all();
        });
        let spawned = {
            let mut workers = self.workers.lock();
            if self.stopped.load(Ordering::Acquire) {
                false
            } else {
                let stopped = Arc::clone(&self.stopped);
                let builder = Builder::new()
                    .name("reddb-first-publication".into())
                    .stack_size(8 * 1024 * 1024);
                match builder.spawn(move || {
                    run_first_publication_worker(weak, worker_queue, stopped);
                }) {
                    Ok(worker) => {
                        workers.push(worker);
                        true
                    }
                    Err(err) => {
                        tracing::warn!(
                            target: "reddb::checkpoint",
                            %err,
                            "failed to spawn off-lock publication worker"
                        );
                        false
                    }
                }
            }
        };
        if !spawned {
            return None;
        }
        *slot = Some(Arc::clone(&queue));
        Some(queue)
    }
    pub(super) fn enqueue_first_publication(
        &self,
        inner: &Arc<RuntimeInner>,
        handoff: FirstPublicationHandoff,
    ) -> Result<(), FirstPublicationHandoff> {
        let Some(queue) = self.ensure_publication_queue(inner) else {
            return Err(handoff);
        };
        let mut pending = queue.pending.lock();
        crate::bail_if!(self.stopped.load(Ordering::Acquire), handoff);
        pending.push(PublicationJob::FirstPublication(handoff));
        queue.notify.notify_one();
        Ok(())
    }
    pub(super) fn enqueue_volume_delta(
        &self,
        inner: &Arc<RuntimeInner>,
        handoff: VolumeDeltaHandoff,
    ) -> Result<(), VolumeDeltaHandoff> {
        let Some(queue) = self.ensure_publication_queue(inner) else {
            return Err(handoff);
        };
        let mut pending = queue.pending.lock();
        crate::bail_if!(self.stopped.load(Ordering::Acquire), handoff);
        pending.push(PublicationJob::VolumeDelta(handoff));
        queue.notify.notify_one();
        Ok(())
    }
    pub(super) fn register_shutdown_hook(&self, hook: impl FnOnce() + Send + 'static) {
        let mut hooks = self.shutdown_hooks.lock();
        if self.stopped.load(Ordering::Acquire) {
            drop(hooks);
            hook();
            return;
        }
        hooks.push(Box::new(hook));
    }
    pub(super) fn spawn(
        &self,
        builder: Builder,
        work: impl FnOnce(Arc<AtomicBool>) + Send + 'static,
    ) {
        self.spawn_cancellable(builder, move |stopped, _notify| work(stopped));
    }
    pub(super) fn spawn_cancellable(
        &self,
        builder: Builder,
        work: impl FnOnce(Arc<AtomicBool>, Arc<tokio::sync::Notify>) + Send + 'static,
    ) {
        let mut workers = self.workers.lock();
        if self.stopped.load(Ordering::Acquire) {
            return;
        }
        let stopped = Arc::clone(&self.stopped);
        let notify = Arc::clone(&self.shutdown_notify);
        if let Ok(worker) = builder.spawn(move || work(stopped, notify)) {
            workers.push(worker);
        }
    }
    pub(crate) fn shutdown(&self) {
        self.stopped.store(true, Ordering::Release);
        self.shutdown_notify.notify_waiters();
        let hooks = {
            let mut hooks = self.shutdown_hooks.lock();
            hooks.drain(..).collect::<Vec<_>>()
        };
        for hook in hooks {
            hook();
        }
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

impl Drop for RuntimeBackgroundTasks {
    fn drop(&mut self) {
        self.shutdown();
    }
}

fn run_first_publication_worker(
    weak: Weak<RuntimeInner>,
    queue: Arc<FirstPublicationQueue>,
    stopped: Arc<AtomicBool>,
) {
    loop {
        let batch = {
            let mut pending = queue.pending.lock();
            while pending.is_empty() && !stopped.load(Ordering::Acquire) {
                queue.notify.wait(&mut pending);
            }
            if stopped.load(Ordering::Acquire) {
                pending.clear();
                break;
            }
            std::mem::take(&mut *pending)
        };
        if batch.is_empty() {
            continue;
        }
        let Some(inner) = weak.upgrade() else {
            drop(batch);
            break;
        };
        let runtime = super::RedDBRuntime {
            background_tasks: None,
            inner,
        };
        let mut first_pubs = Vec::new();
        let mut volume_deltas = Vec::new();
        for job in batch {
            match job {
                PublicationJob::FirstPublication(handoff) => first_pubs.push(handoff),
                PublicationJob::VolumeDelta(handoff) => volume_deltas.push(handoff),
            }
        }
        if !first_pubs.is_empty() {
            runtime.execute_off_lock_first_publication(first_pubs, &stopped);
        }
        if !volume_deltas.is_empty() {
            runtime.execute_off_lock_volume_delta(volume_deltas, &stopped);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::cache::{BlobCachePolicy, BlobCachePut, L1Admission};
    use crate::{RedDBOptions, RedDBRuntime, StorageDeployPreset};
    use std::sync::mpsc;
    use std::time::Duration;
    #[test]
    fn last_foreground_handle_drains_a_worker_that_owns_the_storage_lock() {
        let directory = tempfile::tempdir().expect("");
        let path = directory.path().join("close.rdb");
        let options = RedDBOptions::persistent(&path)
            .with_storage_profile(StorageDeployPreset::PrimaryReplicaProductionHa.selection())
            .expect("");
        let runtime = RedDBRuntime::with_options(options.clone()).expect("");
        runtime.exec("CREATE TABLE close_rows (id INT)");
        runtime.exec("INSERT INTO close_rows (id) VALUES (7)");
        runtime.checkpoint().expect("");
        let weak = Arc::downgrade(&runtime.inner);
        let (started, ready) = mpsc::channel();
        runtime.background_tasks.as_ref().expect("").spawn(
            Builder::new().name("reddb-close-regression".into()),
            move |stopped| {
                let inner = weak.upgrade().expect("");
                started.send(()).expect("");
                while !stopped.load(Ordering::Acquire) {
                    std::thread::park_timeout(Duration::from_secs(30));
                }
                drop(inner);
            },
        );
        ready.recv_timeout(Duration::from_secs(5)).expect("");
        let clone = runtime.clone();
        let stopped = Arc::clone(&runtime.background_tasks.as_ref().unwrap().stopped);
        drop(runtime);
        assert!(!stopped.load(Ordering::Acquire));
        drop(clone);
        assert!(stopped.load(Ordering::Acquire));
        let reopened = RedDBRuntime::with_options(options).expect("");
        let result = reopened.exec("SELECT * FROM close_rows");
        assert_eq!(result.result.len(), 1);
    }
    #[test]
    fn graceful_shutdown_drains_workers_before_the_final_checkpoint() {
        let directory = tempfile::tempdir().expect("");
        let path = directory.path().join("graceful-close.rdb");
        let options = RedDBOptions::persistent(&path)
            .with_storage_profile(StorageDeployPreset::PrimaryReplicaProductionHa.selection())
            .expect("");
        let runtime = RedDBRuntime::with_options(options.clone()).expect("");
        runtime.exec("CREATE TABLE close_rows (id INT)");
        let exited = Arc::new(AtomicBool::new(false));
        let worker_exited = Arc::clone(&exited);
        runtime.background_tasks.as_ref().expect("").spawn(
            Builder::new().name("reddb-graceful-close-regression".into()),
            move |stopped| {
                while !stopped.load(Ordering::Acquire) {
                    std::thread::park_timeout(Duration::from_secs(30));
                }
                worker_exited.store(true, Ordering::Release);
            },
        );
        runtime.graceful_shutdown(false).expect("");
        assert!(runtime
            .background_tasks
            .as_ref()
            .expect("")
            .stopped
            .load(Ordering::Acquire));
        assert!(exited.load(Ordering::Acquire));
        drop(runtime);
        RedDBRuntime::with_options(options).expect("");
    }
    #[test]
    fn blob_cache_worker_reclaims_unread_expired_entries() {
        let runtime = RedDBRuntime::mem();
        assert_cache_swept(&runtime);
    }
    #[test]
    fn embedded_driver_shares_cache_sweep_and_defers_topology() {
        let options = RedDBOptions::temporary().for_embedded_driver();
        let runtime = RedDBRuntime::with_options(options).expect("");
        {
            let tasks = runtime.background_tasks.as_ref().expect("");
            let workers = tasks.workers.lock();
            let running = |name| workers.iter().any(|w| w.thread().name() == Some(name));
            assert!(!running("reddb-retention-sweeper"));
            assert!(running("reddb-maintenance"));
            assert!(!running("reddb-cache-sweeper"));
        }
        let topology = crate::application::topology_collections::CLUSTER;
        assert!(runtime.db().store().get_collection(topology).is_none());
        crate::application::topology_collections::ensure(&runtime).unwrap();
        assert!(runtime.db().store().get_collection(topology).is_some());
        assert_cache_swept(&runtime);
        runtime.exec("CREATE TABLE ttl_embedded (id INTEGER)");
        runtime.exec("INSERT INTO ttl_embedded (id) VALUES (1) WITH EXPIRES AT 1");
        let manager = runtime
            .db()
            .store()
            .get_collection("ttl_embedded")
            .expect("");
        let deadline = std::time::Instant::now() + Duration::from_secs(3);
        while manager.scheduled_metadata_expiry_count() != 0 && std::time::Instant::now() < deadline
        {
            std::thread::sleep(Duration::from_millis(20));
        }
        assert_eq!(manager.scheduled_metadata_expiry_count(), 0);
        assert!(runtime.rows("SELECT id FROM ttl_embedded").is_empty());
    }
    fn assert_cache_swept(runtime: &RedDBRuntime) {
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
            .expect("");
        assert_eq!(runtime.result_blob_cache().stats().entries(), 0);
        assert!(runtime.result_blob_cache().stats().l2_bytes_in_use() > 0);
        let deadline = std::time::Instant::now() + Duration::from_secs(2);
        while runtime.result_blob_cache().stats().l2_bytes_in_use() != 0
            && std::time::Instant::now() < deadline
        {
            std::thread::sleep(Duration::from_millis(10));
        }
        let stats = runtime.result_blob_cache().stats();
        assert_eq!(stats.entries(), 0);
        assert_eq!(stats.bytes_in_use(), 0);
        assert_eq!(stats.l2_bytes_in_use(), 0);
        assert_eq!(stats.expirations(), 1);
    }
}
