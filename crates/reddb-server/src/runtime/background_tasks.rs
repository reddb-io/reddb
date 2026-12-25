//! Foreground handles own periodic workers and drain them before releasing storage.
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

type ShutdownHook = Box<dyn FnOnce() + Send>;

pub(super) struct RuntimeBackgroundTasks {
    /// Dropping this one ends the workers and waits for them.
    owns_workers: bool,
    stopped: Arc<AtomicBool>,
    shutdown_notify: Arc<tokio::sync::Notify>,
    workers: Arc<parking_lot::Mutex<Vec<JoinHandle<()>>>>,
    shutdown_hooks: Arc<parking_lot::Mutex<Vec<ShutdownHook>>>,
    first_publication_queue: Arc<parking_lot::Mutex<Option<Arc<FirstPublicationQueue>>>>,
}

thread_local! {
    static ON_SAVE_THREAD: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

impl RuntimeBackgroundTasks {
    /// Without `enabled` the handle is stopped from the start, so no worker
    /// ever runs.
    pub(super) fn new(enabled: bool) -> Self {
        Self {
            owns_workers: true,
            stopped: Arc::new(AtomicBool::new(!enabled)),
            shutdown_notify: Arc::default(),
            workers: Arc::default(),
            shutdown_hooks: Arc::default(),
            first_publication_queue: Arc::default(),
        }
    }

    /// The same workers for the server's own jobs. They run on these workers,
    /// so their runtime has no handle that waits for the workers to end.
    pub(super) fn for_own_jobs(&self) -> Self {
        Self {
            owns_workers: false,
            stopped: Arc::clone(&self.stopped),
            shutdown_notify: Arc::clone(&self.shutdown_notify),
            workers: Arc::clone(&self.workers),
            shutdown_hooks: Arc::clone(&self.shutdown_hooks),
            first_publication_queue: Arc::clone(&self.first_publication_queue),
        }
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

    /// Coalesce an eligible volume-only first-publication intent onto a single
    /// lazy background worker per runtime so foreground statements never take
    /// `vault_publication_lock` for initial table staging (`M-14` Stage 1).
    ///
    /// Returns `Err(handoff)` if background tasks are already stopped.
    pub(super) fn enqueue_first_publication(
        &self,
        inner: &Arc<RuntimeInner>,
        handoff: FirstPublicationHandoff,
    ) -> Result<(), FirstPublicationHandoff> {
        let Some(queue) = self.ensure_publication_queue(inner) else {
            return Err(handoff);
        };
        let mut pending = queue.pending.lock();
        if self.stopped.load(Ordering::Acquire) {
            return Err(handoff);
        }
        pending.push(PublicationJob::FirstPublication(handoff));
        queue.notify.notify_one();
        Ok(())
    }

    /// Coalesce an eligible volume-only post-publication delta intent onto the
    /// same lazy background worker so foreground statements never stall on
    /// off-lock delta preparation (`M-14` `c3`).
    pub(super) fn enqueue_volume_delta(
        &self,
        inner: &Arc<RuntimeInner>,
        handoff: VolumeDeltaHandoff,
    ) -> Result<(), VolumeDeltaHandoff> {
        let Some(queue) = self.ensure_publication_queue(inner) else {
            return Err(handoff);
        };
        let mut pending = queue.pending.lock();
        if self.stopped.load(Ordering::Acquire) {
            return Err(handoff);
        }
        pending.push(PublicationJob::VolumeDelta(handoff));
        queue.notify.notify_one();
        Ok(())
    }
    pub(super) fn register_shutdown_hook(&self, hook: impl FnOnce() + Send + 'static) {
        if self.stopped.load(Ordering::Acquire) {
            hook();
            return;
        }
        self.shutdown_hooks.lock().push(Box::new(hook));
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

    pub(super) fn shutdown(&self) {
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
        if self.owns_workers {
            self.shutdown();
        }
    }
}

impl super::RedDBRuntime {
    /// The workers, if they can take a checkpoint off the thread of a
    /// statement: not after they stopped, and not from the save thread itself.
    pub(super) fn save_thread(&self) -> Option<&RuntimeBackgroundTasks> {
        let tasks = self
            .background_tasks
            .as_deref()
            .unwrap_or(&self.inner.own_jobs_tasks);
        (!tasks.is_stopped() && !ON_SAVE_THREAD.with(std::cell::Cell::get)).then_some(tasks)
    }
}

fn run_first_publication_worker(
    weak: Weak<RuntimeInner>,
    queue: Arc<FirstPublicationQueue>,
    stopped: Arc<AtomicBool>,
) {
    ON_SAVE_THREAD.with(|here| here.set(true));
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
    use reddb_types::Value;
    use std::sync::mpsc;
    use std::time::Duration;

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

    /// The runtime of the server's own jobs reaches the save thread too
    /// (B-1170). That must keep neither the thread nor the files past the end
    /// of the server, also when it ends in the middle of the save.
    #[test]
    fn a_server_ends_during_a_save_that_its_own_job_asked_for() {
        for graceful in [true, false, true, false] {
            let directory = tempfile::tempdir().expect("temporary database");
            let options = RedDBOptions::persistent(directory.path().join("own_job.rdb"))
                .with_memory_budget(4 * 1024 * 1024 * 1024)
                .with_bounded_disk_residency(true)
                .with_auto_checkpoint(0);
            let runtime = RedDBRuntime::with_options(options.clone()).expect("runtime");
            runtime
                .execute_query("CREATE TABLE jobs (id INTEGER PRIMARY KEY, note TEXT)")
                .expect("table");
            let job = RedDBRuntime {
                background_tasks: None,
                inner: Arc::clone(&runtime.inner),
            };
            let store = runtime.db().store();
            let mut rows = 0i64;
            while store.first_publication_telemetry().handoff_enqueued == 0 {
                assert!(rows < 100_000, "no save was asked for");
                let values = (rows..rows + 500)
                    .map(|id| format!("({id}, 'row-{id}')"))
                    .collect::<Vec<_>>()
                    .join(",");
                job.execute_query(&format!("INSERT INTO jobs (id, note) VALUES {values}"))
                    .expect("rows");
                rows += 500;
            }
            let left = (Arc::downgrade(&runtime.inner), Arc::downgrade(&store));
            let threads = Arc::clone(&runtime.inner.own_jobs_tasks.workers);
            drop((job, store));
            if graceful {
                runtime.graceful_shutdown(false).expect("graceful shutdown");
            }
            drop(runtime);
            assert!(threads.lock().is_empty(), "graceful: {graceful}");
            assert_eq!(left.0.strong_count(), 0, "graceful: {graceful}");
            assert_eq!(left.1.strong_count(), 0, "graceful: {graceful}");

            let reopened = RedDBRuntime::with_options(options).expect("the files are free");
            let found = reopened
                .execute_query("SELECT COUNT(*) AS n FROM jobs WHERE id >= 0")
                .expect("count")
                .result;
            let found = match found.records[0].get("n") {
                Some(Value::Integer(n)) => *n,
                Some(Value::UnsignedInteger(n)) => *n as i64,
                other => panic!("{other:?}"),
            };
            assert_eq!(found, rows, "graceful: {graceful}");
        }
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
