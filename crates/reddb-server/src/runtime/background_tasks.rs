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

/// Asks for the column copies of the tables (see `table_projection`). One
/// worker builds them. Any number of requests during a pass gives one more.
#[derive(Default)]
struct ColumnCopies {
    state: parking_lot::Mutex<ColumnCopiesState>,
    notify: parking_lot::Condvar,
    /// Holds the worker before the next group of rows.
    #[cfg(test)]
    hold: AtomicBool,
    #[cfg(test)]
    held: AtomicBool,
}

#[derive(Default)]
struct ColumnCopiesState {
    asked: bool,
    building: bool,
}

impl ColumnCopies {
    fn give_up(&self, stopped: &AtomicBool) -> bool {
        #[cfg(test)]
        {
            while self.hold.load(Ordering::Acquire) && !stopped.load(Ordering::Acquire) {
                self.held.store(true, Ordering::Release);
                std::thread::sleep(std::time::Duration::from_millis(1));
            }
            self.held.store(false, Ordering::Release);
        }
        stopped.load(Ordering::Acquire)
    }
}

#[derive(Default)]
pub(super) struct RuntimeBackgroundTasks {
    stopped: Arc<AtomicBool>,
    shutdown_notify: Arc<tokio::sync::Notify>,
    workers: parking_lot::Mutex<Vec<JoinHandle<()>>>,
    shutdown_hooks: parking_lot::Mutex<Vec<Box<dyn FnOnce() + Send>>>,
    first_publication_queue: parking_lot::Mutex<Option<Arc<FirstPublicationQueue>>>,
    column_copies: parking_lot::Mutex<Option<Arc<ColumnCopies>>>,
}

impl RuntimeBackgroundTasks {
    /// Without `enabled` the handle is stopped from the start, so no worker
    /// ever runs.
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

    fn ensure_column_copies(&self, inner: &Arc<RuntimeInner>) -> Option<Arc<ColumnCopies>> {
        let mut slot = self.column_copies.lock();
        if let Some(existing) = slot.as_ref() {
            return Some(Arc::clone(existing));
        }
        let copies = Arc::new(ColumnCopies::default());
        let at_shutdown = Arc::clone(&copies);
        self.register_shutdown_hook(move || {
            // Taking the lock first keeps the worker from missing the call.
            drop(at_shutdown.state.lock());
            at_shutdown.notify.notify_all();
        });
        let mut workers = self.workers.lock();
        if self.stopped.load(Ordering::Acquire) {
            return None;
        }
        let weak = Arc::downgrade(inner);
        let for_worker = Arc::clone(&copies);
        let stopped = Arc::clone(&self.stopped);
        let spawned = Builder::new()
            .name("reddb-column-copies".into())
            .stack_size(8 * 1024 * 1024)
            .spawn(move || run_column_copies_worker(weak, for_worker, stopped));
        match spawned {
            Ok(worker) => workers.push(worker),
            Err(err) => {
                tracing::warn!(%err, "failed to spawn the worker for column copies");
                return None;
            }
        }
        *slot = Some(Arc::clone(&copies));
        Some(copies)
    }

    /// Build the column copies soon, without a wait. `false` when no worker
    /// can do it.
    pub(super) fn request_column_copies(&self, inner: &Arc<RuntimeInner>) -> bool {
        let Some(copies) = self.ensure_column_copies(inner) else {
            return false;
        };
        copies.state.lock().asked = true;
        copies.notify.notify_all();
        true
    }

    #[cfg(test)]
    pub(super) fn hold_column_copies(&self, inner: &Arc<RuntimeInner>, hold: bool) {
        let copies = self.ensure_column_copies(inner).expect("a worker");
        copies.hold.store(hold, Ordering::Release);
    }

    /// Whether the worker stands inside of a table, see `hold_column_copies`.
    #[cfg(test)]
    pub(super) fn holds_column_copies(&self) -> bool {
        let copies = self.column_copies.lock();
        copies
            .as_ref()
            .is_some_and(|copies| copies.held.load(Ordering::Acquire))
    }

    /// Whether a pass is running or asked for.
    #[cfg(test)]
    pub(super) fn builds_column_copies(&self) -> bool {
        self.column_copies.lock().as_ref().is_some_and(|copies| {
            let state = copies.state.lock();
            state.asked || state.building
        })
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

fn run_column_copies_worker(
    weak: Weak<RuntimeInner>,
    copies: Arc<ColumnCopies>,
    stopped: Arc<AtomicBool>,
) {
    loop {
        {
            let mut state = copies.state.lock();
            state.building = false;
            while !state.asked && !stopped.load(Ordering::Acquire) {
                copies.notify.wait(&mut state);
            }
            if stopped.load(Ordering::Acquire) {
                state.asked = false;
                return;
            }
            state.asked = false;
            state.building = true;
        }
        let Some(inner) = weak.upgrade() else {
            return;
        };
        let runtime = super::RedDBRuntime {
            background_tasks: None,
            inner,
        };
        // Not with a lower priority: the end of a pass holds the writers for a
        // moment, and a slow thread would hold them longer.
        let started = std::time::Instant::now();
        if let Err(error) = runtime.build_column_copies(started, &|| copies.give_up(&stopped)) {
            tracing::warn!(%error, "could not save the column copies");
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
