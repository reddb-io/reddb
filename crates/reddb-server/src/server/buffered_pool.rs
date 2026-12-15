//! Reuse a bounded set of synchronous HTTP workers without a second Tokio runtime.
//! Only calls already holding an execution permit enter this queue. Streams and
//! probes stay on the listener because they can outlive or bypass admission.

use std::io;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::OnceLock;

use crossbeam_channel::{Receiver, Sender};
use tokio::sync::oneshot;

/// Above Tokio's default blocking limit keep the original listener dispatch.
/// An operator-supplied limit must not cause an arbitrarily large allocation.
pub(super) const MAX_WORKERS: usize = 512;

type Job = Box<dyn FnOnce() + Send>;

#[derive(Default)]
pub(super) struct BufferedPool(OnceLock<Workers>);

struct Workers {
    sender: Sender<Job>,
    receiver: Receiver<Job>,
    started: AtomicUsize,
    starting: parking_lot::Mutex<()>,
}

impl BufferedPool {
    pub(super) fn submit<T: Send + 'static>(
        &self,
        limit: usize,
        active: usize,
        execute: impl FnOnce() -> T + Send + 'static,
    ) -> io::Result<oneshot::Receiver<T>> {
        debug_assert!((1..=limit).contains(&active) && limit <= MAX_WORKERS);
        let workers = self.0.get_or_init(|| {
            let (sender, receiver) = crossbeam_channel::bounded(limit);
            Workers {
                sender,
                receiver,
                started: AtomicUsize::new(0),
                starting: parking_lot::Mutex::new(()),
            }
        });
        if workers.started.load(Ordering::Acquire) < active {
            workers.grow(active)?;
        }
        let listener = tokio::runtime::Handle::current();
        let (reply, result) = oneshot::channel();
        // A worker can still be returning the previous result after its permit
        // was released. The channel can hold a full wave of admitted calls.
        workers
            .sender
            .try_send(Box::new(move || {
                let _context = listener.enter();
                let _ = reply.send(execute());
            }))
            .map_err(|_| io::Error::other("HTTP worker unavailable"))?;
        Ok(result)
    }

    #[cfg(test)]
    pub(super) fn thread_count(&self) -> usize {
        self.0
            .get()
            .map_or(0, |w| w.started.load(Ordering::Acquire))
    }
}

impl Workers {
    fn grow(&self, active: usize) -> io::Result<()> {
        let _guard = self.starting.lock();
        let started = self.started.load(Ordering::Relaxed);
        if started >= active {
            return Ok(());
        }
        let receiver = self.receiver.clone();
        // Only the server owns the sender. Dropping the last clone disconnects
        // every idle worker without joining a thread from an async task.
        std::thread::Builder::new()
            .name("red-http-buffer".into())
            .spawn(move || {
                while let Ok(job) = receiver.recv() {
                    // In unwinding builds a panicking call drops its reply.
                    // Keep the worker available for subsequent requests.
                    let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(job));
                }
            })?;
        self.started.store(started + 1, Ordering::Release);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn grows_on_demand_and_reuses_workers_after_a_burst() {
        let pool = BufferedPool::default();
        let mut ids = Vec::new();
        let mut releases = Vec::new();
        let mut results = Vec::new();
        for active in 1..=2 {
            let (ready, started) = oneshot::channel();
            let (release, wait) = oneshot::channel();
            releases.push(release);
            results.push(
                pool.submit(2, active, move || {
                    ready.send(std::thread::current().id()).unwrap();
                    wait.blocking_recv().unwrap()
                })
                .unwrap(),
            );
            ids.push(started.await.unwrap());
            assert_eq!(pool.thread_count(), active);
        }
        assert_ne!(ids[0], ids[1]);
        let queued = pool.submit(2, 2, || std::thread::current().id()).unwrap();
        let second = pool.submit(2, 2, || std::thread::current().id()).unwrap();
        assert!(pool.submit(2, 2, || ()).is_err());
        for release in releases {
            release.send(()).unwrap();
        }
        for task in results {
            task.await.unwrap();
        }
        for task in [queued, second] {
            assert!(ids.contains(&task.await.unwrap()));
        }
        assert_eq!(pool.thread_count(), 2);
    }

    #[tokio::test]
    async fn cancelled_waiter_does_not_stop_work_or_lose_the_listener_context() {
        let pool = BufferedPool::default();
        let (release, wait) = oneshot::channel();
        let (sent, received) = oneshot::channel();
        let result = pool
            .submit(1, 1, move || {
                wait.blocking_recv().unwrap();
                tokio::spawn(async move { sent.send(()).unwrap() });
            })
            .unwrap();
        drop(result);
        drop(pool);
        release.send(()).unwrap();
        received.await.unwrap();
    }

    #[cfg(panic = "unwind")]
    #[tokio::test]
    async fn worker_survives_a_panicking_call() {
        let pool = BufferedPool::default();
        let failed = pool.submit(1, 1, || panic!("test worker panic")).unwrap();
        assert!(failed.await.is_err());
        let next = pool.submit(1, 1, || 42).unwrap();
        assert_eq!(next.await.unwrap(), 42);
    }
}
