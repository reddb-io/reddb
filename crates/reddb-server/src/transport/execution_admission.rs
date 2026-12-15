//! Bounded admission for synchronous engine work reached from async transports.
//!
//! Connections remain cheap Tokio tasks. Requests that need the synchronous
//! engine acquire one execution permit, while excess admitted requests wait in
//! a bounded FIFO queue. The embedded API does not use this component: it is a
//! server-transport boundary, not an engine primitive.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::sync::{Mutex, OwnedSemaphorePermit, Semaphore};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ExecutionAdmissionError {
    QueueFull,
    Closed,
}

#[derive(Debug)]
struct Inner {
    active_max: usize,
    queued_max: usize,
    queued: AtomicUsize,
    // Order the handoff, not engine execution. A late worker must not let
    // another adapter jump the queue or occupy the latency reserve.
    bulk_turn: Mutex<()>,
    latency_turn: Mutex<()>,
    semaphore: Arc<Semaphore>,
    bulk_semaphore: Option<Arc<Semaphore>>,
}

/// One active synchronous-engine slot.
///
/// The Tokio semaphore permit is owned so it can move into `spawn_blocking`
/// and remain held until the synchronous call really returns.
#[derive(Debug)]
pub(crate) struct ExecutionPermit {
    _permit: OwnedSemaphorePermit,
    _bulk_permit: Option<OwnedSemaphorePermit>,
    wait: Duration,
}

impl ExecutionPermit {
    pub(crate) fn wait(&self) -> Duration {
        self.wait
    }
}

/// Shared execution slots plus a bounded FIFO wait queue.
#[derive(Debug, Clone)]
pub(crate) struct ExecutionAdmission {
    inner: Arc<Inner>,
}

impl ExecutionAdmission {
    /// Host-sized default shared by every server transport attached to one
    /// runtime. Embedded calls do not acquire it.
    pub(crate) fn for_host() -> Self {
        let cores = std::thread::available_parallelism()
            .map(|parallelism| parallelism.get())
            .unwrap_or(1);
        let total = (2 * cores).clamp(8, 256);
        Self::new(cores.min(total), total.saturating_sub(cores))
    }

    pub(crate) fn new(active_max: usize, queued_max: usize) -> Self {
        assert!(
            active_max > 0,
            "execution admission active_max must be positive"
        );
        Self {
            inner: Arc::new(Inner {
                active_max,
                queued_max,
                queued: AtomicUsize::new(0),
                bulk_turn: Mutex::new(()),
                latency_turn: Mutex::new(()),
                semaphore: Arc::new(Semaphore::new(active_max)),
                bulk_semaphore: (active_max > 1).then(|| Arc::new(Semaphore::new(active_max - 1))),
            }),
        }
    }

    pub(crate) fn active_max(&self) -> usize {
        self.inner.active_max
    }

    pub(crate) fn active(&self) -> usize {
        self.inner
            .active_max
            .saturating_sub(self.inner.semaphore.available_permits())
    }

    pub(crate) fn queued_max(&self) -> usize {
        self.inner.queued_max
    }

    pub(crate) fn queued(&self) -> usize {
        self.inner.queued.load(Ordering::Acquire)
    }

    /// Acquire an execution slot. Tokio's semaphore preserves FIFO order among
    /// registered waiters. Cancellation is safe: dropping this future releases
    /// its queue accounting through [`QueueGuard`].
    pub(crate) async fn acquire(&self) -> Result<ExecutionPermit, ExecutionAdmissionError> {
        self.acquire_inner(false).await
    }

    /// Acquire the worker reserved for small latency-sensitive probes. Bulk
    /// work cannot occupy the final host slot when at least two slots exist.
    pub(crate) async fn acquire_latency(&self) -> Result<ExecutionPermit, ExecutionAdmissionError> {
        self.acquire_inner(true).await
    }

    pub(crate) fn try_acquire_classified(
        &self,
        latency_sensitive: bool,
    ) -> Option<ExecutionPermit> {
        let _turn = self.turn(latency_sensitive).try_lock().ok()?;
        let bulk_permit = if latency_sensitive {
            None
        } else if let Some(semaphore) = &self.inner.bulk_semaphore {
            Some(Arc::clone(semaphore).try_acquire_owned().ok()?)
        } else {
            None
        };
        let permit = Arc::clone(&self.inner.semaphore).try_acquire_owned().ok()?;
        Some(ExecutionPermit {
            _permit: permit,
            _bulk_permit: bulk_permit,
            wait: Duration::ZERO,
        })
    }

    pub(crate) async fn acquire_classified(
        &self,
        latency_sensitive: bool,
    ) -> Result<ExecutionPermit, ExecutionAdmissionError> {
        self.acquire_inner(latency_sensitive).await
    }

    async fn acquire_inner(
        &self,
        latency_sensitive: bool,
    ) -> Result<ExecutionPermit, ExecutionAdmissionError> {
        self.acquire_when_ready(latency_sensitive, std::future::ready(Ok(())))
            .await
            .map(|(permit, ())| permit)
    }

    fn turn(&self, latency_sensitive: bool) -> &Mutex<()> {
        if latency_sensitive && self.inner.bulk_semaphore.is_some() {
            &self.inner.latency_turn
        } else {
            &self.inner.bulk_turn
        }
    }

    /// Only the head of a class waits for a worker. The worker is ready
    /// before either execution semaphore can be touched. Dropping this
    /// future releases both the turn and any queue charge synchronously.
    pub(crate) async fn acquire_when_ready<T>(
        &self,
        latency_sensitive: bool,
        ready: impl std::future::Future<Output = Result<T, ExecutionAdmissionError>>,
    ) -> Result<(ExecutionPermit, T), ExecutionAdmissionError> {
        let started = Instant::now();
        let turn = self.turn(latency_sensitive);
        let mut queued = None;
        let _turn = match turn.try_lock() {
            Ok(turn) => turn,
            Err(_) => {
                queued = Some(QueueGuard::enter(Arc::clone(&self.inner))?);
                turn.lock().await
            }
        };
        let bulk = self
            .inner
            .bulk_semaphore
            .as_ref()
            .filter(|_| !latency_sensitive);
        if queued.is_none()
            && (self.inner.semaphore.available_permits() == 0
                || bulk.is_some_and(|s| s.available_permits() == 0))
        {
            queued = Some(QueueGuard::enter(Arc::clone(&self.inner))?);
        }
        let worker = ready.await?;

        let bulk_permit = if let Some(semaphore) = bulk {
            Some(Self::take(&self.inner, semaphore, &mut queued).await?)
        } else {
            None
        };
        let permit = Self::take(&self.inner, &self.inner.semaphore, &mut queued).await?;
        Ok((
            ExecutionPermit {
                _permit: permit,
                _bulk_permit: bulk_permit,
                wait: started.elapsed(),
            },
            worker,
        ))
    }

    async fn take(
        inner: &Arc<Inner>,
        semaphore: &Arc<Semaphore>,
        queued: &mut Option<QueueGuard>,
    ) -> Result<OwnedSemaphorePermit, ExecutionAdmissionError> {
        if let Ok(permit) = Arc::clone(semaphore).try_acquire_owned() {
            return Ok(permit);
        }
        if queued.is_none() {
            *queued = Some(QueueGuard::enter(Arc::clone(inner))?);
        }
        Arc::clone(semaphore)
            .acquire_owned()
            .await
            .map_err(|_| ExecutionAdmissionError::Closed)
    }
}

struct QueueGuard {
    inner: Arc<Inner>,
}

impl QueueGuard {
    fn enter(inner: Arc<Inner>) -> Result<Self, ExecutionAdmissionError> {
        inner
            .queued
            .try_update(Ordering::AcqRel, Ordering::Relaxed, |queued| {
                (queued < inner.queued_max).then_some(queued + 1)
            })
            .map_err(|_| ExecutionAdmissionError::QueueFull)?;
        Ok(Self { inner })
    }
}

impl Drop for QueueGuard {
    fn drop(&mut self) {
        self.inner.queued.fetch_sub(1, Ordering::Release);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::sync::Barrier;

    #[tokio::test]
    async fn worker_readiness_precedes_admission_without_reordering_peers() {
        use std::future::Future;
        use std::task::{Context, Waker};

        let admission = ExecutionAdmission::new(3, 1);
        let (ready, worker) = tokio::sync::oneshot::channel();
        let mut first = std::pin::pin!(admission.acquire_when_ready(false, async {
            worker.await.map_err(|_| ExecutionAdmissionError::Closed)
        }));
        let mut second = std::pin::pin!(admission.acquire());
        let mut cx = Context::from_waker(Waker::noop());
        assert!(first.as_mut().poll(&mut cx).is_pending());
        assert!(second.as_mut().poll(&mut cx).is_pending());
        assert_eq!(admission.active(), 0);
        assert_eq!(admission.queued(), 1);
        assert!(admission.try_acquire_classified(false).is_none());
        assert!(matches!(
            admission.acquire().await,
            Err(ExecutionAdmissionError::QueueFull)
        ));
        let latency = admission
            .try_acquire_classified(true)
            .expect("latency reserve");
        ready.send(42).unwrap();
        assert!(second.as_mut().poll(&mut cx).is_pending());
        let (first, id) = first.await.unwrap();
        assert_eq!(id, 42);
        let second = second.await.unwrap();
        assert_eq!(admission.active(), 3);
        assert_eq!(admission.queued(), 0);
        drop((first, second, latency));
        assert_eq!(admission.active(), 0);
    }

    #[tokio::test]
    async fn cancelling_worker_wait_advances_the_single_fifo() {
        use std::future::Future;
        use std::task::{Context, Waker};

        let admission = ExecutionAdmission::new(1, 2);
        let active = admission.acquire().await.unwrap();
        let mut first = Box::pin(admission.acquire_when_ready::<()>(false, std::future::pending()));
        let mut next = std::pin::pin!(admission.acquire_latency());
        let mut cx = Context::from_waker(Waker::noop());
        assert!(first.as_mut().poll(&mut cx).is_pending());
        assert!(next.as_mut().poll(&mut cx).is_pending());
        assert_eq!(admission.queued(), 2);
        drop(active);
        assert!(next.as_mut().poll(&mut cx).is_pending());
        assert_eq!(admission.active(), 0);
        assert!(admission.try_acquire_classified(true).is_none());
        drop(first);
        assert_eq!(admission.queued(), 1);
        let permit = next.await.unwrap();
        assert_eq!(admission.queued(), 0);
        drop(permit);
        assert_eq!(admission.active(), 0);
    }

    #[tokio::test]
    async fn failed_worker_does_not_strand_a_turn_or_a_permit() {
        let admission = ExecutionAdmission::new(1, 0);
        let failed = std::future::ready(Err::<(), _>(ExecutionAdmissionError::Closed));
        assert!(matches!(
            admission.acquire_when_ready(true, failed).await,
            Err(ExecutionAdmissionError::Closed)
        ));
        assert_eq!((admission.active(), admission.queued()), (0, 0));
        let permit = admission.try_acquire_classified(false).unwrap();
        assert!(matches!(
            admission.acquire_latency().await,
            Err(ExecutionAdmissionError::QueueFull)
        ));
        drop(permit);
    }

    #[tokio::test]
    async fn waiter_acquires_after_active_permit_releases() {
        let admission = ExecutionAdmission::new(1, 2);
        let first = admission.acquire().await.expect("first execution slot");
        assert_eq!(admission.active(), 1);

        let waiter_admission = admission.clone();
        let waiter = tokio::spawn(async move { waiter_admission.acquire().await });
        tokio::task::yield_now().await;
        assert_eq!(admission.queued(), 1);

        drop(first);
        let second = waiter
            .await
            .expect("waiter task")
            .expect("queued execution slot");
        assert_eq!(admission.queued(), 0);
        assert_eq!(admission.active(), 1);
        drop(second);
        assert_eq!(admission.active(), 0);
    }

    #[tokio::test]
    async fn queue_capacity_is_hard_bounded() {
        let admission = ExecutionAdmission::new(1, 1);
        let active = admission.acquire().await.expect("active slot");

        let waiter_admission = admission.clone();
        let waiter = tokio::spawn(async move { waiter_admission.acquire().await });
        tokio::task::yield_now().await;
        assert_eq!(admission.queued(), 1);
        assert!(matches!(
            admission.acquire().await,
            Err(ExecutionAdmissionError::QueueFull)
        ));

        waiter.abort();
        let _ = waiter.await;
        assert_eq!(admission.queued(), 0);
        drop(active);
    }

    #[tokio::test]
    async fn cancellation_releases_queue_accounting() {
        let admission = ExecutionAdmission::new(1, 1);
        let active = admission.acquire().await.expect("active slot");
        let waiter_admission = admission.clone();
        let waiter = tokio::spawn(async move { waiter_admission.acquire().await });
        tokio::task::yield_now().await;
        assert_eq!(admission.queued(), 1);

        waiter.abort();
        let _ = waiter.await;
        assert_eq!(admission.queued(), 0);
        drop(active);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn active_work_never_exceeds_configured_workers() {
        let admission = ExecutionAdmission::new(2, 6);
        let barrier = Arc::new(Barrier::new(9));
        let active = Arc::new(AtomicUsize::new(0));
        let active_high_water = Arc::new(AtomicUsize::new(0));
        let mut tasks = Vec::new();

        for _ in 0..8 {
            let admission = admission.clone();
            let barrier = Arc::clone(&barrier);
            let active = Arc::clone(&active);
            let active_high_water = Arc::clone(&active_high_water);
            tasks.push(tokio::spawn(async move {
                barrier.wait().await;
                let _permit = admission.acquire_latency().await.expect("execution slot");
                let now = active.fetch_add(1, Ordering::AcqRel) + 1;
                active_high_water.fetch_max(now, Ordering::Relaxed);
                tokio::task::yield_now().await;
                active.fetch_sub(1, Ordering::Release);
            }));
        }

        barrier.wait().await;
        for task in tasks {
            task.await.expect("worker task");
        }
        assert_eq!(active_high_water.load(Ordering::Relaxed), 2);
        assert_eq!(admission.active(), 0);
        assert_eq!(admission.queued(), 0);
    }

    #[tokio::test]
    async fn bulk_waiters_share_fifo_order_without_occupying_latency_reserve() {
        use std::future::Future;
        use std::task::{Context, Waker};

        let admission = ExecutionAdmission::new(3, 3);
        let first = admission.acquire().await.expect("first bulk slot");
        let second = admission.acquire().await.expect("second bulk slot");
        assert_eq!(admission.active(), 2);

        // Register both waiters in a known order, independently of task scheduling.
        let peer = admission.clone();
        let mut earlier = std::pin::pin!(peer.acquire());
        let mut later = std::pin::pin!(admission.acquire());
        let mut cx = Context::from_waker(Waker::noop());
        assert!(earlier.as_mut().poll(&mut cx).is_pending());
        assert!(later.as_mut().poll(&mut cx).is_pending());
        assert_eq!(admission.queued(), 2);

        let latency = admission
            .acquire_latency()
            .await
            .expect("reserved latency slot");
        assert_eq!(admission.active(), 3);
        drop(latency);
        assert_eq!(admission.active(), 2);
        assert!(earlier.as_mut().poll(&mut cx).is_pending());

        drop(first);
        // Poll the later waiter first. It cannot steal the earlier waiter's slot.
        assert!(later.as_mut().poll(&mut cx).is_pending());
        let third = earlier.await.expect("third bulk slot");
        assert_eq!(peer.queued(), 1);
        drop(second);
        let fourth = later.await.expect("fourth bulk slot");
        assert_eq!(admission.queued(), 0);
        drop(third);
        drop(fourth);
        assert_eq!(admission.active(), 0);
    }
}
