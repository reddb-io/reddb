use std::future::Future;
use std::time::Duration;

use parking_lot::Mutex;
use tokio::sync::oneshot;

#[derive(Default)]
pub(super) struct RepairSlots {
    handoff: Mutex<Option<oneshot::Sender<oneshot::Sender<()>>>>,
}

impl RepairSlots {
    pub(super) async fn run<T, F: Future<Output = ()>>(
        &self,
        repairs: Vec<T>,
        full_cluster: bool,
        urgent: impl Fn(&T) -> bool,
        transfer: impl Fn(T) -> F,
    ) {
        let queue = Mutex::new(repairs);
        let worker = || async {
            loop {
                let next = {
                    let mut queue = queue.lock();
                    if queue.is_empty() {
                        break;
                    }
                    let index = queue.iter().position(&urgent).unwrap_or(0);
                    queue.remove(index)
                };
                transfer(next).await;
            }
        };
        let (done, mut finished) = oneshot::channel::<()>();
        let background = async {
            if full_cluster {
                tokio::join!(worker(), worker(), worker(), worker());
            } else {
                tokio::join!(worker(), worker());
            }
            drop(done);
        };
        // Only one transfer can lend its slot. The urgent transfer runs to
        // completion even if the lender's bounded pause expires or it disconnects.
        let priority = async {
            loop {
                let (offer, take) = oneshot::channel();
                *self.handoff.lock() = Some(offer);
                let resume = tokio::select! {
                    _ = &mut finished => break,
                    Ok(resume) = take => resume,
                };
                let next = {
                    let mut queue = queue.lock();
                    queue
                        .iter()
                        .position(&urgent)
                        .map(|index| queue.remove(index))
                };
                if let Some(next) = next {
                    tracing::info!(target: "reddb::cluster", "repair yielded to waiting live WAL");
                    transfer(next).await;
                }
                drop(resume);
            }
            self.handoff.lock().take();
        };
        tokio::join!(biased; priority, background);
    }

    // Called before the next RPC block, never under a storage or range lock.
    pub(super) async fn yield_block(&self) {
        let Some(offer) = self.handoff.lock().take() else {
            return;
        };
        let (resume, wait) = oneshot::channel();
        if offer.send(resume).is_ok() {
            let _ = tokio::time::timeout(Duration::from_millis(250), wait).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, Ordering};
    use tokio::sync::Barrier;

    #[tokio::test]
    async fn blocked_wal_gets_a_turn_before_both_transfers_finish() {
        let slots = RepairSlots::default();
        let started = &Barrier::new(2);
        let waiting = &AtomicBool::new(false);
        let completed = &Mutex::new(Vec::new());
        let released = &tokio::sync::Notify::new();
        let gate = &slots;
        slots
            .run(
                vec![1, 2, 3, 4],
                false,
                |&id| id == 4 && waiting.load(Ordering::Relaxed),
                |id| async move {
                    if id <= 2 {
                        started.wait().await;
                        if id == 1 {
                            waiting.store(true, Ordering::Relaxed);
                            gate.yield_block().await;
                            released.notify_one();
                        } else {
                            released.notified().await;
                        }
                    }
                    completed.lock().push(id);
                },
            )
            .await;
        let mut order = completed.lock();
        assert_eq!(order[0], 4, "{order:?}");
        order.sort_unstable();
        assert_eq!(*order, [1, 2, 3, 4]);
    }

    #[tokio::test]
    async fn a_slow_urgent_transfer_does_not_starve_or_get_cancelled() {
        let slots = &RepairSlots::default();
        let started = &Barrier::new(2);
        let waiting = &AtomicBool::new(false);
        let completed = &Mutex::new(Vec::new());
        let stalled = &tokio::sync::Notify::new();
        let resume = &tokio::sync::Notify::new();
        let run = slots.run(
            vec![1, 2, 3],
            false,
            |&id| id == 3 && waiting.load(Ordering::Relaxed),
            |id| async move {
                match id {
                    1 => {
                        started.wait().await;
                        waiting.store(true, Ordering::Relaxed);
                        slots.yield_block().await;
                        resume.notify_one();
                        stalled.notify_one();
                    }
                    2 => {
                        started.wait().await;
                        stalled.notified().await;
                    }
                    3 => resume.notified().await,
                    _ => unreachable!(),
                }
                completed.lock().push(id);
            },
        );
        tokio::time::timeout(Duration::from_secs(5), run)
            .await
            .unwrap();
        assert_eq!(completed.lock()[0], 1);
        completed.lock().sort_unstable();
        assert_eq!(*completed.lock(), [1, 2, 3]);
        assert!(slots.handoff.lock().is_none());
    }
}
