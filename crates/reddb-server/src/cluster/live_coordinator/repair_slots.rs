use std::collections::BTreeSet;
use std::future::Future;
use std::time::Duration;

use parking_lot::Mutex;
use tokio::sync::oneshot;

#[derive(Default)]
pub(super) struct RepairSlots {
    last_pass: Mutex<(u64, BTreeSet<String>)>,
    handoff: Mutex<Option<oneshot::Sender<oneshot::Sender<()>>>>,
    // Bound work even when a background repair fails and the next tick retries.
    #[cfg(test)]
    pub(super) pass_budget: Mutex<Option<usize>>,
}

impl RepairSlots {
    pub(super) fn start_pass(&self, now_ms: u64, live: &BTreeSet<String>) -> bool {
        let mut last = self.last_pass.lock();
        // A returning data member can repair quorum immediately. The
        // per-mirror stall deadline and the active-pass guard still apply.
        if now_ms.saturating_sub(last.0) < 250 && last.1 == *live {
            return false;
        }
        #[cfg(test)]
        if *self.pass_budget.lock() == Some(0) {
            return false;
        }
        last.0 = now_ms;
        if last.1 != *live {
            last.1.clone_from(live);
        }
        true
    }

    pub(super) async fn run<T: Clone, F: Future<Output = ()>>(
        &self,
        repairs: Vec<T>,
        full_cluster: bool,
        urgent: impl Fn(&T) -> bool,
        transfer: impl Fn(T) -> F,
    ) {
        #[cfg(test)]
        if let Some(remaining) = self.pass_budget.lock().as_mut() {
            *remaining -= usize::from(!repairs.is_empty());
        }
        let queue = Mutex::new(repairs);
        let (queue, urgent, transfer) = (&queue, &urgent, &transfer);
        let worker = |urgent_only: bool| async move {
            loop {
                let next = {
                    let mut queue = queue.lock();
                    if queue.is_empty() {
                        break;
                    }
                    let index = match queue.iter().position(urgent) {
                        Some(index) => index,
                        None if urgent_only => break,
                        None => 0,
                    };
                    queue.remove(index)
                };
                transfer(next).await;
            }
        };
        let (done, mut finished) = oneshot::channel::<()>();
        let background = async {
            // A priority queue alone starts background copies as soon as the
            // last urgent repair is dequeued, while its publication is in flight.
            if !full_cluster {
                let blocked: Vec<_> = queue.lock().iter().filter(|r| urgent(r)).cloned().collect();
                tokio::join!(worker(true), worker(true), worker(true), worker(true));
                // The owner still has to observe the new catalog and commit
                // the waiting batch. Yield only background work, at most one
                // reconciliation interval, even if a remote hint goes stale.
                if !queue.lock().is_empty() {
                    let _ = tokio::time::timeout(Duration::from_millis(250), async {
                        while blocked.iter().any(urgent) && !queue.lock().iter().any(urgent) {
                            tokio::time::sleep(Duration::from_millis(10)).await;
                        }
                    })
                    .await;
                }
            }
            // In a degraded cluster reserve the extra two slots for work
            // blocking actual writes. Never boost unrelated background copies.
            tokio::join!(
                worker(false),
                worker(false),
                worker(!full_cluster),
                worker(!full_cluster)
            );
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
                        .position(urgent)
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

    #[test]
    fn new_data_member_wakes_repair_without_bypassing_the_next_interval() {
        let slots = RepairSlots::default();
        let mut live = BTreeSet::from(["a".to_owned(), "b".to_owned()]);
        assert!(slots.start_pass(1250, &live));
        assert!(!slots.start_pass(1370, &live));
        live.insert("c".to_owned());
        assert!(slots.start_pass(1370, &live));
        assert!(!slots.start_pass(1619, &live));
        assert!(slots.start_pass(1620, &live));
        live.remove("b");
        live.insert("d".to_owned());
        assert!(slots.start_pass(1621, &live));
    }

    #[tokio::test]
    async fn degraded_cluster_uses_spare_slots_only_for_blocked_writes() {
        for (urgent, expected) in [(0, 2), (4, 4)] {
            let slots = RepairSlots::default();
            let started = &Mutex::new(Vec::new());
            let run = slots.run(
                vec![0, 1, 2, 3, 4, 5],
                false,
                |&id| id >= 6 - urgent,
                |id| async move {
                    started.lock().push(id);
                    std::future::pending::<()>().await;
                },
            );
            tokio::pin!(run);
            tokio::select! {
                biased;
                _ = &mut run => panic!("transfers should still be in flight"),
                _ = std::future::ready(()) => {}
            }
            let ids = started.lock();
            assert_eq!(ids.len(), expected);
            assert!(ids.iter().all(|&id| urgent == 0 || id >= 6 - urgent));
        }
    }

    #[tokio::test]
    async fn degraded_cluster_drains_blocking_repairs_before_background_copies() {
        let slots = RepairSlots::default();
        let started = &Mutex::new(Vec::new());
        let release = &tokio::sync::Notify::new();
        let run = slots.run(
            vec![2, 5, 6, 9, 11],
            false,
            |&id| matches!(id, 5 | 9 | 11),
            |id| async move {
                started.lock().push(id);
                if id == 5 {
                    release.notified().await;
                }
            },
        );
        tokio::pin!(run);
        tokio::select! {
            biased;
            _ = &mut run => panic!("range 5 is still awaiting publication"),
            _ = std::future::ready(()) => {}
        }
        // The fast repairs finished, but range 5 still blocks the batch.
        assert_eq!(*started.lock(), [5, 9, 11]);
        release.notify_one();
        tokio::time::timeout(Duration::from_secs(5), run)
            .await
            .unwrap();
        let mut ids = started.lock();
        ids.sort_unstable();
        assert_eq!(*ids, [2, 5, 6, 9, 11]);
    }

    #[tokio::test]
    async fn degraded_cluster_gives_the_unblocked_batch_time_to_ack() {
        let slots = RepairSlots::default();
        let waiting = &AtomicBool::new(true);
        let started = &Mutex::new(Vec::new());
        let run = slots.run(
            vec![2, 5],
            false,
            |&id| id == 5 && waiting.load(Ordering::Relaxed),
            |id| {
                started.lock().push(id);
                std::future::ready(())
            },
        );
        tokio::pin!(run);
        tokio::select! {
            biased;
            _ = &mut run => panic!("background copy started before the batch could resume"),
            _ = std::future::ready(()) => {}
        }
        assert_eq!(*started.lock(), [5]);
        waiting.store(false, Ordering::Relaxed);
        run.await;
        assert_eq!(*started.lock(), [5, 2]);
    }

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
