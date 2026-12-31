use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::mpsc::{sync_channel, SyncSender, TrySendError};
use std::sync::Arc;

use tokio::sync::oneshot;
use tonic::Status;

use super::SupervisorNode;

const QUEUE_CAPACITY: usize = 8;
type ElectionJob = Box<dyn FnOnce(&SupervisorNode) + Send>;
pub(super) type ElectionQueue = SyncSender<ElectionJob>;

impl SupervisorNode {
    pub(crate) async fn run_election_rpc<T: Send + 'static>(
        self: &Arc<Self>,
        run: impl FnOnce(&Self) -> T + Send + 'static,
    ) -> Result<T, Status> {
        let (reply, result) = oneshot::channel();
        let stopped = self.election_stopped.notified();
        let runtime = tokio::runtime::Handle::current();
        self.enqueue_election_rpc(Box::new(move |node| {
            if reply.is_closed() {
                return;
            }
            let _guard = runtime.enter();
            let _ = reply.send(run(node));
        }))?;
        let response = tokio::select! {
            biased;
            response = result => response,
            _ = stopped => return Err(Status::unavailable("supervisor node stopped")),
        };
        response.map_err(|_| {
            if self.is_stopped() {
                Status::unavailable("supervisor node stopped")
            } else {
                Status::internal("supervisor election task failed")
            }
        })
    }

    fn enqueue_election_rpc(self: &Arc<Self>, job: ElectionJob) -> Result<(), Status> {
        let mut slot = self.election_queue.lock();
        if self.is_stopped() {
            return Err(Status::unavailable("supervisor node stopped"));
        }
        let queue = match &*slot {
            Some(queue) => queue,
            None => {
                let (queue, jobs) = sync_channel::<ElectionJob>(QUEUE_CAPACITY);
                let node = Arc::downgrade(self);
                std::thread::Builder::new()
                    .name("red-election".into())
                    .stack_size(crate::utils::BACKGROUND_THREAD_STACK_BYTES)
                    .spawn(move || {
                        for job in jobs {
                            let Some(node) = node.upgrade() else { break };
                            if node.is_stopped() {
                                break;
                            }
                            let _ = catch_unwind(AssertUnwindSafe(|| job(&node)));
                        }
                    })
                    .map_err(|err| Status::unavailable(format!("start election worker: {err}")))?;
                slot.insert(queue)
            }
        };
        match queue.try_send(job) {
            Ok(()) => Ok(()),
            Err(TrySendError::Full(_)) => Err(Status::resource_exhausted("election queue full")),
            Err(TrySendError::Disconnected(_)) => {
                slot.take();
                Err(Status::unavailable("election worker stopped"))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Duration;

    use futures_util::poll;
    use reddb_file::DurableControlPlaneKind;
    use reddb_grpc_proto::supervisor::red_db_supervisor_server::RedDbSupervisor;
    use reddb_grpc_proto::supervisor::{
        SupervisorControlPlaneEntry, SupervisorHeartbeatRequest, SupervisorVoteRequest,
    };
    use tokio::time::timeout;
    use tonic::{Code, Request};

    use super::*;
    use crate::grpc::GrpcSupervisorService;
    use crate::replication::supervisor::{SupervisorConfig, SupervisorMode, SupervisorPeer};
    use crate::replication::FailoverProfile;

    const WATCHDOG: Duration = Duration::from_secs(5);

    fn witness() -> (tempfile::TempDir, Arc<SupervisorNode>) {
        let dir = tempfile::tempdir().expect("witness directory");
        let config = SupervisorConfig::from_failover_profile(
            "witness",
            "http://witness:5001",
            vec![
                SupervisorPeer::witness("witness", "http://witness:5001"),
                SupervisorPeer::data("leader", "http://leader:5002"),
            ],
            FailoverProfile::AGGRESSIVE,
        )
        .with_mode(SupervisorMode::ShardedCluster)
        .with_shared_secret("test-token");
        let node = SupervisorNode::new_witness_with_inventory(
            dir.path(),
            config,
            Some("test-inventory".into()),
        )
        .expect("open witness");
        (dir, node)
    }

    #[test]
    fn authenticated_heartbeat_and_vote_bypass_saturated_blocking_pool() {
        let (_dir, node) = witness();
        let service = GrpcSupervisorService::new(Arc::clone(&node));
        let runtime = tokio::runtime::Builder::new_current_thread()
            .max_blocking_threads(1)
            .enable_time()
            .build()
            .expect("single blocking worker");
        runtime.block_on(async {
            let (started, ready) = oneshot::channel();
            let (release, hold) = oneshot::channel::<()>();
            let busy = tokio::task::spawn_blocking(move || {
                started.send(()).expect("signal blocking worker occupied");
                let _ = hold.blocking_recv();
            });
            ready.await.expect("blocking worker occupied");
            let result = timeout(WATCHDOG, async {
                let heartbeat = node.decorate_outbound(SupervisorHeartbeatRequest {
                    leader_id: "leader".into(),
                    term: 1,
                    commit_watermark: 42,
                    control_plane_entries: vec![SupervisorControlPlaneEntry {
                        index: 1,
                        term: 1,
                        kind: DurableControlPlaneKind::OwnershipTransition.as_u8().into(),
                        payload: vec![1],
                    }],
                    control_plane_commit_index: 1,
                    ..Default::default()
                });
                let reply = service
                    .heartbeat(heartbeat)
                    .await
                    .expect("heartbeat")
                    .into_inner();
                assert!(reply.accepted);
                assert_eq!(reply.peer_control_plane_last_index, 1);
                let mut vote = node.decorate_outbound(SupervisorVoteRequest {
                    candidate_id: "leader".into(),
                    term: 2,
                    last_log_lsn: 42,
                    ..Default::default()
                });
                vote.metadata_mut()
                    .insert("x-reddb-control-tip", "1/1".parse().expect("tip"));
                let reply = service.request_vote(vote).await.expect("vote").into_inner();
                assert!(reply.granted, "{}", reply.refusal_reason);
                assert_eq!(reply.voted_for, "leader");
                assert_eq!(reply.voter_term, 2);
                let stale = node.decorate_outbound(SupervisorHeartbeatRequest {
                    leader_id: "leader".into(),
                    term: 1,
                    ..Default::default()
                });
                let reply = service
                    .heartbeat(stale)
                    .await
                    .expect("stale heartbeat")
                    .into_inner();
                assert!(!reply.accepted);
                assert_eq!(reply.peer_term, 2);
            })
            .await;
            assert!(!busy.is_finished());
            drop(release);
            busy.await.expect("release blocking worker");
            result.expect("election RPCs waited for the shared blocking pool");
        });
    }

    #[tokio::test]
    async fn unauthenticated_election_rpcs_do_not_start_a_worker() {
        let (_dir, node) = witness();
        let service = GrpcSupervisorService::new(Arc::clone(&node));
        let mut heartbeat = node.decorate_outbound(SupervisorHeartbeatRequest::default());
        heartbeat.metadata_mut().remove("authorization");
        let denied = service
            .heartbeat(heartbeat)
            .await
            .expect_err("missing token");
        assert_eq!(denied.code(), Code::PermissionDenied);
        let denied = service
            .request_vote(Request::new(SupervisorVoteRequest::default()))
            .await
            .expect_err("missing inventory");
        assert_eq!(denied.code(), Code::PermissionDenied);
        assert!(node.election_queue.lock().is_none());
    }

    #[tokio::test]
    async fn election_worker_bounds_queue_skips_cancelled_jobs_and_survives_panic() {
        let (_dir, node) = witness();
        let (started, ready) = oneshot::channel();
        let (release, hold) = oneshot::channel::<()>();
        let mut active = Box::pin(node.run_election_rpc(move |_| {
            started
                .send(std::thread::current().id())
                .expect("worker id");
            let _ = hold.blocking_recv();
        }));
        assert!(poll!(&mut active).is_pending());
        let worker = timeout(WATCHDOG, ready)
            .await
            .expect("start worker")
            .expect("worker id");
        assert_ne!(worker, std::thread::current().id());
        let ran = Arc::new(AtomicBool::new(false));
        for _ in 1..QUEUE_CAPACITY {
            let ran = Arc::clone(&ran);
            let mut cancelled =
                Box::pin(node.run_election_rpc(move |_| ran.store(true, Ordering::Release)));
            assert!(poll!(&mut cancelled).is_pending());
        }
        let mut next = Box::pin(node.run_election_rpc(|_| std::thread::current().id()));
        assert!(poll!(&mut next).is_pending());
        let mut overflow = Box::pin(node.run_election_rpc(|_| ()));
        let std::task::Poll::Ready(Err(full)) = poll!(&mut overflow) else {
            panic!("a full queue must reject work immediately");
        };
        assert_eq!(full.code(), Code::ResourceExhausted);
        drop(release);
        active.await.expect("release worker");
        assert_eq!(next.await.expect("next job"), worker);
        assert!(!ran.load(Ordering::Acquire));

        let failed = node
            .run_election_rpc::<()>(|_| panic!("test handler panic"))
            .await
            .expect_err("handler panic");
        assert_eq!(failed.code(), Code::Internal);
        let reused = node
            .run_election_rpc(|_| std::thread::current().id())
            .await
            .expect("reuse worker");
        assert_eq!(reused, worker);
    }

    #[tokio::test]
    async fn election_worker_exits_on_stop_or_last_node_drop() {
        thread_local! {
            static LIFETIME: Cell<Option<oneshot::Sender<()>>> = const { Cell::new(None) };
        }
        for explicit_stop in [true, false] {
            let (_dir, node) = witness();
            let (lifetime, exited) = oneshot::channel();
            node.run_election_rpc(move |_| LIFETIME.set(Some(lifetime)))
                .await
                .expect("install worker exit probe");
            if explicit_stop {
                let (started, ready) = oneshot::channel();
                let (release, hold) = oneshot::channel::<()>();
                node.enqueue_election_rpc(Box::new(move |_| {
                    started.send(()).expect("signal occupied worker");
                    let _ = hold.blocking_recv();
                }))
                .expect("occupy worker");
                ready.await.expect("occupied worker");
                let mut queued = Box::pin(node.run_election_rpc(|_| ()));
                assert!(poll!(&mut queued).is_pending());
                node.stop();
                let discarded = timeout(WATCHDOG, queued)
                    .await
                    .expect("discard queued work")
                    .expect_err("queued job ran after stop");
                assert_eq!(discarded.code(), Code::Unavailable);
                drop(release);
                let stopped = node
                    .run_election_rpc(|_| ())
                    .await
                    .expect_err("node stopped");
                assert_eq!(stopped.code(), Code::Unavailable);
            } else {
                drop(node);
            }
            timeout(WATCHDOG, exited)
                .await
                .expect("worker still alive")
                .expect_err("worker drops the sender on thread exit");
        }
    }
}
