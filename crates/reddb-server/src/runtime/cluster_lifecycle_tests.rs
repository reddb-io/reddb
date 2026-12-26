use super::RedDBRuntime;
use crate::cluster::{ClusterConfig, LiveClusterCoordinator};
use crate::replication::supervisor::{
    SupervisorConfig, SupervisorMode, SupervisorNode, SupervisorPeer,
};
use crate::replication::FailoverProfile;
use std::sync::Arc;
use std::time::Duration;

fn coordinator(rt: &RedDBRuntime) -> Arc<LiveClusterCoordinator> {
    let addr = "http://127.0.0.1:19991";
    let config = SupervisorConfig::from_failover_profile(
        "n1",
        addr,
        vec![SupervisorPeer::data("n1", addr)],
        FailoverProfile::AGGRESSIVE,
    )
    .with_mode(SupervisorMode::ShardedCluster);
    LiveClusterCoordinator::new(
        ClusterConfig::new("lifecycle", "n1", addr, "", "", vec![]),
        SupervisorNode::new_data(rt.clone(), config),
    )
}

// A recursive write lock must fail the case without hanging the test process.
fn bounded(check: fn(&RedDBRuntime)) {
    let (done, finished) = std::sync::mpsc::channel();
    let worker = std::thread::spawn(move || {
        let options = crate::RedDBOptions::in_memory().with_background_work(false);
        let rt = RedDBRuntime::with_options(options).unwrap();
        check(&rt);
        drop(rt);
        done.send(()).unwrap();
    });
    if let Err(std::sync::mpsc::RecvTimeoutError::Timeout) =
        finished.recv_timeout(Duration::from_secs(10))
    {
        panic!("coordinator lifecycle exceeded 10 seconds");
    }
    worker.join().unwrap();
}

#[test]
fn last_owner_detach_releases_coordinator_and_supervisor() {
    bounded(|rt| {
        let current = coordinator(rt);
        let weak = Arc::downgrade(&current);
        let owner = Arc::downgrade(current.supervisor());
        rt.attach_cluster_coordinator(current);
        assert!(rt.has_cluster_coordinator());
        rt.detach_cluster_coordinator();
        assert!(!rt.has_cluster_coordinator());
        assert!(rt.cluster_coordinator().is_none());
        assert!(weak.upgrade().is_none());
        assert!(owner.upgrade().is_none());
    });
}

#[test]
fn replacement_survives_displaced_drop_and_delayed_stop() {
    bounded(|rt| {
        let first = coordinator(rt);
        let released = Arc::downgrade(first.supervisor());
        rt.attach_cluster_coordinator(first);

        let second = coordinator(rt);
        let stale = Arc::clone(second.supervisor());
        rt.attach_cluster_coordinator(Arc::clone(&second));
        assert!(released.upgrade().is_none());
        assert!(rt.has_cluster_coordinator());
        assert!(Arc::ptr_eq(&rt.cluster_coordinator().unwrap(), &second));
        drop(second);

        let current = coordinator(rt);
        rt.attach_cluster_coordinator(Arc::clone(&current));
        stale.stop();
        drop(stale);
        assert!(rt.has_cluster_coordinator());
        assert!(Arc::ptr_eq(&rt.cluster_coordinator().unwrap(), &current));

        current.supervisor().stop();
        assert!(!rt.has_cluster_coordinator());
        assert!(rt.cluster_coordinator().is_none());
    });
}
