use reddb::replication::commit_waiter::{AwaitOutcome, CommitWaiter};
use std::sync::Arc;
use std::time::Duration;

#[test]
fn ack_n_times_out_when_no_replica_acks() {
    let w = CommitWaiter::new();
    let outcome = w.await_acks(100, 1, Duration::from_millis(20));
    match outcome {
        AwaitOutcome::TimedOut { observed, required } => {
            assert_eq!(observed, 0);
            assert_eq!(required, 1);
        }
        other => panic!("{other:?}"),
    }
    let (reached, timed_out, _, last_micros) = w.metrics_snapshot();
    assert_eq!(reached, 0);
    assert_eq!(timed_out, 1);
    assert!(last_micros > 0);
}

#[test]
fn late_ack_does_not_retroactively_unblock_prior_waiter() {
    let w = Arc::new(CommitWaiter::new());
    let w1 = Arc::clone(&w);
    let r1 = std::thread::spawn(move || w1.await_acks(50, 1, Duration::from_millis(20)));
    let outcome1 = r1.join().expect("");
    w.record_replica_ack("late-replica", 50);
    assert!(matches!(
        outcome1,
        AwaitOutcome::TimedOut {
            observed: 0,
            required: 1
        }
    ));
    let outcome2 = w.await_acks(50, 1, Duration::from_millis(20));
    assert_eq!(outcome2, AwaitOutcome::Reached(1));

    let (reached, timed_out, _, _) = w.metrics_snapshot();
    assert_eq!(reached, 1);
    assert_eq!(timed_out, 1);
}

#[test]
fn ack_n_requires_distinct_replicas_not_duplicate_acks() {
    let w = CommitWaiter::new();
    w.record_replica_ack("solo", 100);
    w.record_replica_ack("solo", 100);
    w.record_replica_ack("solo", 100);
    let outcome = w.await_acks(100, 2, Duration::from_millis(20));
    match outcome {
        AwaitOutcome::TimedOut { observed, required } => {
            assert_eq!(observed, 1);
            assert_eq!(required, 2);
        }
        other => panic!("{other:?}"),
    }
}
