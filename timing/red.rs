
/// Writes one short record for each number, 512 with one call.
fn append_short_records(primary: &PrimaryReplication, lsns: std::ops::RangeInclusive<u64>) {
    let (mut first, last) = (*lsns.start(), *lsns.end());
    while first <= last {
        let end = last.min(first + 511);
        let mut records: Vec<_> = (first..=end).map(|lsn| (lsn, vec![7; 300])).collect();
        primary
            .try_append_logical_records(&mut records)
            .expect("append");
        first = end + 1;
    }
}

/// A replica comes back and confirms, and the log is long. Writers go on while
/// the half that another confirmation has to wait for is copied (B-1097).
#[test]
fn writers_do_not_wait_for_the_cleanup_of_a_long_log() {
    use crate::storage::unified::UnifiedStore;
    use std::time::{Duration, Instant};

    let directory = tempfile::tempdir().expect("folder");
    let path = directory.path().join("data.rdb");
    let config = crate::replication::ReplicationConfig::primary();
    let store = Arc::new(UnifiedStore::open(&path).expect("store"));
    let open = || {
        PrimaryReplication::new_with_store(Some(&path), &config, Arc::clone(&store))
            .expect("primary")
    };
    let mut last = 200_000;
    let removable = 110_000 - 1_024;

    let primary = open();
    primary.register_replica("back".to_string());
    append_short_records(&primary, 1..=last);
    primary.ack_replica_lsn("back", 110_000, 110_000);
    let (mut longest, mut written) = (Duration::ZERO, 0);
    let took = std::thread::scope(|scope| {
        let running = scope.spawn(|| {
            let started = Instant::now();
            let removed = primary.maybe_prune_logical_wal_spool(&[]).expect("cleanup");
            assert_eq!(removed, Some(removable));
            started.elapsed()
        });
        while !running.is_finished() {
            let started = Instant::now();
            drop(store.vault_publication_lock.lock());
            assert_eq!(primary.current_logical_lsn(), last);
            last += 1;
            append_short_records(&primary, last..=last);
            longest = longest.max(started.elapsed());
            written += 1;
            std::thread::sleep(Duration::from_micros(200));
        }
        running.join().expect("cleanup")
    });
    println!("longest wait {longest:?}, cleanup {took:?}, {written} records meanwhile");
    drop(primary);

    let primary = open();
    let spool = primary.logical_wal_spool.as_ref().expect("log file");
    let kept = spool.read_since(0, usize::MAX).expect("records");
    assert!(kept
        .into_iter()
        .map(|(lsn, _)| lsn)
        .eq(removable + 1..=last));
    assert!(longest < took / 4, "{longest:?} of {took:?}");
}
