"""b1071.py REPO: put the test for B-1071 into mvcc_maintenance.rs."""
import sys
p = sys.argv[1] + "/crates/reddb-server/src/runtime/mvcc_maintenance.rs"
s = open(p, newline="").read().replace("\r\n", "\n")
anchor = '''    /// A load passes the rows a delta takes long before a checkpoint is due
    /// by time or memory, and that checkpoint then copied the whole table with
    /// every writer waiting.
    #[test]
    fn a_load_into_a_large_table_checkpoints_by_volume_and_never_copies_it() {
'''
assert s.count(anchor) == 1
test = '''    /// Statements look only at tables above `MAINTENANCE_PACED_FROM_ROWS`
    /// rows. A table whose last checkpoint came before that size, and that
    /// changed more rows than the list holds on the way to it, was never due
    /// again: its log grew until memory ended it.
    #[test]
    fn a_table_that_grew_past_the_list_of_changed_rows_is_saved_again() {
        use crate::storage::unified::segment::CHECKPOINT_MUTATIONS_MAX;
        use crate::storage::unified::store::MAINTENANCE_PACED_FROM_ROWS;
        const FIRST: usize = 12_500;
        let directory = tempfile::tempdir().unwrap();
        let runtime = RedDBRuntime::with_options(
            RedDBOptions::persistent(directory.path().join("grown.rdb"))
                .with_memory_budget(1024 * 1024 * 1024)
                .with_bounded_disk_residency(true),
        )
        .unwrap();
        runtime
            .execute_query("CREATE TABLE grown (id INTEGER PRIMARY KEY, n INTEGER)")
            .unwrap();
        let store = runtime.db().store();
        let mut total = 0;
        let mut longest = std::time::Duration::ZERO;
        let mut insert = |rows: usize| {
            let values = (total..total + rows)
                .map(|id| format!("({id}, 1)"))
                .collect::<Vec<_>>()
                .join(",");
            store.reset_delta_sample_clock_for_test();
            let started = std::time::Instant::now();
            runtime
                .execute_query(&format!("INSERT INTO grown (id, n) VALUES {values}"))
                .unwrap();
            longest = longest.max(started.elapsed());
            total += rows;
            total
        };
        insert(FIRST);
        runtime.checkpoint().unwrap();

        let past = (MAINTENANCE_PACED_FROM_ROWS as usize).max(FIRST + CHECKPOINT_MUTATIONS_MAX);
        let mut log = 0;
        let mut saved_at = None;
        let mut large_since = None;
        while saved_at.is_none() {
            let rows = insert(if large_since.is_none() { 500 } else { 10 });
            let now = store.wal_bytes();
            if now < log / 2 {
                saved_at = Some(rows);
            }
            log = log.max(now);
            if rows > past + 1_000 {
                let since = *large_since.get_or_insert_with(std::time::Instant::now);
                assert!(
                    since.elapsed() < std::time::Duration::from_secs(60),
                    "no checkpoint in 60 seconds: {rows} rows, {log} bytes of log"
                );
                std::thread::sleep(std::time::Duration::from_millis(20));
            }
        }
        eprintln!("saved at {saved_at:?} rows, {log} bytes of log, longest statement {longest:?}");
        let result = runtime
            .execute_query("SELECT COUNT(*) AS n FROM grown")
            .unwrap();
        assert_eq!(
            result.result.records[0].get("n").unwrap().display_string(),
            saved_at.unwrap().to_string()
        );
    }

'''
open(p, "w", newline="").write(s.replace(anchor, test + anchor))
print("test added")
