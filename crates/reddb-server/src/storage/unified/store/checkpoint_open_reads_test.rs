//! Reads that look a tree up while a save holds the writers (B-1083). They
//! must not wait for the save, and must not see a tree that is being changed.
use super::set_checkpoint_hook;
use crate::{RedDBOptions, RedDBRuntime};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::{mpsc, Arc, Mutex};
use std::time::Duration;

/// Long enough for a slow machine, short enough to fail a run that hangs.
const LIMIT: Duration = Duration::from_secs(60);

fn open(path: &Path) -> RedDBRuntime {
    let mut runtime = RedDBRuntime::with_options(
        RedDBOptions::persistent(path)
            .with_memory_budget(256 * 1024 * 1024)
            .with_bounded_disk_residency(true)
            .with_durability_mode(crate::api::DurabilityMode::WalDurableGrouped)
            .with_auto_checkpoint(0),
    )
    .expect("open store");
    runtime.stop_background_tasks_for_test();
    runtime
}

fn rows(runtime: &RedDBRuntime, sql: &str) -> Vec<(i64, i64)> {
    let integer = |value: Option<&reddb_types::Value>| match value {
        Some(reddb_types::Value::Integer(value)) => *value,
        other => panic!("{sql}: {other:?}"),
    };
    let mut rows: Vec<_> = runtime
        .execute_query(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"))
        .result
        .records
        .iter()
        .map(|record| (integer(record.get("id")), integer(record.get("score"))))
        .collect();
    rows.sort_unstable();
    rows
}

/// `count` rows, 100 in every group, with the score 0.
fn load(runtime: &RedDBRuntime, table: &str, count: i64) {
    for sql in [
        format!("CREATE TABLE {table} (id INTEGER PRIMARY KEY, team INTEGER, score INTEGER)"),
        format!("CREATE INDEX {table}_team ON {table} (team) USING BTREE"),
    ] {
        runtime.execute_query(&sql).expect("define the table");
    }
    for start in (0..count).step_by(500) {
        let values = (start..(start + 500).min(count))
            .map(|id| format!("({id}, {}, 0)", id / 100))
            .collect::<Vec<_>>()
            .join(",");
        runtime
            .execute_query(&format!(
                "INSERT INTO {table} (id, team, score) VALUES {values}"
            ))
            .expect("load rows");
    }
}

/// The published tree of the index on `team`.
fn team_index(runtime: &RedDBRuntime, table: &str) -> Arc<super::BTree> {
    let store = runtime.db().store();
    let indexes = store.key_indices.read();
    let (_, index) = indexes[table]
        .secondary
        .iter()
        .find(|(name, _)| name.contains(&format!("{table}_team")))
        .expect("a published index");
    Arc::clone(&index.tree)
}

#[test]
fn a_point_read_does_not_wait_for_a_save() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let runtime = open(&directory.path().join("open.rdb"));
    load(&runtime, "scores", 6_000);
    // The first `SELECT` of a store marks its file, under the lock a save has.
    assert_eq!(
        rows(&runtime, "SELECT id, score FROM scores WHERE id = 1").len(),
        1
    );
    runtime.checkpoint().expect("first save");
    for sql in [
        "UPDATE scores SET score = 7 WHERE id < 100",
        "DELETE FROM scores WHERE id >= 200 AND id < 300",
    ] {
        runtime.execute_query(sql).expect("change rows");
    }

    // The tables are written, the catalog is not: every reader of the map of
    // the trees used to wait here.
    let found = Arc::new(Mutex::new(None));
    let hook = {
        let found = Arc::clone(&found);
        let reader = runtime.clone();
        move || {
            let (send, receive) = mpsc::channel();
            std::thread::spawn(move || {
                // One row left alone, one changed and one removed since the
                // last save.
                let _ = send.send([5_000, 50, 250].map(|id| {
                    rows(
                        &reader,
                        &format!("SELECT id, score FROM scores WHERE id = {id}"),
                    )
                }));
            });
            *found.lock().expect("found rows") = receive.recv_timeout(LIMIT).ok();
        }
    };
    set_checkpoint_hook(hook);
    runtime.checkpoint().expect("save beside reads");
    assert_eq!(
        found.lock().expect("found rows").take(),
        Some([vec![(5_000, 0)], vec![(50, 7)], vec![]]),
        "a point read waited for the save, or found other rows"
    );
}

/// Two places, and two writers that had them before they came to the save.
#[test]
fn writers_that_wait_for_a_save_leave_their_places_to_reads() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let runtime = open(&directory.path().join("places.rdb"));
    runtime.configure_execution_admission(2, 4, 30_000);
    load(&runtime, "scores", 6_000);
    rows(&runtime, "SELECT id, score FROM scores WHERE id = 1");
    runtime.checkpoint().expect("first save");
    runtime
        .execute_query("UPDATE scores SET score = 1 WHERE id < 100")
        .expect("change rows");

    let writers = Arc::new(Mutex::new(Vec::new()));
    let free = Arc::new(AtomicBool::new(false));
    let hook = {
        let (writers, free, runtime) = (Arc::clone(&writers), Arc::clone(&free), runtime.clone());
        move || {
            let places = runtime.execution_admission();
            for id in [1_000, 2_000] {
                let place = places.try_acquire_classified(true).expect("a place");
                let runtime = runtime.clone();
                let writer = std::thread::spawn(move || {
                    let _place = place.enter();
                    let sql = format!("UPDATE scores SET score = 2 WHERE id = {id}");
                    runtime.execute_query(&sql).expect("a write after the save");
                });
                writers.lock().expect("writers").push(writer);
            }
            let began = std::time::Instant::now();
            while began.elapsed() < LIMIT && !free.load(Ordering::Acquire) {
                // Both at once: each writer has lent its own.
                let reads = [(); 2].map(|()| places.try_acquire_work(true, false));
                free.store(reads.iter().all(Option::is_some), Ordering::Release);
                std::thread::sleep(Duration::from_millis(1));
            }
        }
    };
    set_checkpoint_hook(hook);
    runtime.checkpoint().expect("save beside writers");
    for writer in writers.lock().expect("writers").drain(..) {
        writer.join().expect("a writer");
    }
    assert!(free.load(Ordering::Acquire), "a writer kept its place");
    assert_eq!(runtime.execution_admission().active(), 0);
    for (id, score) in [(1_000, 2), (2_000, 2), (50, 1), (3_000, 0)] {
        let sql = format!("SELECT id, score FROM scores WHERE id = {id}");
        assert_eq!(rows(&runtime, &sql), [(id, score)]);
    }
}

/// Sealing replaces and frees nodes of the proof a lookup checks its pages
/// against. A lookup stands between two pages of an index then.
#[test]
fn an_index_stays_readable_while_its_proof_is_sealed() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let runtime = open(&directory.path().join("seal.rdb"));
    load(&runtime, "scores", 6_000);
    runtime.checkpoint().expect("first save");
    for turn in 1..=3 {
        runtime
            .execute_query(&format!("UPDATE scores SET score = {turn} WHERE id < 2000"))
            .expect("change rows");
        let before = {
            let tree = team_index(&runtime, "scores");
            (
                Arc::as_ptr(&tree) as usize,
                tree.sealed_primary_image().expect("a sealed index"),
            )
        };
        let done = Arc::new(AtomicBool::new(false));
        let reader = Arc::new(Mutex::new(None));
        let hook = {
            let (done, reader, saved) = (Arc::clone(&done), Arc::clone(&reader), runtime.clone());
            move || {
                let tree = team_index(&saved, "scores");
                // Otherwise the walk proves nothing: the save has changed this
                // very tree, and seals it after this.
                assert_eq!(Arc::as_ptr(&tree) as usize, before.0, "a copy");
                assert!(tree.sealed_primary_image().is_none(), "already sealed");
                let (entered, waiting) = mpsc::channel();
                let thread = std::thread::spawn(move || {
                    let mut walks = Vec::new();
                    loop {
                        let last = done.load(Ordering::Acquire);
                        let mut cursor = tree.cursor_first().expect("cursor");
                        let mut entries = 0;
                        while cursor.next().expect("an entry").is_some() {
                            entries += 1;
                            if walks.is_empty() && entries == 1 {
                                entered.send(()).expect("the save waits");
                                std::thread::sleep(Duration::from_millis(5));
                            }
                        }
                        walks.push(entries);
                        if last {
                            return walks;
                        }
                    }
                });
                waiting.recv_timeout(LIMIT).expect("the walk began");
                *reader.lock().expect("reader") = Some(thread);
            }
        };
        set_checkpoint_hook(hook);
        runtime.checkpoint().expect("save beside a walk");
        done.store(true, Ordering::Release);
        let walks = reader
            .lock()
            .expect("reader")
            .take()
            .expect("the hook ran")
            .join()
            .expect("walk of the index");
        let tree = team_index(&runtime, "scores");
        assert_eq!(Arc::as_ptr(&tree) as usize, before.0, "turn {turn}: a copy");
        assert_ne!(
            tree.sealed_primary_image().expect("sealed again"),
            before.1,
            "turn {turn}: the save did not change the index"
        );
        drop(tree);
        assert!(walks.len() >= 2, "no walk after the save");
        assert!(
            walks.iter().all(|entries| *entries == walks[0]),
            "turn {turn}: the index changed under its reader: {walks:?}"
        );
        assert!(walks[0] >= 6_000, "turn {turn}: {} entries", walks[0]);
        assert_eq!(
            rows(&runtime, "SELECT id, score FROM scores WHERE team = 3").len(),
            100,
            "turn {turn}: the index after the save"
        );
    }
}

/// Reads of several kinds beside writers and many saves. Every read has one
/// right answer, whatever the save is doing.
#[test]
fn reads_beside_many_saves_find_the_right_rows() {
    const TABLES: usize = 8;
    const ROWS: i64 = 3_000;
    const SAVES: usize = 60;
    let (finished, watch) = mpsc::channel::<()>();
    std::thread::spawn(move || {
        if let Err(mpsc::RecvTimeoutError::Timeout) = watch.recv_timeout(LIMIT * 8) {
            eprintln!("reads and saves wait for each other");
            std::process::abort();
        }
    });
    let directory = tempfile::tempdir().expect("temporary directory");
    let runtime = open(&directory.path().join("many.rdb"));
    for table in 0..TABLES {
        load(&runtime, &format!("t{table}"), ROWS);
    }
    runtime.checkpoint().expect("first save");

    let stop = Arc::new(AtomicBool::new(false));
    let reads = Arc::new(AtomicU64::new(0));
    // Rows below this one are removed for good, in every table.
    let removed: Arc<Vec<AtomicI64>> = Arc::new((0..TABLES).map(|_| AtomicI64::new(0)).collect());
    let mut threads = Vec::new();
    for writer in 0..2 {
        let (runtime, stop, removed) = (runtime.clone(), Arc::clone(&stop), Arc::clone(&removed));
        threads.push(std::thread::spawn(move || {
            for turn in 1.. {
                for table in (writer..TABLES).step_by(2) {
                    if stop.load(Ordering::Acquire) {
                        return;
                    }
                    let from = 1_000 + (turn * 37) % 1_900;
                    runtime
                        .execute_query(&format!(
                            "UPDATE t{table} SET score = score + 1 WHERE id >= {from} AND id < {}",
                            from + 100
                        ))
                        .expect("change rows");
                    let id = removed[table].load(Ordering::Acquire);
                    if id < 900 {
                        runtime
                            .execute_query(&format!("DELETE FROM t{table} WHERE id = {id}"))
                            .expect("remove a row");
                        removed[table].store(id + 1, Ordering::Release);
                    }
                }
            }
        }));
    }
    for reader in 0..4_i64 {
        let (runtime, stop, removed, reads) = (
            runtime.clone(),
            Arc::clone(&stop),
            Arc::clone(&removed),
            Arc::clone(&reads),
        );
        threads.push(std::thread::spawn(move || {
            for turn in 0_i64.. {
                if stop.load(Ordering::Acquire) {
                    return;
                }
                let table = ((turn + reader) % TABLES as i64) as usize;
                let id = 1_000 + (turn * 101 + reader * 13) % 2_000;
                let point = format!("SELECT id, score FROM t{table} WHERE id = {id}");
                let found = rows(&runtime, &point);
                assert!(found.len() == 1 && found[0].0 == id, "{point}: {found:?}");

                let gone = removed[table].load(Ordering::Acquire) - 1;
                if gone >= 0 {
                    let point = format!("SELECT id, score FROM t{table} WHERE id = {gone}");
                    let found = rows(&runtime, &point);
                    assert!(found.is_empty(), "{point}: removed, found {found:?}");
                }

                let team = 10 + turn % 19;
                for (sql, first, count) in [
                    (
                        format!("SELECT id, score FROM t{table} WHERE team = {team}"),
                        team * 100,
                        100,
                    ),
                    (
                        format!(
                            "SELECT id, score FROM t{table} WHERE team >= {team} AND team < {}",
                            team + 2
                        ),
                        team * 100,
                        200.min(ROWS - team * 100),
                    ),
                ] {
                    let found: Vec<i64> = rows(&runtime, &sql).iter().map(|row| row.0).collect();
                    let expected: Vec<i64> = (first..first + count).collect();
                    assert_eq!(found, expected, "{sql}");
                }
                reads.fetch_add(1, Ordering::Relaxed);
            }
        }));
    }
    let images = || -> Vec<_> {
        (0..TABLES)
            .map(|table| {
                let tree = team_index(&runtime, &format!("t{table}"));
                (Arc::as_ptr(&tree) as usize, tree.sealed_primary_image())
            })
            .collect()
    };
    let mut in_place = 0;
    for save in 0..SAVES {
        let before = images();
        runtime
            .checkpoint()
            .unwrap_or_else(|error| panic!("save {save}: {error}"));
        in_place += before
            .iter()
            .zip(images())
            .filter(|(before, after)| before.0 == after.0 && before.1 != after.1)
            .count();
        std::thread::sleep(Duration::from_millis(5));
    }
    stop.store(true, Ordering::Release);
    for thread in threads {
        thread.join().expect("reader or writer");
    }
    let reads = reads.load(Ordering::Relaxed);
    println!("{reads} rounds of reads, {in_place} indexes changed in place");
    assert!(reads > 0, "no read ran");
    assert!(in_place > 0, "no save changed an index in place");
    runtime.graceful_shutdown(false).expect("shutdown");
    drop(finished);
}
