//! Tables that wait for one copy at the limit of the log. The tests that ask
//! for `save_by_deltas_only_for_test` check the same promises for tables that
//! are saved by their changes.

use crate::runtime::execution_context::set_current_connection_id;
use crate::storage::unified::store::{
    set_reader_deferral_wal_bytes_max_for_test, take_republished_collections,
};
use crate::storage::unified::EntityId;
use crate::{RedDBOptions, RedDBRuntime};
use std::time::{Duration, Instant};

const LOG: u64 = 8 * 1024 * 1024;
const FIRST: usize = 34_000;

fn open(path: &std::path::Path) -> RedDBRuntime {
    RedDBRuntime::with_options(
        RedDBOptions::persistent(path)
            .with_memory_budget(1024 * 1024 * 1024)
            .with_bounded_disk_residency(true),
    )
    .unwrap()
}

fn run(runtime: &RedDBRuntime, sql: &str) {
    if let Err(error) = runtime.execute_query(sql) {
        panic!("{}: {error}", &sql[..sql.len().min(120)]);
    }
}

fn count(runtime: &RedDBRuntime, rows: &str) -> usize {
    let answer = runtime
        .execute_query(&format!("SELECT COUNT(*) AS n FROM {rows}"))
        .unwrap();
    let n = answer.result.records[0].get("n").unwrap().display_string();
    n.parse().unwrap()
}

/// `one(id)` for each id, a few hundred in a statement.
fn insert(
    runtime: &RedDBRuntime,
    into: &str,
    ids: std::ops::Range<usize>,
    one: impl Fn(usize) -> String,
) {
    for start in ids.clone().step_by(200) {
        let rows: Vec<_> = (start..(start + 200).min(ids.end)).map(&one).collect();
        run(
            runtime,
            &format!("INSERT INTO {into} VALUES {}", rows.join(",")),
        );
    }
}

/// Each client repeats `step(client, turn)` until `copies` more copies of
/// tables are saved. No statement may copy a table itself, with the writers
/// waiting. Returns the turns of each client.
fn until_copied(
    runtime: &RedDBRuntime,
    clients: usize,
    copies: u64,
    step: impl Fn(usize, usize) + Sync,
) -> Vec<usize> {
    let store = runtime.db().store();
    let copied = || store.paced_primary_telemetry().cut_accepted;
    let (wanted, started) = (copied() + copies, Instant::now());
    std::thread::scope(|scope| {
        let clients: Vec<_> = (0..clients)
            .map(|client| {
                let (step, copied, store) = (&step, &copied, &store);
                scope.spawn(move || {
                    set_current_connection_id(client as u64 + 1);
                    set_reader_deferral_wal_bytes_max_for_test(LOG);
                    let mut turn = 0;
                    while copied() < wanted {
                        assert!(
                            started.elapsed() < Duration::from_secs(80),
                            "no copy after {turn} turns, {} bytes of log: {:?}",
                            store.wal_bytes(),
                            store.paced_primary_telemetry()
                        );
                        store.reset_delta_sample_clock_for_test();
                        step(client, turn);
                        turn += 1;
                        // Eight writers are faster than a copy without
                        // optimizations. This is about the rows, not the speed.
                        if store.wal_bytes() > LOG {
                            std::thread::sleep(Duration::from_millis(500));
                        }
                    }
                    assert_eq!(copied_in_hold(), Vec::<String>::new());
                    turn
                })
            })
            .collect();
        clients
            .into_iter()
            .map(|client| client.join().unwrap())
            .collect()
    })
}

/// The tables this thread copied with the writers waiting.
fn copied_in_hold() -> Vec<String> {
    take_republished_collections()
        .into_iter()
        .filter(|copied| !copied.starts_with("red."))
        .filter(|copied| !copied.ends_with(": copied in staged batches"))
        .collect()
}

/// `check` holds now, after a restart, and in a file without a fault. No more
/// than `unowned` pages belong to nothing.
fn holds_after_a_restart(
    runtime: RedDBRuntime,
    path: &std::path::Path,
    unowned: u64,
    check: impl Fn(&RedDBRuntime),
) {
    check(&runtime);
    runtime.graceful_shutdown(true).unwrap();
    drop(runtime);
    let runtime = open(path);
    check(&runtime);
    runtime.graceful_shutdown(true).unwrap();
    drop(runtime);
    let report = crate::storage::compact::scrub_paged(path).unwrap();
    assert!(
        report.trees.findings.is_empty(),
        "{:?}",
        report.trees.findings
    );
    assert!(
        report.unclassified_pages <= unowned,
        "{} pages",
        report.unclassified_pages
    );
    assert!(report.assets_verified);
}

/// They insert, update and delete, fail and roll back. The table has three
/// indexes, and all of them are copied while they go on.
#[test]
fn a_table_that_eight_clients_change_is_saved_by_copies_beside_them() {
    const CLIENTS: usize = 8;
    /// Rows of the first load that each client updates.
    const OWN: usize = 4_000;
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("clients.rdb");
    let runtime = open(&path);
    for sql in [
        "CREATE TABLE loaded (id INTEGER PRIMARY KEY, grp INTEGER, name TEXT, note TEXT)",
        "CREATE INDEX by_grp ON loaded (grp) USING BTREE",
        "CREATE INDEX by_name ON loaded (name) USING HASH",
        "CREATE INDEX by_both ON loaded (grp, name) USING HASH",
    ] {
        run(&runtime, sql);
    }
    let into = "loaded (id, grp, name, note)";
    let note = "note".repeat(30);
    let row = |id: usize| format!("({id}, {}, 'n-{id}', '{note}')", id % 16);
    insert(&runtime, into, 0..FIRST, row);
    runtime.checkpoint().unwrap();

    // One row by its key at a time: a range of keys reads the whole table.
    let new = |client: usize, turn: usize| 100_000 * (client + 1) + 200 * turn;
    let turns = until_copied(&runtime, CLIENTS, 2, |client, turn| {
        let ids = new(client, turn)..new(client, turn) + 200;
        insert(&runtime, into, ids.clone(), row);
        for id in ids.start..ids.start + 2 {
            run(&runtime, &format!("DELETE FROM loaded WHERE id = {id}"));
        }
        for own in 5 * turn..5 * turn + 5 {
            let (grp, id) = (100 + client, client * OWN + own % OWN);
            run(
                &runtime,
                &format!("UPDATE loaded SET grp = {grp} WHERE id = {id}"),
            );
        }
        if turn % 8 == 0 {
            let unused = 5_000_000 + ids.start;
            let twice = format!(
                "INSERT INTO {into} VALUES {}, {}",
                row(unused),
                row(ids.start + 50)
            );
            assert!(
                runtime.execute_query(&twice).is_err(),
                "a key that is there"
            );
            run(&runtime, "BEGIN");
            insert(&runtime, into, unused..unused + 100, row);
            run(&runtime, "ROLLBACK");
        }
    });
    eprintln!("turns of each client: {turns:?}");
    assert_eq!(runtime.db().store().announced_rows_for_test("loaded"), 0);

    holds_after_a_restart(runtime, &path, 0, |runtime| {
        let all: usize = turns.iter().sum();
        assert_eq!(count(runtime, "loaded"), FIRST + 198 * all);
        assert_eq!(count(runtime, "loaded WHERE id >= 5000000"), 0);
        for (client, turns) in turns.iter().enumerate().filter(|(_, turns)| **turns > 0) {
            let updated = (5 * turns).min(OWN);
            let grp = format!("grp = {}", 100 + client);
            assert_eq!(count(runtime, &format!("loaded WHERE {grp}")), updated);
            let (first, last) = (new(client, 0), new(client, turns - 1));
            for (id, there) in [(first, 0), (first + 2, 1), (last + 1, 0), (last + 199, 1)] {
                let name = format!("name = 'n-{id}'");
                assert_eq!(count(runtime, &format!("loaded WHERE {name}")), there);
            }
            let changed = format!("loaded WHERE {grp} AND name = 'n-{}'", client * OWN);
            assert_eq!(count(runtime, &changed), 1, "{changed}");
        }
    });
}

/// A copy begins when the reader has ended. Until then statements neither
/// wait for it nor copy the table themselves.
#[test]
fn a_table_that_a_reader_holds_is_copied_when_the_reader_has_ended() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("reader.rdb");
    let runtime = open(&path);
    run(
        &runtime,
        "CREATE TABLE scanned (id INTEGER PRIMARY KEY, n INTEGER)",
    );
    let into = "scanned (id, n)";
    let row = |id: usize| format!("({id}, 1)");
    insert(&runtime, into, 0..FIRST, row);
    runtime.checkpoint().unwrap();

    let store = runtime.db().store();
    let reader = store
        .get_collection("scanned")
        .unwrap()
        .checkpoint_backing_view(usize::MAX)
        .expect("the table has rows on disk");
    let copies = store.paced_primary_telemetry().cut_accepted;
    let waits = store.volume_delta_telemetry().handoff_headroom_waits;
    copied_in_hold();
    set_reader_deferral_wal_bytes_max_for_test(LOG);
    let mut rows = FIRST;
    while store.wal_bytes() < LOG + LOG / 8 {
        store.reset_delta_sample_clock_for_test();
        insert(&runtime, into, rows..rows + 200, row);
        rows += 200;
        assert!(rows < 10 * FIRST, "the log does not grow");
    }
    set_reader_deferral_wal_bytes_max_for_test(0);
    assert_eq!(store.paced_primary_telemetry().cut_accepted, copies);
    assert_eq!(store.volume_delta_telemetry().handoff_headroom_waits, waits);
    assert_eq!(copied_in_hold(), Vec::<String>::new());

    drop(reader);
    drop(store);
    let turns = until_copied(&runtime, 1, 1, |_, turn| {
        insert(&runtime, into, rows + 10 * turn..rows + 10 * turn + 10, row);
    });
    holds_after_a_restart(runtime, &path, 0, |runtime| {
        assert_eq!(count(runtime, "scanned"), rows + 10 * turns[0]);
    });
}

/// A vector with metadata is two records of the log, and two changes.
#[test]
fn vectors_with_metadata_are_saved_by_a_copy_beside_their_writer() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("vectors.rdb");
    let runtime = open(&path);
    run(&runtime, "CREATE VECTOR points DIM 4 METRIC cosine");
    let into = "points VECTOR (dense, content, metadata)";
    let row = |id: usize| {
        let (a, b) = (id % 97 + 1, id % 89 + 1);
        format!(r#"([{a},{b},1,0.5], 'v-{id}', '{{"kind":"k-{id}"}}')"#)
    };
    // A statement holds a limited number of words.
    let load = |from: usize, to: usize| {
        for start in (from..to).step_by(50) {
            insert(&runtime, into, start..(start + 50).min(to), row);
        }
    };
    load(0, FIRST);
    runtime.checkpoint().unwrap();
    let turns = until_copied(&runtime, 1, 1, |_, turn| {
        load(FIRST + 50 * turn, FIRST + 50 * turn + 50);
    });
    let rows = FIRST + 50 * turns[0];
    // The codes of a vector collection are written to 64 pages of their own,
    // with a copy at the limit or without (B-1068).
    holds_after_a_restart(runtime, &path, 64, |runtime| {
        assert_eq!(count(runtime, "points"), rows);
        let store = runtime.db().store();
        for id in [0, FIRST - 1, FIRST, rows - 1] {
            let found = runtime
                .execute_query(&format!("SELECT rid FROM points WHERE content = 'v-{id}'"))
                .unwrap();
            assert_eq!(found.result.records.len(), 1, "v-{id}");
            let rid = found.result.records[0].get("rid").unwrap();
            let rid = EntityId::new(rid.display_string().parse().unwrap());
            let metadata = store.get_metadata("points", rid).unwrap();
            assert!(
                format!("{:?}", metadata.get("kind")).contains(&format!("k-{id}")),
                "v-{id}: {metadata:?}"
            );
        }
    });
}
