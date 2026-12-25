//! A lookup by an index takes no lock that a checkpoint waits for. It may come
//! for the tree after the checkpoint counted the readers.
use crate::{RedDBOptions, RedDBRuntime};
use std::sync::{mpsc, Arc, Mutex};
use std::time::Duration;

impl super::UnifiedStore {
    /// Holds the index trees of `collection` as a lookup does, and reads all
    /// of their keys at each call.
    pub(crate) fn hold_index_trees_for_test(&self, collection: &str) -> impl Fn() -> Vec<Vec<u8>> {
        let trees: Vec<_> = self.key_indices.read()[collection]
            .secondary
            .values()
            .map(|index| Arc::clone(&index.tree))
            .collect();
        move || {
            let mut keys = Vec::new();
            for tree in &trees {
                let mut cursor = tree.cursor_first().expect("cursor");
                while let Some((key, _)) = cursor.next().expect("an entry") {
                    keys.push(key.to_vec());
                }
            }
            keys
        }
    }
}

#[test]
fn an_index_that_a_lookup_took_last_does_not_change_under_it() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let mut runtime = RedDBRuntime::with_options(
        RedDBOptions::persistent(directory.path().join("late.rdb"))
            .with_memory_budget(256 * 1024 * 1024)
            .with_bounded_disk_residency(true)
            .with_durability_mode(crate::api::DurabilityMode::WalDurableGrouped)
            .with_auto_checkpoint(0),
    )
    .expect("open store");
    runtime.stop_background_tasks_for_test();
    let sql = |sql: &str| {
        runtime
            .execute_query(sql)
            .unwrap_or_else(|error| panic!("{sql}: {error}"))
            .result
            .records
    };
    sql("CREATE TABLE scores (id INTEGER PRIMARY KEY, score INTEGER)");
    sql("CREATE INDEX scores_score ON scores (score)");
    for start in (0..6_000).step_by(500) {
        let rows = (start..start + 500)
            .map(|id| format!("({id}, {})", id % 7))
            .collect::<Vec<_>>()
            .join(",");
        sql(&format!("INSERT INTO scores (id, score) VALUES {rows}"));
    }
    runtime.checkpoint().expect("first checkpoint");
    sql("UPDATE scores SET score = score + 100 WHERE id < 100");

    // What a lookup keeps between two of them.
    let trees: Vec<_> = runtime.db().store().key_indices.read()["scores"]
        .secondary
        .values()
        .map(|index| Arc::downgrade(&index.tree))
        .collect();
    let lookup = Arc::new(Mutex::new(None));
    let hook = {
        let lookup = Arc::clone(&lookup);
        move || {
            let (took, waiting) = mpsc::channel();
            let reader = std::thread::spawn(move || {
                let trees: Vec<_> = trees
                    .iter()
                    .map(|tree| tree.upgrade().expect("a published index"))
                    .collect();
                let entries = || {
                    let mut entries = Vec::new();
                    for tree in &trees {
                        let mut cursor = tree.cursor_first().expect("cursor");
                        while let Some((key, _)) = cursor.next().expect("an entry") {
                            entries.push(key);
                        }
                    }
                    entries
                };
                let first = entries();
                // Not before: the change could be over by the first reading.
                took.send(()).expect("the checkpoint waits");
                std::thread::sleep(Duration::from_millis(500));
                first == entries()
            });
            waiting.recv().expect("the lookup has the trees");
            *lookup.lock().expect("lookup") = Some(reader);
        }
    };
    super::checkpoint_cold_append::BEFORE_THE_TREES_CHANGE.set(Some(("scores", Box::new(hook))));
    runtime.checkpoint().expect("checkpoint beside a lookup");
    let reader = lookup.lock().expect("lookup").take().expect("a delta");
    assert!(
        reader.join().expect("lookup"),
        "an index changed under its reader"
    );
    for turn in 0..2 {
        for (score, rows) in [(103, 14), (3, 843)] {
            let found = sql(&format!("SELECT id FROM scores WHERE score = {score}"));
            assert_eq!(found.len(), rows, "turn {turn}: rows with score {score}");
        }
        runtime.checkpoint().expect("checkpoint without a reader");
    }
    runtime.graceful_shutdown(false).expect("shutdown");
}
