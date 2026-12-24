use super::UnifiedStore;
use crate::{api::DurabilityMode, RedDBOptions, RedDBRuntime};
use std::cell::Cell;
use std::sync::mpsc;
use std::time::Duration;

thread_local! {
    static READER: Cell<Option<mpsc::Sender<()>>> = const { Cell::new(None) };
    static PUBLISH: Cell<bool> = const { Cell::new(false) };
}
const LIMIT: Duration = Duration::from_secs(15);

pub(super) fn before_tree_read(store: &UnifiedStore) {
    if let Some(ready) = READER.take() {
        assert!(store.btree_indices.try_read().is_none());
        eprintln!("READER waiting for published trees");
        ready.send(()).unwrap();
    }
}

pub(super) fn before_versions_write(store: &UnifiedStore) {
    if PUBLISH.replace(false) {
        let busy = store.checkpoint_versions.try_write().is_none();
        eprintln!("PUBLISHER versions_busy={busy}");
    }
}

fn overlap(rt: &RedDBRuntime) {
    let db = rt.db();
    let store = db.store();
    let manager = store.get_collection("d").unwrap();
    assert!(manager.has_backing(), "need a disk generation");
    let (start, begin) = mpsc::channel();
    let (reached, ack) = mpsc::channel();
    std::thread::scope(|scope| {
        let reader = scope.spawn(move || {
            begin.recv_timeout(LIMIT).unwrap();
            READER.set(Some(reached));
            let _delta = store
                .prepare_sparse_cold_delta("d", &manager, 8 << 20)
                .unwrap();
            assert!(READER.take().is_none());
            eprintln!("READER finished");
        });
        super::set_checkpoint_hook(move || {
            start.send(()).unwrap();
            ack.recv_timeout(LIMIT)
                .expect("reader never attempted to take the tree guard");
            PUBLISH.set(true);
        });
        rt.checkpoint().unwrap();
        assert!(!PUBLISH.get());
        reader.join().unwrap();
    });
    eprintln!("OVERLAP completed");
}

fn verify(rt: &RedDBRuntime, counts: [usize; 3], when: &str) {
    for (table, count) in ["d", "t", "u"].into_iter().zip(counts) {
        let mut seen = vec![false; count];
        let pad = "x".repeat(100);
        let count_query = format!("SELECT COUNT(*) AS n FROM {table}");
        let result = rt.execute_query(&count_query).unwrap();
        let got = result.result.records[0].get("n").unwrap().display_string();
        assert_eq!(got.parse::<f64>().unwrap(), count as f64, "{table}");
        for start in (0..count).step_by(5000) {
            let end = (start + 5000).min(count);
            let sql = format!("SELECT id, n, pad FROM {table} WHERE id >= {start} AND id < {end}");
            let answer = rt.execute_query(&sql).unwrap();
            assert_eq!(answer.result.records.len(), end - start, "{table} {start}");
            for row in &answer.result.records {
                let number = |key: &str| {
                    row.get(key)
                        .unwrap()
                        .display_string()
                        .parse::<f64>()
                        .unwrap()
                };
                let key = number("id");
                let id = key as usize;
                assert!(key == id as f64 && (start..end).contains(&id) && !seen[id]);
                seen[id] = true;
                assert_eq!(number("n"), 0.0);
                match row.get("pad") {
                    Some(reddb_types::Value::Text(text)) => assert_eq!(text.to_string(), pad),
                    other => panic!("unexpected value {other:?} at {table} {id}"),
                }
            }
        }
        assert!(seen.into_iter().all(|x| x));
        eprintln!("EXACT {when} {table} {count}");
    }
}

#[test]
fn sparse_preparation_and_publication_make_progress() {
    let Some(path) = std::env::var_os("REDDB_ORDER_DB") else {
        return;
    };
    let mut rt = RedDBRuntime::with_options(
        RedDBOptions::persistent(std::path::PathBuf::from(path))
            .with_memory_budget(256 * 1024 * 1024)
            .with_bounded_disk_residency(true)
            .with_durability_mode(DurabilityMode::Strict)
            .with_auto_checkpoint(0),
    )
    .unwrap();
    rt.stop_background_tasks_for_test();
    if let Ok(n) = std::env::var("REDDB_ORDER_REOPEN") {
        let counts: Vec<usize> = n.split(',').map(|v| v.parse().unwrap()).collect();
        verify(&rt, counts.try_into().unwrap(), "reopen");
        return;
    }
    for sql in [
        "CREATE DOCUMENT d",
        "CREATE INDEX d_id ON d (id) USING HASH",
        "CREATE TABLE t (id INT PRIMARY KEY, n INT, pad TEXT)",
        "CREATE TABLE u (id INT, n INT, pad TEXT)",
        "CREATE INDEX u_id ON u (id) USING HASH",
    ] {
        rt.execute_query(sql).unwrap();
    }
    let pad = "x".repeat(100);
    for start in (0..50_000).step_by(500) {
        let end = start + 500;
        let docs = (start..end)
            .map(|id| format!(r#"({{"id":{id},"n":0,"pad":"{pad}"}})"#))
            .collect::<Vec<_>>()
            .join(",");
        let rows = (start..end)
            .map(|id| format!("({id}, 0, '{pad}')"))
            .collect::<Vec<_>>()
            .join(",");
        for (table, sql) in [
            ("d", format!("INSERT INTO d DOCUMENT VALUES {docs}")),
            ("t", format!("INSERT INTO t (id, n, pad) VALUES {rows}")),
            ("u", format!("INSERT INTO u (id, n, pad) VALUES {rows}")),
        ] {
            let response = rt.execute_query(&sql).unwrap();
            assert_eq!(response.affected_rows, 500, "{table} {start}");
            eprintln!("ACK {table} {end}");
        }
        if end == 44_000 {
            eprintln!("INSTALL first explicit base");
            rt.checkpoint().unwrap();
        }
        if end == 44_500 {
            overlap(&rt);
        }
    }
    verify(&rt, [50_000; 3], "live");
    eprintln!("READY FOR KILL");
    std::thread::sleep(Duration::from_secs(90));
    panic!("test supervisor missed the requested kill");
}
