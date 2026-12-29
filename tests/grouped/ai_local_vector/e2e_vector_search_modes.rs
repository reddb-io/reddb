use crate::runtime_ext::RuntimeTestExt;
use reddb::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;

#[test]
fn vector_exact_default_matches_full_precision_oracle_beyond_rerank_window() {
    let rt = RedDBRuntime::in_memory().expect("runtime");
    rt.exec("CREATE VECTOR embeddings DIM 2 METRIC cosine");
    let mut vectors = Vec::new();
    for i in 0..160 {
        let angle = (160 - i) as f32 * 0.0007;
        let vector = [angle.cos(), angle.sin()];
        let eligible = i % 3 == 0;
        rt.exec(&format!("INSERT INTO embeddings VECTOR (dense,content) VALUES ([{},{}],'v{i}') WITH METADATA (eligible={eligible})", vector[0], vector[1]));
        vectors.push((i, vector, eligible));
    }
    for (metric, clause) in [
        ("cosine", ""),
        ("l2", "METRIC L2"),
        ("inner_product", "METRIC INNER_PRODUCT"),
    ] {
        for filtered in [false, true] {
            let filter = if filtered { "WHERE eligible=true" } else { "" };
            let mut oracle = vectors
                .iter()
                .filter(|(_, _, eligible)| !filtered || *eligible)
                .map(|(i, v, _)| {
                    let score = match metric {
                        "l2" => -((1.0 - v[0]).powi(2) + v[1].powi(2)),
                        "inner_product" => v[0],
                        _ => v[0] / (v[0] * v[0] + v[1] * v[1]).sqrt(),
                    };
                    (*i, score)
                })
                .collect::<Vec<_>>();
            oracle.sort_by(|a, b| b.1.total_cmp(&a.1).then(a.0.cmp(&b.0)));
            let expected = oracle
                .iter()
                .take(3)
                .map(|(i, _)| format!("v{i}"))
                .collect::<Vec<_>>();
            for mode in ["", "MODE EXACT"] {
                let query = format!(
                    "VECTOR SEARCH embeddings SIMILAR TO [1,0] {filter} {clause} {mode} LIMIT 3"
                );
                let result = rt.exec(&query);
                let contents = result
                    .result
                    .records
                    .iter()
                    .map(|record| match record.get("content") {
                        Some(Value::Text(text)) => text.to_string(),
                        other => panic!("content {other:?}"),
                    })
                    .collect::<Vec<_>>();
                assert_eq!(contents, expected, "{query}");
                let stats = result.result.stats.vector.expect("metrics");
                assert_eq!(stats.mode_executed, "exact");
                assert!(!stats.index_used);
                assert_eq!(stats.approximate_distance_evaluations, 0);
                assert!(
                    (3..=oracle.len() as u64).contains(&stats.exact_distance_evaluations),
                    "{query}: {} of {}",
                    stats.exact_distance_evaluations,
                    oracle.len()
                );
                assert_eq!(stats.peak_topk_entries, 3);
            }
        }
    }
}

#[test]
fn vector_exact_ties_and_threshold_are_stable() {
    let rt = RedDBRuntime::in_memory().expect("runtime");
    rt.exec("CREATE VECTOR ties DIM 2 METRIC cosine");
    for content in ["first", "second", "third"] {
        rt.exec(&format!(
            "INSERT INTO ties VECTOR (dense,content) VALUES ([1,0],'{content}')"
        ));
    }
    let result = rt.exec("VECTOR SEARCH ties SIMILAR TO [1,0] THRESHOLD 1 LIMIT 2");
    assert_eq!(
        result.result.records[0].get("content"),
        Some(&Value::text("first"))
    );
    assert_eq!(
        result.result.records[1].get("content"),
        Some(&Value::text("second"))
    );
    let result = rt.exec("VECTOR SEARCH ties SIMILAR TO [0,1] THRESHOLD 0.5 LIMIT 2");
    assert!(result.result.records.is_empty());
}

#[test]
fn vector_exact_stream_preserves_snapshot_across_sealed_and_growing_segments() {
    use reddb::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
    struct ConnectionGuard;
    impl Drop for ConnectionGuard {
        fn drop(&mut self) {
            clear_current_connection_id();
        }
    }
    let _connection = ConnectionGuard;
    let rt = RedDBRuntime::in_memory().expect("runtime");
    set_current_connection_id(99810);
    rt.exec("CREATE VECTOR stream_snapshot DIM 2 METRIC cosine");
    rt.exec("INSERT INTO stream_snapshot VECTOR (dense,content) VALUES ([0,1],'base')");
    rt.db()
        .store()
        .get_collection("stream_snapshot")
        .expect("manager")
        .force_seal()
        .expect("seal base segment");
    rt.exec("BEGIN ISOLATION LEVEL SNAPSHOT");
    let query = "VECTOR SEARCH stream_snapshot SIMILAR TO [1,0] MODE EXACT LIMIT 3";
    assert_eq!(rt.exec(query).result.records.len(), 1);

    set_current_connection_id(99811);
    rt.exec("BEGIN");
    rt.exec("INSERT INTO stream_snapshot VECTOR (dense,content) VALUES ([1,0],'later')");
    rt.exec("COMMIT");

    set_current_connection_id(99810);
    let result = rt.exec("VECTOR SEARCH stream_snapshot SIMILAR TO [1,0] MODE EXACT LIMIT 4");
    assert_eq!(result.result.records.len(), 1);
    assert_eq!(
        result.result.records[0].get("content"),
        Some(&Value::text("base"))
    );
    assert_eq!(
        result
            .result
            .stats
            .vector
            .expect("stats")
            .exact_distance_evaluations,
        1
    );
    rt.exec("COMMIT");
    let result = rt.exec(query);
    assert_eq!(result.result.records.len(), 2);
    assert_eq!(
        result.result.records[0].get("content"),
        Some(&Value::text("later"))
    );
    assert_eq!(
        result
            .result
            .stats
            .vector
            .expect("stats")
            .exact_distance_evaluations,
        2
    );
}

#[test]
fn vector_exact_snapshot_hides_vectors_during_transactional_insert() {
    use reddb::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
    use reddb::storage::UnifiedEntity;
    use std::sync::Barrier;

    struct ConnectionGuard;
    impl Drop for ConnectionGuard {
        fn drop(&mut self) {
            clear_current_connection_id();
        }
    }
    let _connection = ConnectionGuard;
    let rt = RedDBRuntime::in_memory().expect("runtime");
    rt.exec("CREATE VECTOR publication_snapshot DIM 8 METRIC cosine");
    let store = rt.db().store();
    let mut dense = vec![0.0f32; 8];
    dense[0] = 1.0;
    for _ in 0..32 {
        let id = store.next_entity_id();
        store
            .insert(
                "publication_snapshot",
                UnifiedEntity::vector(id, "publication_snapshot", dense.clone()),
            )
            .expect("fixture vector");
    }
    let query_for = |value: f32| {
        let mut vector = dense.clone();
        vector[7] = value;
        format!("VECTOR SEARCH publication_snapshot SIMILAR TO {vector:?} MODE EXACT LIMIT 3")
    };
    rt.exec(&query_for(-0.5));
    set_current_connection_id(99820);
    rt.exec("BEGIN ISOLATION LEVEL SNAPSHOT");
    let barrier = Barrier::new(2);
    std::thread::scope(|scope| {
        scope.spawn(|| {
            let _connection = ConnectionGuard;
            set_current_connection_id(99821);
            let content = "w".repeat(65_536);
            let sql = format!("INSERT INTO publication_snapshot VECTOR (dense,content) VALUES ([0,1,0,0,0,0,0,0],'{content}')");
            barrier.wait();
            for i in 0..32 {
                rt.exec("BEGIN");
                rt.exec(&sql);
                rt.exec(if i % 2 == 0 { "COMMIT" } else { "ROLLBACK" });
            }
        });
        barrier.wait();
        for i in 1..=512 {
            let result = rt.exec(&query_for(i as f32 / 100.0));
            assert_eq!(result.result.records.len(), 3);
            assert_eq!(
                result
                    .result
                    .stats
                    .vector
                    .expect("vector stats")
                    .exact_distance_evaluations,
                32,
                "a vector published after the snapshot became visible"
            );
        }
    });
    rt.exec("COMMIT");
    let result = rt.exec(&query_for(-0.25));
    assert_eq!(
        result
            .result
            .stats
            .vector
            .expect("vector stats")
            .exact_distance_evaluations,
        48,
        "fresh reads see the 16 committed inserts and hide rollbacks"
    );
}

#[test]
fn vector_rolled_back_inserts_stay_hidden_after_reopen() {
    let directory = tempfile::tempdir().expect("database directory");
    let path = directory.path().join("vectors.rdb");
    let query = "VECTOR SEARCH rollback_snapshot SIMILAR TO [1,0] MODE EXACT LIMIT 10";
    {
        let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).expect("runtime");
        for sql in [
            "CREATE VECTOR rollback_snapshot DIM 2 METRIC cosine",
            "BEGIN",
            "INSERT INTO rollback_snapshot VECTOR (dense,content) VALUES ([1,0],'committed')",
            "SAVEPOINT inner_write",
            "INSERT INTO rollback_snapshot VECTOR (dense,content) VALUES ([1,0],'savepoint_rollback')",
            "ROLLBACK TO SAVEPOINT inner_write",
            "COMMIT",
            "BEGIN",
            "INSERT INTO rollback_snapshot VECTOR (dense,content) VALUES ([1,0],'rollback')",
            "ROLLBACK",
        ] {
            rt.exec(sql);
        }
        assert_eq!(rt.exec(query).result.records.len(), 1);
        rt.flush().expect("persist completed transactions");
    }
    let reopened = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).expect("reopen");
    let result = reopened.exec(query);
    assert_eq!(
        result.result.records.len(),
        1,
        "rolled-back vectors must not resurrect"
    );
    assert_eq!(
        result.result.records[0].get("content"),
        Some(&Value::text("committed"))
    );
    assert_eq!(
        result
            .result
            .stats
            .vector
            .expect("stats")
            .exact_distance_evaluations,
        1
    );
}
