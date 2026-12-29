use reddb_server::storage::engine::turboquant::storage::BLOCK_LANES;
use reddb_server::{RedDBOptions, RedDBRuntime};

struct TempDb {
    _dir: tempfile::TempDir,
    path: std::path::PathBuf,
}

impl std::ops::Deref for TempDb {
    type Target = std::path::Path;
    fn deref(&self) -> &std::path::Path {
        &self.path
    }
}

impl From<&TempDb> for std::path::PathBuf {
    fn from(value: &TempDb) -> std::path::PathBuf {
        value.path.clone()
    }
}

fn db_path(tag: &str) -> TempDb {
    let dir = tempfile::Builder::new()
        .prefix(&format!("reddb-test-turbo-boot-rebuild-{tag}-"))
        .tempdir()
        .expect("temp dir");
    let path = dir.path().join("reddb.rdb");
    TempDb { _dir: dir, path }
}

fn synth_vector(i: usize) -> Vec<f32> {
    let axis = i % 8;
    let off = ((i / 8) as f32) * 0.05;
    let mut v = vec![off; 8];
    v[axis] = 1.0 + (i as f32) * 0.001;
    v
}

fn insert_vector(rt: &RedDBRuntime, collection: &str, idx: usize, vector: &[f32]) {
    let lit = vector
        .iter()
        .map(|v| format!("{v}"))
        .collect::<Vec<_>>()
        .join(", ");
    rt.execute_query(&format!(
        "INSERT INTO {collection} VECTOR (embedding, content) VALUES ([{lit}], 'v{idx}')"
    ))
    .unwrap_or_else(|err| panic!("insert v{idx}: {err:?}"));
}

#[test]
fn turbo_collection_recovers_partial_block_tail_after_restart() {
    let path = db_path("multi-block");
    let n = 2 * BLOCK_LANES + 5;
    let vectors: Vec<Vec<f32>> = (0..n).map(synth_vector).collect();

    {
        let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&path))
            .expect("runtime boots persistent");
        rt.execute_query("CREATE COLLECTION turbo_boot KIND vector.turbo DIM 8 METRIC cosine")
            .expect("create vector.turbo collection");
        for (i, v) in vectors.iter().enumerate() {
            insert_vector(&rt, "turbo_boot", i, v);
        }
    }

    let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&path))
        .expect("runtime reopens persistent");

    let query = vectors[n - 1].clone();
    let query_lit = query
        .iter()
        .map(|v| format!("{v}"))
        .collect::<Vec<_>>()
        .join(", ");
    let runtime_hits = rt
        .execute_query(&format!(
            "VECTOR SEARCH turbo_boot SIMILAR TO [{query_lit}] LIMIT 5"
        ))
        .expect("search after reopen");

    fn cosine_distance(a: &[f32], b: &[f32]) -> f32 {
        let dot: f32 = a.iter().zip(b).map(|(x, y)| x * y).sum();
        let na = a.iter().map(|x| x * x).sum::<f32>().sqrt();
        let nb = b.iter().map(|x| x * x).sum::<f32>().sqrt();
        if na == 0.0 || nb == 0.0 {
            1.0
        } else {
            1.0 - dot / (na * nb)
        }
    }
    let mut scored: Vec<(usize, f32)> = vectors
        .iter()
        .enumerate()
        .map(|(i, v)| (i, cosine_distance(&query, v)))
        .collect();
    scored.sort_by(|a, b| a.1.partial_cmp(&b.1).unwrap_or(std::cmp::Ordering::Equal));

    assert_eq!(
        runtime_hits.result.len(),
        5,
        "runtime returns top-5 after boot rebuild"
    );
    let runtime_contents: Vec<String> = runtime_hits
        .result
        .records
        .iter()
        .map(|r| match r.get("content") {
            Some(reddb_types::Value::Text(s)) => s.to_string(),
            other => panic!("expected text content, got {other:?}"),
        })
        .collect();
    let oracle_contents: Vec<String> = scored
        .iter()
        .take(5)
        .map(|(i, _)| format!("v{i}"))
        .collect();
    assert_eq!(
        runtime_contents, oracle_contents,
        "runtime ordering must match exact scalar oracle after boot rebuild",
    );
}

#[test]
fn turbo_recovery_is_deterministic_across_restarts() {
    let path = db_path("determinism");
    let n = BLOCK_LANES + 7;
    let vectors: Vec<Vec<f32>> = (0..n).map(synth_vector).collect();

    {
        let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&path))
            .expect("runtime boots persistent");
        rt.execute_query("CREATE COLLECTION turbo_det KIND vector.turbo DIM 8 METRIC cosine")
            .expect("create vector.turbo collection");
        for (i, v) in vectors.iter().enumerate() {
            insert_vector(&rt, "turbo_det", i, v);
        }
    }

    let query_lit = vectors[0]
        .iter()
        .map(|v| format!("{v}"))
        .collect::<Vec<_>>()
        .join(", ");

    let run = || -> Vec<String> {
        let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&path))
            .expect("runtime reopens persistent");
        let hits = rt
            .execute_query(&format!(
                "VECTOR SEARCH turbo_det SIMILAR TO [{query_lit}] LIMIT 5"
            ))
            .expect("search after reopen");
        hits.result
            .records
            .iter()
            .map(|r| match r.get("content") {
                Some(reddb_types::Value::Text(s)) => s.to_string(),
                other => panic!("expected text content, got {other:?}"),
            })
            .collect()
    };

    let a = run();
    let b = run();
    assert_eq!(a, b, "two restarts produce identical recovery state");
}

#[test]
fn a_start_with_an_insert_does_not_grow_the_file_by_a_megabyte() {
    const COLLECTIONS: usize = 4;
    let path = db_path("file-size");
    let mut sizes = Vec::new();
    for start in 0..6 {
        let rt = RedDBRuntime::with_options(
            RedDBOptions::persistent(&path)
                .with_memory_budget(64 * 1024 * 1024)
                .with_bounded_disk_residency(true),
        )
        .expect("runtime opens");
        for n in 0..COLLECTIONS {
            let name = format!("codes{n}");
            if start == 0 {
                rt.execute_query(&format!(
                    "CREATE COLLECTION {name} KIND vector.turbo DIM 8 METRIC cosine"
                ))
                .expect("create");
            }
            insert_vector(&rt, &name, start, &synth_vector(start));
        }
        rt.checkpoint().expect("checkpoint");
        drop(rt);
        sizes.push(std::fs::metadata(&*path).expect("data file").len());
    }
    let grown = sizes[5] - sizes[1];
    assert!(
        grown < 1024 * 1024,
        "four starts with {COLLECTIONS} small INSERTs each: {sizes:?}"
    );
}
