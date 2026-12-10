//! Focused warm-cache benchmark. Run on disposable copies of a prepared database.
use reddb_server::{RedDBOptions, RedDBRuntime, StorageDeployPreset};
use reddb_types::Value;
use std::{env, path::Path, time::Instant};

#[path = "native_join_reopen/bounded.rs"]
mod bounded;

const ROWS: usize = 4096;
const PROBE_ROWS: usize = 16;
const JOIN: &str = "SELECT items.v FROM items INNER JOIN probes ON items.v = probes.p";

fn fixture_value(kind: &str, large: bool, i: usize) -> Value {
    if kind == "ARRAY" {
        return Value::Array(
            (i..i + 3)
                .map(|n| {
                    Value::Integer(if large {
                        i64::MAX - n as i64
                    } else {
                        (n % 64) as i64
                    })
                })
                .collect(),
        );
    }
    let name = format!("collection_{:016x}", i % 32);
    let id = if large {
        u64::MAX - i as u64
    } else {
        i as u64 + 1
    };
    match kind {
        "ROWREF" => Value::RowRef(name.into(), id),
        "DOCREF" => Value::DocRef(name.into(), id),
        "VECTORREF" => Value::VectorRef(name.into(), id),
        _ => panic!("unknown type"),
    }
}

fn main() {
    let args: Vec<_> = env::args().skip(1).collect();
    let [action, profile, kind, range, file] = args.as_slice() else {
        panic!(
            "prepare|measure paged|bounded|embedded ROWREF|DOCREF|VECTORREF|ARRAY small|large path"
        );
    };
    let path = Path::new(file);
    if env::var_os("RUST_LOG").is_some() {
        tracing_subscriber::fmt()
            .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
            .with_writer(std::io::stderr)
            .with_ansi(false)
            .init();
    }
    let mut options = RedDBOptions::persistent(path);
    let paged = match profile.as_str() {
        "paged" | "bounded" => true,
        "embedded" => false,
        _ => panic!("unknown profile"),
    };
    if profile == "bounded" {
        options = options.with_bounded_disk_residency(true);
        if action == "measure" {
            options = options.with_memory_budget(1024 * 1024);
        }
    } else if paged {
        options = options
            .with_storage_profile(StorageDeployPreset::PrimaryReplicaDev.selection())
            .unwrap();
    }
    let large = match range.as_str() {
        "small" => false,
        "large" => true,
        _ => panic!("unknown range"),
    };
    assert!(
        !paged || kind != "ARRAY",
        "ARRAY is an embedded reopen control"
    );
    if action == "prepare" {
        assert!(!path.exists(), "fixture already exists");
        let db = RedDBRuntime::with_options(options).unwrap();
        for (table, column, count) in [
            ("items", "v", ROWS),
            ("probes", "p", if paged { PROBE_ROWS } else { 0 }),
        ] {
            if count == 0 {
                continue;
            }
            db.execute_query(&format!("CREATE TABLE {table} ({column} {kind})"))
                .unwrap();
            for start in (0..count).step_by(256) {
                let values: Vec<_> = (start..count.min(start + 256))
                    .map(|i| fixture_value(kind, large, i))
                    .collect();
                let params = (1..=values.len())
                    .map(|i| format!("(${i})"))
                    .collect::<Vec<_>>()
                    .join(",");
                db.execute_query_with_params(
                    &format!("INSERT INTO {table} ({column}) VALUES {params}"),
                    &values,
                )
                .unwrap();
            }
        }
        db.checkpoint().unwrap();
        return;
    }
    assert_eq!(action, "measure");
    let bytes = std::fs::metadata(path).unwrap().len();
    let start = Instant::now();
    let db = RedDBRuntime::with_options(options).unwrap();
    let open_us = start.elapsed().as_micros();
    if env::var_os("RUST_LOG").is_some() {
        let phases = db.lifecycle().cold_start_phases();
        let manager = db.db().store().get_collection("items").unwrap();
        eprintln!(
            "storage_ready_ms={} items_has_backing={}",
            phases
                .restore_ready_at_ms
                .saturating_sub(phases.restore_started_at_ms),
            manager.has_backing()
        );
    }
    let start = Instant::now();
    let all = db
        .execute_query("SELECT v FROM items")
        .unwrap()
        .result
        .records;
    let first_scan_us = start.elapsed().as_micros();
    let distinct = if kind == "ARRAY" && !large { 64 } else { ROWS };
    let mut occurrences = vec![0usize; distinct];
    for row in all {
        let v = row.get("v").unwrap();
        let i = match v {
            Value::RowRef(_, id) | Value::DocRef(_, id) | Value::VectorRef(_, id) => {
                usize::try_from(if large { u64::MAX - id } else { id - 1 }).unwrap()
            }
            Value::Array(items) => {
                let Value::Integer(n) = items[0] else {
                    panic!("expected an integer array")
                };
                usize::try_from(if large { i64::MAX - n } else { n }).unwrap()
            }
            _ => panic!("wrong type"),
        };
        assert_eq!(v, &fixture_value(kind, large, i));
        occurrences[i] += 1;
    }
    assert!(occurrences.iter().all(|&n| n == ROWS / distinct));
    if profile == "bounded" {
        bounded::measure(&db, kind, large, bytes);
        return;
    }
    let mut joins_us = Vec::new();
    if paged {
        let expected: Vec<_> = (0..PROBE_ROWS)
            .map(|i| fixture_value(kind, large, i))
            .collect();
        for iteration in 0..10 {
            let start = Instant::now();
            let result = db.execute_query(JOIN).unwrap().result.records;
            let elapsed = start.elapsed().as_micros();
            assert_eq!(result.len(), PROBE_ROWS);
            for v in &expected {
                assert!(result
                    .iter()
                    .any(|row| row.get("v").or_else(|| row.get("items.v")) == Some(v)));
            }
            if iteration != 0 {
                joins_us.push(elapsed);
            }
        }
    }
    println!(
        "{}",
        serde_json::json!({"open_us":open_us,"first_scan_us":first_scan_us,"joins_us":joins_us,"bytes":bytes})
    );
}
