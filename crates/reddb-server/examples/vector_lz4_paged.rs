use reddb_server::{RedDBOptions, RedDBRuntime, StorageDeployPreset};
use reddb_types::Value;
use serde_json::json;
use std::{env, path::Path, time::Instant};
#[path = "native_type_disk_audit/vector.rs"]
mod vector;

fn main() {
    let args: Vec<_> = env::args().skip(1).collect();
    let [action, arm, sample, path] = args.as_slice() else {
        panic!("write|read native|text JSON path");
    };
    let n = 4096;
    let inputs = vector::vector_inputs(sample, arm, n, n);
    let path = Path::new(path);
    let options = RedDBOptions::persistent(path)
        .with_storage_profile(StorageDeployPreset::PrimaryReplicaDev.selection())
        .expect("paged profile");
    assert_eq!(path.is_file(), action != "write");
    let start = Instant::now();
    let db = RedDBRuntime::with_options(options).expect("open paged database");
    let open_us = start.elapsed().as_micros();

    if action == "write" {
        let ty = if arm == "text" { "TEXT" } else { "VECTOR(128)" };
        db.execute_query(&format!("CREATE TABLE items (v {ty})"))
            .expect("create");
        let params = (1..=256)
            .map(|i| format!("(${i})"))
            .collect::<Vec<_>>()
            .join(",");
        let insert = format!("INSERT INTO items (v) VALUES {params}");
        let start = Instant::now();
        for chunk in inputs.chunks_exact(256) {
            db.execute_query_with_params(&insert, chunk)
                .expect("insert");
        }
        let insert_us = start.elapsed().as_micros();
        db.checkpoint().expect("checkpoint");
        let write_us = start.elapsed().as_micros();
        drop(db);
        println!("{}", json!({"insert_us":insert_us,"write_us":write_us}));
        return;
    }
    assert_eq!(action, "read");
    let mut expected: Vec<_> = inputs.iter().map(Value::to_bytes).collect();
    expected.sort_unstable();
    let mut scans = Vec::new();
    for _ in 0..6 {
        let start = Instant::now();
        let result = db
            .execute_query("SELECT v FROM items")
            .expect("scan")
            .result
            .records;
        scans.push(start.elapsed().as_micros());
        let mut observed: Vec<_> = result
            .iter()
            .map(|r| r.get("v").expect("column").to_bytes())
            .collect();
        observed.sort_unstable();
        assert_eq!(expected, observed);
    }
    println!("{}", json!({"open_us":open_us,"scans_us":scans}));
}
