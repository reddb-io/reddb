use super::{fixture_value, RedDBRuntime, JOIN, PROBE_ROWS, ROWS};
use serde_json::json;
use std::time::Instant;

#[cfg(windows)]
fn process_read_bytes() -> Option<u64> {
    use windows_sys::Win32::System::Threading::{
        GetCurrentProcess, GetProcessIoCounters, IO_COUNTERS,
    };
    let mut counters = IO_COUNTERS::default();
    // The pseudo-handle refers to this process and the output points to a live struct.
    assert_ne!(
        unsafe { GetProcessIoCounters(GetCurrentProcess(), &mut counters) },
        0
    );
    Some(counters.ReadTransferCount)
}

#[cfg(not(windows))]
fn process_read_bytes() -> Option<u64> {
    None
}

pub(super) fn measure(db: &RedDBRuntime, kind: &str, large: bool, bytes: u64) {
    let store = db.db().store();
    let pager = store.pager().unwrap();
    for name in ["items", "probes"] {
        assert!(store.get_collection(name).unwrap().has_backing());
    }
    let expected: Vec<_> = (0..PROBE_ROWS)
        .map(|i| fixture_value(kind, large, i))
        .collect();
    let mut samples = Vec::new();
    for iteration in 0..10 {
        let needle = fixture_value(kind, large, (iteration * 439) % ROWS);
        let operations = if iteration % 2 == 0 {
            ["join", "filter"]
        } else {
            ["filter", "join"]
        };
        for operation in operations {
            let before = pager.cache_stats();
            let read_before = process_read_bytes();
            let start = Instant::now();
            let rows = if operation == "join" {
                db.execute_query(JOIN)
            } else {
                db.execute_query_with_params(
                    "SELECT v FROM items WHERE v = $1",
                    std::slice::from_ref(&needle),
                )
            }
            .unwrap()
            .result
            .records;
            let elapsed = start.elapsed().as_micros();
            let read_bytes = process_read_bytes()
                .zip(read_before)
                .map(|(after, before)| after - before);
            let after = pager.cache_stats();
            if operation == "join" {
                assert_eq!(rows.len(), expected.len());
                for v in &expected {
                    assert!(rows
                        .iter()
                        .any(|row| row.get("v").or_else(|| row.get("items.v")) == Some(v)));
                }
            } else {
                assert_eq!(rows.len(), 1);
                assert_eq!(rows[0].get("v"), Some(&needle));
            }
            if iteration > 0 {
                samples.push(json!({"op":operation, "us":elapsed, "read_bytes":read_bytes,
                    "misses":after.misses-before.misses, "evictions":after.evictions-before.evictions}));
            }
        }
    }
    println!(
        "{}",
        json!({"bytes":bytes, "page_bytes":reddb_file::file_format::PAGED_PAGE_SIZE,
        "cache_pages":pager.cache_capacity(), "samples":samples})
    );
}
