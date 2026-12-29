#[path = "support/runtime_ext.rs"]
mod runtime_ext;
#[path = "support/tracked_alloc.rs"]
mod tracked_alloc;
use runtime_ext::RuntimeTestExt;
use std::sync::atomic::Ordering;
use tracked_alloc::{TrackedAllocator, LIVE_BYTES, PEAK_BYTES};

use reddb_server::RedDBRuntime;
use reddb_types::Value;

#[global_allocator]
static ALLOCATOR: TrackedAllocator = TrackedAllocator;

#[test]
fn vacuum_does_not_materialize_wide_live_payloads() {
    let runtime = RedDBRuntime::in_memory().expect("in-memory fixture opens");
    runtime.exec("SET CONFIG runtime.result_cache.enabled = false");
    runtime.exec("CREATE TABLE wide_rows (id INTEGER, payload JSON)");
    let payload = format!("{{\"value\":\"{}\"}}", "x".repeat(16 * 1024)).into_bytes();
    for start in (0_i64..5_000).step_by(100) {
        let mut params = Vec::with_capacity(200);
        let mut values = Vec::with_capacity(100);
        for id in start..start + 100 {
            params.push(Value::Integer(id));
            params.push(Value::Json(payload.clone()));
            values.push(format!("(${}, ${})", params.len() - 1, params.len()));
        }
        runtime
            .execute_query_with_params(
                &format!(
                    "INSERT INTO wide_rows (id, payload) VALUES {}",
                    values.join(",")
                ),
                &params,
            )
            .expect("insert fixture batch");
        if (start + 100) % 1_000 == 0 {
            eprintln!("seeded_rows={}", start + 100);
        }
    }

    let baseline = LIVE_BYTES.load(Ordering::Relaxed);
    PEAK_BYTES.store(baseline, Ordering::Relaxed);
    runtime.exec("VACUUM wide_rows");
    let extra_peak = PEAK_BYTES.load(Ordering::Relaxed).saturating_sub(baseline);
    eprintln!("vacuum_extra_peak_bytes={extra_peak}");
    assert!(
        extra_peak < 16 * 1024 * 1024,
        "header inspection allocated {extra_peak} extra bytes"
    );
    let count = runtime.exec("SELECT COUNT(*) AS total FROM wide_rows");
    assert_eq!(
        count.result.records[0]
            .get("total")
            .expect("count exists")
            .to_string(),
        "5000"
    );
}
