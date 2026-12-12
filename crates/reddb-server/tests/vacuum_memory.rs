//! VACUUM must not clone live row payloads just to inspect MVCC headers.
#[path = "support/tracked_alloc.rs"]
mod tracked_alloc;

use reddb_server::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;

#[test]
fn vacuum_does_not_materialize_wide_live_payloads() {
    let runtime =
        RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("in-memory fixture opens");
    runtime
        .execute_query("SET CONFIG runtime.result_cache.enabled = false")
        .expect("disable cache");
    runtime
        .execute_query("CREATE TABLE wide_rows (id INTEGER, payload JSON)")
        .expect("create table");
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

    let (_, extra_peak, _) = tracked_alloc::measure(|| {
        runtime
            .execute_query("VACUUM wide_rows")
            .expect("vacuum succeeds")
    });
    eprintln!("vacuum_extra_peak_bytes={extra_peak}");
    assert!(
        extra_peak < 16 * 1024 * 1024,
        "header inspection allocated {extra_peak} extra bytes"
    );
    let count = runtime
        .execute_query("SELECT COUNT(*) AS total FROM wide_rows")
        .expect("count");
    assert_eq!(
        count.result.records[0]
            .get("total")
            .expect("count")
            .to_string(),
        "5000"
    );
}
