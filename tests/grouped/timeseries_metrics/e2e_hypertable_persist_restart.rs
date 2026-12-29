#[path = "../../support/mod.rs"]
mod support;

use support::{checkpoint_and_reopen, PersistentDbPath};

use reddb::application::ExecuteQueryInput;
use reddb::storage::timeseries::ChunkMeta;

const DAY_NS: u64 = 86_400_000_000_000;
const HOUR_NS: u64 = 3_600_000_000_000;

fn chunk_fingerprint(m: &ChunkMeta) -> (u64, u64, u64, u64, u64, bool, Option<u64>) {
    (
        m.id.start_ns,
        m.end_ns_exclusive,
        m.row_count,
        m.min_ts_ns,
        m.max_ts_ns,
        m.sealed,
        m.ttl_override_ns,
    )
}

#[test]
fn hypertable_chunk_metadata_survives_restart() {
    let path = PersistentDbPath::new("hypertable_persist_restart");
    let rt = path.open_runtime();
    let q = &rt;
    let day0 = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock")
        .as_nanos() as u64
        / DAY_NS
        * DAY_NS;

    q.execute(ExecuteQueryInput {
        query: "CREATE HYPERTABLE metrics TIME_COLUMN ts CHUNK_INTERVAL '1d' TTL '7d'".into(),
    })
    .expect("create hypertable ok");

    {
        let db = rt.db();
        let reg = db.hypertables();
        for t in [day0 + 10, day0 + 100, day0 + DAY_NS - 1] {
            reg.route("metrics", t).expect("route day-0");
        }
        reg.route("metrics", day0 + DAY_NS + 5)
            .expect("route day-1");
        reg.route("metrics", day0 + 2 * DAY_NS + 9)
            .expect("route day-2");
        let last = reg
            .route("metrics", day0 + 5 * DAY_NS)
            .expect("route day-5");

        assert!(reg.seal_chunk(&last));
        assert!(reg.set_chunk_ttl_ns(&last, Some(3 * HOUR_NS)));
    }

    let before: Vec<_> = rt
        .db()
        .hypertables()
        .show_chunks("metrics")
        .iter()
        .map(chunk_fingerprint)
        .collect();
    assert_eq!(before.len(), 4, "four chunks allocated pre-restart");

    let rt = checkpoint_and_reopen(&path, rt);

    let spec = rt
        .db()
        .hypertables()
        .get("metrics")
        .expect("hypertable spec recovered after restart");
    assert_eq!(spec.time_column, "ts");
    assert_eq!(spec.chunk_interval_ns, DAY_NS);
    assert_eq!(
        spec.default_ttl_ns,
        Some(7 * DAY_NS),
        "default TTL recovered after restart"
    );

    let after: Vec<_> = rt
        .db()
        .hypertables()
        .show_chunks("metrics")
        .iter()
        .map(chunk_fingerprint)
        .collect();
    assert_eq!(
        after, before,
        "chunk metadata must be recovered identical to pre-restart"
    );

    let recovered = rt.db().hypertables().show_chunks("metrics");
    let last = recovered
        .iter()
        .find(|c| c.id.start_ns == day0 + 5 * DAY_NS)
        .expect("day-5 chunk recovered");
    assert!(last.sealed, "sealed flag must survive restart");
    assert_eq!(last.ttl_override_ns, Some(3 * HOUR_NS));

    let db = rt.db();
    let reg = db.hypertables();
    let routed = reg
        .route("metrics", day0 + 42)
        .expect("route after restart");
    assert_eq!(routed.start_ns, day0, "post-restart write routes to day-0");
    assert_eq!(
        reg.show_chunks("metrics").len(),
        4,
        "post-restart write must not allocate a new chunk"
    );
    let first = reg
        .show_chunks("metrics")
        .into_iter()
        .find(|c| c.id.start_ns == day0)
        .expect("day-0 chunk");
    assert_eq!(
        first.row_count, 4,
        "3 pre-restart rows + 1 post-restart row in day-0 chunk"
    );
}

#[test]
fn non_hypertable_database_persists_no_hypertables() {
    let path = PersistentDbPath::new("no_hypertable_persist");
    let rt = path.open_runtime();
    let q = &rt;
    q.execute(ExecuteQueryInput {
        query: "CREATE TABLE plain (id INTEGER, name TEXT)".into(),
    })
    .expect("create table ok");

    let rt = checkpoint_and_reopen(&path, rt);
    assert!(
        rt.db().hypertables().is_empty(),
        "no hypertables should be registered after restart"
    );
}
