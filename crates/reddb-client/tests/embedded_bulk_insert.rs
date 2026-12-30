#![cfg(feature = "embedded")]

use std::path::{Path, PathBuf};

use reddb_client::embedded::EmbeddedClient;
use reddb_client::{JsonValue, ValueOut};

struct TempDbPath {
    _dir: tempfile::TempDir,
    path: PathBuf,
}

impl std::ops::Deref for TempDbPath {
    type Target = Path;
    fn deref(&self) -> &Path {
        &self.path
    }
}

fn unique_db_path(label: &str) -> TempDbPath {
    let dir = tempfile::Builder::new()
        .prefix(&format!("reddb-test-bulk-{label}-"))
        .tempdir()
        .expect("");
    let path = dir.path().join(format!("reddb-bulk-{label}.rdb"));
    TempDbPath { _dir: dir, path }
}

fn stats_metric(db: &EmbeddedClient, collection: &str, metric: &str) -> u64 {
    let result = db
        .query(&format!(
            "SELECT value FROM red.stats WHERE collection = '{collection}' \
             AND metric = '{metric}'"
        ))
        .expect("");
    let row = result.rows.first().expect("");
    let value = row
        .iter()
        .find(|(name, _)| name == "value")
        .map(|(_, value)| value)
        .expect("");
    match value {
        ValueOut::Integer(value) if *value >= 0 => *value as u64,
        other => panic!("{metric} {other:?}"),
    }
}

fn rows(n: usize) -> Vec<JsonValue> {
    (0..n)
        .map(|i| {
            JsonValue::object([
                ("name", JsonValue::string(format!("user_{i}"))),
                ("age", JsonValue::number(20.0 + i as f64)),
            ])
        })
        .collect()
}

#[test]
fn bulk_insert_emits_one_wal_record_per_batch() {
    const N: usize = 50;
    let bulk_path = unique_db_path("bulk");
    let bulk_lag = {
        let db = EmbeddedClient::open(bulk_path.to_path_buf()).expect("");
        let inserted = db.bulk_insert("users", &rows(N)).expect("");
        assert_eq!(inserted.affected, N as u64);
        assert_eq!(inserted.ids.len(), N);
        let after = stats_metric(&db, "users", "pending_wal_records");
        drop(db);
        after
    };
    let perrow_path = unique_db_path("perrow");
    let perrow_lag = {
        let db = EmbeddedClient::open(perrow_path.to_path_buf()).expect("");
        for i in 0..N {
            let sql = format!(
                "INSERT INTO users (name, age) VALUES ('user_{i}', {})",
                20 + i
            );
            db.query(&sql).expect("");
        }
        let after = stats_metric(&db, "users", "pending_wal_records");
        drop(db);
        after
    };

    eprintln!(
        "pending WAL records for {N} rows: bulk_insert={bulk_lag}, per-row={perrow_lag} (delta {})",
        perrow_lag.saturating_sub(bulk_lag)
    );
    assert!(perrow_lag >= bulk_lag + N as u64 / 2);
}

#[test]
fn bulk_insert_round_trip() {
    let path = unique_db_path("round-trip");
    let db = EmbeddedClient::open(path.to_path_buf()).expect("");

    let inserted = db
        .bulk_insert(
            "items",
            &[
                JsonValue::object([
                    ("sku", JsonValue::string("A1")),
                    ("qty", JsonValue::number(3.0)),
                ]),
                JsonValue::object([
                    ("sku", JsonValue::string("B2")),
                    ("qty", JsonValue::number(7.0)),
                ]),
                JsonValue::object([
                    ("sku", JsonValue::string("C3")),
                    ("qty", JsonValue::number(11.0)),
                ]),
            ],
        )
        .expect("");
    assert_eq!(inserted.affected, 3);
    assert_eq!(inserted.ids.len(), 3);

    let result = db.query("SELECT sku, qty FROM items").expect("");
    assert_eq!(result.rows.len(), 3);

    drop(db);
}

#[test]
fn bulk_insert_heterogeneous_payloads_still_work() {
    let path = unique_db_path("hetero");
    let db = EmbeddedClient::open(path.to_path_buf()).expect("");

    let inserted = db
        .bulk_insert(
            "events",
            &[
                JsonValue::object([
                    ("kind", JsonValue::string("login")),
                    ("user", JsonValue::string("alice")),
                ]),
                JsonValue::object([("kind", JsonValue::string("logout"))]),
            ],
        )
        .expect("");
    assert_eq!(inserted.affected, 2);
    assert_eq!(inserted.ids.len(), 2);

    let result = db.query("SELECT kind FROM events").expect("");
    assert_eq!(result.rows.len(), 2);

    drop(db);
}

#[test]
fn bulk_insert_empty_is_noop() {
    let path = unique_db_path("empty");
    let db = EmbeddedClient::open(path.to_path_buf()).expect("");
    let inserted = db.bulk_insert("anything", &[]).expect("");
    assert_eq!(inserted.affected, 0);
    assert!(inserted.ids.is_empty());
    drop(db);
}

#[test]
fn insert_and_one_row_bulk_insert_advance_projection_lag_equally() {
    let insert_path = unique_db_path("insert-one");
    let insert_lag = {
        let db = EmbeddedClient::open(insert_path.to_path_buf()).expect("");
        let res = db
            .insert(
                "users",
                &JsonValue::object([
                    ("name", JsonValue::string("solo".to_string())),
                    ("age", JsonValue::number(42.0)),
                ]),
            )
            .expect("");
        assert_eq!(res.affected, 1);
        let after = stats_metric(&db, "users", "pending_wal_records");
        drop(db);
        after
    };
    let bulk_path = unique_db_path("bulk-one");
    let bulk_lag = {
        let db = EmbeddedClient::open(bulk_path.to_path_buf()).expect("");
        let inserted = db
            .bulk_insert(
                "users",
                &[JsonValue::object([
                    ("name", JsonValue::string("solo".to_string())),
                    ("age", JsonValue::number(42.0)),
                ])],
            )
            .expect("");
        assert_eq!(inserted.affected, 1);
        assert_eq!(inserted.ids.len(), 1);
        let after = stats_metric(&db, "users", "pending_wal_records");
        drop(db);
        after
    };

    eprintln!("pending WAL records for 1 row: insert={insert_lag}, bulk_insert(1)={bulk_lag}");
    assert_eq!(insert_lag, bulk_lag);
}

#[test]
fn insert_round_trip() {
    let path = unique_db_path("insert-round-trip");
    let db = EmbeddedClient::open(path.to_path_buf()).expect("");

    let res = db
        .insert(
            "items",
            &JsonValue::object([
                ("sku", JsonValue::string("X9".to_string())),
                ("qty", JsonValue::number(13.0)),
            ]),
        )
        .expect("");
    assert_eq!(res.affected, 1);
    let rid = res.rid.expect("");

    let result = db.query("SELECT rid, sku, qty FROM items").expect("");
    assert_eq!(result.rows.len(), 1);
    let returned_rid = result.rows[0]
        .iter()
        .find_map(|(name, value)| (name == "rid").then_some(value.to_string()))
        .expect("");
    assert_eq!(rid, returned_rid);

    drop(db);
}
