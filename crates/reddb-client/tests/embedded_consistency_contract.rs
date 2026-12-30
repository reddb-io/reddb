#![cfg(feature = "embedded")]

use std::time::Duration;

use reddb_client::{
    bookmark_routing::{BookmarkTarget, CausalReadOptions},
    ErrorCode, QueryOptions, Reddb, ValueOut,
};

#[tokio::test]
async fn embedded_single_node_satisfies_strong_and_bounded_reads() {
    let db = Reddb::connect("memory://").await.expect("");
    db.query("CREATE TABLE readings (id INTEGER)")
        .await
        .expect("");
    db.query("INSERT INTO readings (id) VALUES (1)")
        .await
        .expect("");

    for options in [
        QueryOptions::strong(),
        QueryOptions::bounded_staleness(Duration::ZERO),
        QueryOptions::local(),
    ] {
        let result = db
            .query_with_options("SELECT id FROM readings", options)
            .await
            .expect("");
        assert_eq!(result.rows.len(), 1);
    }
}

#[tokio::test]
async fn embedded_rejects_external_causal_bookmark() {
    let db = Reddb::connect("memory://").await.expect("");
    let error = db
        .query_with_options(
            "SELECT 1",
            QueryOptions::causal(
                BookmarkTarget::new(3, 42),
                CausalReadOptions::with_deadline(Duration::from_millis(10)),
            ),
        )
        .await
        .expect_err("embedded runtime cannot validate an external cluster bookmark");
    assert_eq!(error.code, ErrorCode::ConsistencyUnsupported);
}

#[tokio::test]
async fn ram_and_temporary_uris_are_isolated_and_support_transactions() {
    for uri in ["memory://", "tmp://"] {
        let first = Reddb::connect(uri).await.expect("");
        let second = Reddb::connect(uri).await.expect("");
        for database in [&first, &second] {
            database
                .query("CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT)")
                .await
                .expect("");
        }
        for sql in [
            "BEGIN",
            "INSERT INTO items (id, name) VALUES (1, 'committed')",
            "COMMIT",
            "BEGIN",
            "INSERT INTO items (id, name) VALUES (2, 'discarded')",
            "ROLLBACK",
        ] {
            first.query(sql).await.expect(sql);
        }
        let rows = first.query("SELECT name FROM items").await.expect("").rows;
        assert_eq!(rows.len(), 1);
        assert!(rows[0].iter().any(|(column, value)| column == "name"
            && matches!(value, ValueOut::String(name) if name == "committed")));
        assert!(second
            .query("SELECT id FROM items")
            .await
            .expect("")
            .rows
            .is_empty());
        first.close().await.expect("");
        second.close().await.expect("");
    }
}

#[tokio::test]
async fn embedded_single_file_reopens_with_committed_data() {
    let directory = tempfile::tempdir().expect("");
    let path = directory.path().join("driver-contract.rdb");
    let normalized = path.to_string_lossy().replace('\\', "/");
    let uri = if normalized.starts_with('/') {
        format!("file://{normalized}")
    } else {
        format!("file:///{normalized}")
    };

    let first = Reddb::connect(&uri).await.expect("");
    first
        .query("CREATE TABLE durable_items (id INTEGER, name TEXT)")
        .await
        .expect("");
    first
        .query("INSERT INTO durable_items (id, name) VALUES (1, 'persisted')")
        .await
        .expect("");
    first.close().await.expect("");
    drop(first);

    let second = Reddb::connect(&uri).await.expect("");
    let result = second
        .query("SELECT name FROM durable_items WHERE id = 1")
        .await
        .expect("");
    assert_eq!(result.rows.len(), 1);
    assert!(result.rows[0].iter().any(|(column, value)| column == "name"
        && matches!(value, ValueOut::String(name) if name == "persisted")));
    second.close().await.expect("");
    drop(second);

    let artifacts = std::fs::read_dir(directory.path())
        .expect("")
        .map(|entry| entry.expect("").path())
        .collect::<Vec<_>>();
    assert_eq!(artifacts, [path]);
}
