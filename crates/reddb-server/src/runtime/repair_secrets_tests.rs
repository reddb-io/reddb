//! `red repair-secrets` on a database that holds readable secrets. The rows
//! are written with the storage check turned off, as an older version did.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use reddb_file::{
    encode_append_only_segment, AppendOnlySegmentCodec, AppendOnlySegmentRow, OperationalManifest,
};
use reddb_types::Value;

use super::repair_secrets::{repair_plaintext_secrets, SecretRepairReport};
use crate::api::RedDBOptions;
use crate::application::ports::RuntimeEntityPort;
use crate::application::{CreateRowInput, CreateRowsBatchInput};
use crate::auth::{AuthConfig, AuthStore};
use crate::storage::cache::blob::INTERNAL_L2_COLLECTION;
use crate::storage::cache::BlobCachePut;
use crate::storage::unified::store::secret_guard::with_plaintext_allowed;
use crate::storage::unified::MetadataValue;
use crate::storage::{
    EntityData, EntityId, EntityKind, RowData, StorageDeployPreset, UnifiedEntity,
};
use crate::RedDBRuntime;

const FOREIGN_HASH: &str = "$2b$12$abcdefghijklmnopqrstuvABCDEFGHIJKLMNOPQRSTUV0123456789a";

/// How a database keeps its rows.
#[derive(Clone, Copy, Debug)]
enum Format {
    /// Pages, with all rows in memory.
    PagesInMemory,
    /// What `red server` creates: pages, with the rows only on disk after a
    /// checkpoint or a restart.
    PagesOnDisk,
    /// What the embedded drivers create: a snapshot and its log in one file.
    Snapshot,
}

const FORMATS: [Format; 3] = [Format::PagesInMemory, Format::PagesOnDisk, Format::Snapshot];

/// Opens the database with the vault it has. The snapshot format has no
/// vault, so `key` stands in for the application's own key store.
fn open(path: &Path, format: Format, key: &Arc<AuthStore>) -> Result<RedDBRuntime, String> {
    let options = options(path, format)?.with_background_work(false);
    open_with(options, key)
}

fn options(path: &Path, format: Format) -> Result<RedDBOptions, String> {
    match format {
        Format::PagesInMemory => RedDBOptions::persistent(path)
            .with_storage_profile(StorageDeployPreset::Serverless.selection())
            .map_err(|error| error.to_string()),
        Format::PagesOnDisk => Ok(RedDBOptions::persistent(path)),
        Format::Snapshot => {
            RedDBOptions::embedded_single_file(path).map_err(|error| error.to_string())
        }
    }
}

fn open_with(options: RedDBOptions, key: &Arc<AuthStore>) -> Result<RedDBRuntime, String> {
    let runtime = RedDBRuntime::with_options(options).map_err(|error| error.to_string())?;
    let auth = match runtime.db().store().pager() {
        Some(pager) => Arc::new(
            AuthStore::with_vault_passphrase(
                AuthConfig::default(),
                Arc::clone(pager),
                "test passphrase",
            )
            .map_err(|error| error.to_string())?,
        ),
        None => Arc::clone(key),
    };
    auth.ensure_vault_secret_key();
    runtime.set_auth_store(auth);
    Ok(runtime)
}

fn key() -> Arc<AuthStore> {
    Arc::new(AuthStore::new(AuthConfig::default()))
}

fn run(runtime: &RedDBRuntime, sql: &str) {
    if let Err(error) = runtime.execute_query(sql) {
        panic!("{sql}: {error}");
    }
}

fn count(runtime: &RedDBRuntime, table: &str, predicate: &str) -> usize {
    let sql = format!("SELECT id FROM {table} WHERE {predicate}");
    match runtime.execute_query(&sql) {
        Ok(result) => result.result.records.len(),
        Err(error) => panic!("{sql}: {error}"),
    }
}

fn password(text: &str) -> Value {
    Value::Password(format!("@@plain@@{text}"))
}

fn secret(text: &str) -> Value {
    Value::Secret(format!("@@plain@@{text}").into_bytes())
}

fn repair(
    source: &Path,
    new: &Path,
    format: Format,
    key: &Arc<AuthStore>,
) -> Result<SecretRepairReport, String> {
    repair_plaintext_secrets(source, new, &|path, read_only| {
        if read_only {
            open_read_only(path, format)
        } else {
            open(path, format, key)
        }
    })
    .map_err(|error| error.to_string())
}

fn open_read_only(path: &Path, format: Format) -> Result<RedDBRuntime, String> {
    let options = options(path, format)?
        .with_background_work(false)
        .with_read_only(true);
    RedDBRuntime::with_options(options).map_err(|error| error.to_string())
}

fn old_rows(runtime: &RedDBRuntime, table: &str, rows: Vec<Vec<(&str, Value)>>) {
    old_rows_with(runtime, table, rows, Vec::new());
}

fn old_rows_with(
    runtime: &RedDBRuntime,
    table: &str,
    rows: Vec<Vec<(&str, Value)>>,
    metadata: Vec<(String, MetadataValue)>,
) {
    let rows = rows
        .into_iter()
        .map(|fields| CreateRowInput {
            collection: table.to_string(),
            fields: fields
                .into_iter()
                .map(|(name, value)| (name.to_string(), value))
                .collect(),
            metadata: metadata.clone(),
            node_links: Vec::new(),
            vector_links: Vec::new(),
        })
        .collect();
    with_plaintext_allowed(|| {
        runtime.create_rows_batch(CreateRowsBatchInput {
            collection: table.to_string(),
            rows,
            suppress_events: false,
        })
    })
    .expect("rows of an older version");
}

/// A row that the current type checks would refuse.
fn untyped_row(runtime: &RedDBRuntime, table: &str, fields: Vec<(&str, Value)>) {
    let (names, values) = fields
        .into_iter()
        .map(|(name, value)| (name.to_string(), value))
        .unzip();
    let entity = UnifiedEntity::new(
        EntityId::new(0),
        EntityKind::TableRow {
            table: Arc::from(table),
            row_id: 0,
        },
        EntityData::Row(RowData::with_names(values, names)),
    );
    runtime
        .db()
        .store()
        .insert_auto(table, entity)
        .expect("untyped row");
}

fn write_old_database(runtime: &RedDBRuntime) {
    for sql in [
        "CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT, pw PASSWORD, tok SECRET)",
        "CREATE INDEX users_name ON users (name)",
        "CREATE TABLE typed (id INTEGER, pw PASSWORD, tok SECRET)",
        "CREATE TABLE many (id INTEGER, tok SECRET)",
        "CREATE TABLE clean (id INTEGER, name TEXT)",
        "CREATE TABLE expiring (id INTEGER, tok SECRET)",
        "CREATE QUEUE jobs",
        "INSERT INTO users (id, name, pw, tok) VALUES (1, 'good', PASSWORD('right'), SECRET('hidden'))",
        "INSERT INTO clean (id, name) VALUES (1, 'a'), (2, 'b')",
        "INSERT INTO people NODE (label, age) VALUES ('ann', 30), ('bob', 40)",
        "INSERT INTO vecs VECTOR (dense, content) VALUES ([0.1, 0.2, 0.3], 'one'), ([0.3, 0.2, 0.1], 'two')",
        "INSERT INTO notes DOCUMENT VALUES ({\"title\": \"a\"})",
        "INSERT INTO settings KV (key, value) VALUES ('a', 'x')",
        "QUEUE PUSH jobs 'work'",
    ] {
        run(runtime, sql);
    }
    let user = |id: i64| {
        vec![
            ("id", Value::Integer(id)),
            ("name", Value::text(format!("user{id}"))),
            ("pw", password(&format!("zqold{id}"))),
            ("tok", secret(&format!("zqoldt{id}"))),
        ]
    };
    old_rows(runtime, "users", vec![user(2), user(3), user(4)]);
    run(runtime, "DELETE FROM users WHERE id = 4");
    run(runtime, "UPDATE users SET name = 'moved' WHERE id = 3");
    // The time of this row is over before the repair starts.
    old_rows_with(
        runtime,
        "expiring",
        vec![vec![
            ("id", Value::Integer(1)),
            ("tok", secret("zqoldgone")),
        ]],
        vec![(
            "_expires_at".to_string(),
            MetadataValue::Timestamp(crate::utils::now_unix_millis() + 1),
        )],
    );
    // More than one batch.
    old_rows(
        runtime,
        "many",
        (0..300)
            .map(|id| {
                vec![
                    ("id", Value::Integer(id)),
                    ("tok", secret(&format!("zqoldm{id}"))),
                ]
            })
            .collect(),
    );
    old_rows(
        runtime,
        "lists",
        vec![vec![
            ("id", Value::Integer(1)),
            (
                "v",
                Value::Array(vec![password("zqolda"), Value::Integer(5)]),
            ),
        ]],
    );
    for (id, pw) in [(1, "zqoldtext"), (2, FOREIGN_HASH)] {
        untyped_row(
            runtime,
            "typed",
            vec![
                ("id", Value::Integer(id)),
                ("pw", Value::text(pw)),
                ("tok", Value::text(format!("zqoldtok{id}"))),
            ],
        );
    }
    // The new folder starts without the result cache.
    runtime
        .result_blob_cache()
        .put(
            "runtime.result_cache",
            "SELECT id FROM users WHERE VERIFY_PASSWORD(pw, 'zqoldtyped') = TRUE",
            BlobCachePut::new(b"zqoldtyped".to_vec()),
        )
        .expect("cached query");
}

fn files(dir: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    let mut found = BTreeMap::new();
    for entry in std::fs::read_dir(dir).expect("folder") {
        let path = entry.expect("entry").path();
        if path.is_dir() {
            found.extend(files(&path));
        } else {
            found.insert(path.clone(), std::fs::read(&path).expect("file"));
        }
    }
    found
}

fn files_with(dir: &Path, needle: &str) -> Vec<PathBuf> {
    files(dir)
        .into_iter()
        .filter(|(_, bytes)| {
            bytes
                .windows(needle.len())
                .any(|part| part == needle.as_bytes())
        })
        .map(|(path, _)| path)
        .collect()
}

/// Stored entities of each collection, in memory or on disk, with old row
/// versions and expired rows. The repair empties the result cache, and a
/// checkpoint rewrites the storage's own notes.
fn counts(runtime: &RedDBRuntime) -> BTreeMap<String, usize> {
    let db = runtime.db();
    let store = db.store();
    store
        .list_collections()
        .into_iter()
        .filter(|name| ![INTERNAL_L2_COLLECTION, "red.storage.metadata"].contains(&name.as_str()))
        .map(|name| {
            let mut entities = 0;
            if let Some(manager) = store.get_collection(&name) {
                manager
                    .try_for_each_entity(usize::MAX, |_| {
                        entities += 1;
                        true
                    })
                    .expect("stored rows");
            }
            (name, entities)
        })
        .collect()
}

#[test]
fn repaired_copy_has_every_row_and_no_readable_secret() {
    for (format, checkpointed) in FORMATS
        .into_iter()
        .flat_map(|format| [(format, true), (format, false)])
    {
        let label = format!("{format:?}, checkpointed {checkpointed}");
        let dir = tempfile::tempdir().expect("temp dir");
        let old = dir.path().join("old");
        std::fs::create_dir(&old).expect("old folder");
        let source = old.join("data.rdb");
        let key = key();
        let runtime = open(&source, format, &key).expect("open");
        write_old_database(&runtime);
        if checkpointed {
            runtime.checkpoint().expect("checkpoint");
        }
        let expected = counts(&runtime);
        // Three current rows, the row before the update and the deleted row.
        assert_eq!(expected["users"], 5, "{label}");
        assert_eq!(expected["expiring"], 1, "{label}");
        drop(runtime);
        for needle in ["zqold2", "zqoldtyped"] {
            assert!(!files_with(&old, needle).is_empty(), "{label}: {needle}");
        }
        let before = files(&old);

        let new = dir.path().join("new");
        let report =
            repair(&source, &new, format, &key).unwrap_or_else(|error| panic!("{label}: {error}"));
        assert_eq!(files(&old), before, "{label}: the source changed");
        assert!(!dir.path().join("new.repairing").exists(), "{label}");
        let tables: Vec<_> = report.rows.keys().map(String::as_str).collect();
        assert_eq!(
            tables,
            ["expiring", "lists", "many", "typed", "users"],
            "{label}"
        );
        assert_eq!(report.rows["many"], 300, "{label}");
        assert_eq!(report.unknown, BTreeMap::from([("typed".to_string(), 1)]));
        assert!(report.files.is_empty(), "{label}: {:?}", report.files);
        for needle in ["zqold", "@@plain@@"] {
            assert_eq!(
                files_with(&new, needle),
                Vec::<PathBuf>::new(),
                "{label}: {needle}"
            );
        }

        for reopened in [false, true] {
            let label = format!("{label}, reopened {reopened}");
            let path = new.join("data.rdb");
            // The second start is the one of a normal server.
            let options = options(&path, format)
                .expect("options")
                .with_background_work(reopened);
            let runtime = open_with(options, &key).expect("open the new file");
            if !reopened {
                assert_eq!(counts(&runtime), expected, "{label}");
            }
            for (table, predicate, rows) in [
                ("users", "id = 1 AND VERIFY_PASSWORD(pw, 'right') = TRUE", 1),
                (
                    "users",
                    "id = 2 AND VERIFY_PASSWORD(pw, 'zqold2') = TRUE",
                    1,
                ),
                ("users", "id = 2 AND VERIFY_PASSWORD(pw, 'wrong') = TRUE", 0),
                (
                    "users",
                    "id = 3 AND VERIFY_PASSWORD(pw, 'zqold3') = TRUE",
                    1,
                ),
                ("users", "id = 1 AND tok = 'hidden'", 1),
                ("users", "id = 3 AND tok = 'zqoldt3'", 1),
                ("users", "name = 'moved'", 1),
                ("users", "name = 'user3'", 0),
                ("users", "id = 4", 0),
                ("many", "id = 299 AND tok = 'zqoldm299'", 1),
                (
                    "typed",
                    "id = 1 AND VERIFY_PASSWORD(pw, 'zqoldtext') = TRUE",
                    1,
                ),
                ("typed", "id = 2 AND tok = 'zqoldtok2'", 1),
                ("clean", "id > 0", 2),
            ] {
                assert_eq!(
                    count(&runtime, table, predicate),
                    rows,
                    "{label}: {table}: {predicate}"
                );
            }
            let left = runtime.plaintext_secret_report().expect("report");
            assert!(left.rows.is_empty(), "{label}: {:?}", left.rows);
            assert_eq!(left.unknown["typed"], 1, "{label}");
            if !reopened {
                run(
                    &runtime,
                    "INSERT INTO users (id, name, pw, tok) VALUES (10, 'x', PASSWORD('a'), SECRET('b')), (11, 'y', PASSWORD('c'), SECRET('d'))",
                );
            } else {
                assert_eq!(count(&runtime, "users", "tok = 'd'"), 1, "{label}");
            }
        }
    }
}

#[test]
fn refused_repair_leaves_nothing_behind() {
    for format in FORMATS {
        let dir = tempfile::tempdir().expect("temp dir");
        let old = dir.path().join("old");
        std::fs::create_dir(&old).expect("old folder");
        let source = old.join("data.rdb");
        let new = dir.path().join("new");
        let stage = dir.path().join("new.repairing");
        let key = key();
        let runtime = open(&source, format, &key).expect("open");
        run(&runtime, "CREATE TABLE many (id INTEGER, tok SECRET)");
        old_rows(
            &runtime,
            "many",
            vec![vec![("id", Value::Integer(1)), ("tok", secret("zqold1"))]],
        );
        runtime.checkpoint().expect("checkpoint");
        let repair = |key: Option<&Arc<AuthStore>>| match key {
            Some(key) => repair(&source, &new, format, key),
            None => repair_plaintext_secrets(&source, &new, &|_, _| Err("no vault key".into()))
                .map_err(|error| error.to_string()),
        };

        let error = repair(Some(&key)).expect_err("the database is open");
        assert!(
            error.contains("in use") || error.contains("already open"),
            "{format:?}: {error}"
        );
        drop(runtime);

        assert_eq!(repair(None).expect_err("no key"), "no vault key");
        assert!(!new.exists() && !stage.exists(), "{format:?}");

        std::fs::create_dir(&stage).expect("stage");
        let error = repair(Some(&key)).expect_err("left over");
        assert!(error.contains("left over"), "{format:?}: {error}");
        assert!(stage.exists(), "{format:?}: only the user deletes it");
        std::fs::remove_dir(&stage).expect("stage");

        // The server does not know what an unknown store holds.
        let unknown = reddb_file::support_dir_for(&source).join("wal");
        std::fs::create_dir_all(&unknown).expect("unknown folder");
        std::fs::write(unknown.join("log"), b"rows").expect("unknown log");
        let error = repair(Some(&key)).expect_err("unknown store");
        assert!(error.contains("not supported"), "{format:?}: {error}");
        assert!(!new.exists() && !stage.exists(), "{format:?}");
        std::fs::remove_dir_all(&unknown).expect("unknown folder");

        // The new file does not have the rows: here it is another database.
        let other = dir.path().join("other.rdb");
        let runtime = open(&other, format, &key).expect("another database");
        runtime.checkpoint().expect("checkpoint");
        drop(runtime);
        let error = repair_plaintext_secrets(&source, &new, &|path, read_only| {
            if read_only {
                open_read_only(&other, format)
            } else {
                open(path, format, &key)
            }
        })
        .expect_err("a row is missing")
        .to_string();
        assert!(
            error.contains("'many' has 0 of 1 current rows"),
            "{format:?}: {error}"
        );
        assert!(!new.exists() && !stage.exists(), "{format:?}");

        let error = repair_plaintext_secrets(&source, &new, &|path, _| {
            open_with(options(path, format)?, &key)
        })
        .expect_err("the server may remove rows meanwhile")
        .to_string();
        assert!(error.contains("background work"), "{format:?}: {error}");
        assert!(!new.exists() && !stage.exists(), "{format:?}");

        assert_eq!(repair(Some(&key)).expect("repair").rows["many"], 1);
        let error = repair(Some(&key)).expect_err("the destination exists");
        assert!(error.contains("exists already"), "{format:?}: {error}");
    }
}

/// Up to v1.28.25, a checkpoint also wrote queue messages and append-only rows
/// into files that no later version reads. The repair doesn't change these old
/// copies, so none of them may reach the new folder.
#[test]
fn old_row_copies_stay_behind() {
    for format in FORMATS {
        let dir = tempfile::tempdir().expect("temp dir");
        let old = dir.path().join("old");
        std::fs::create_dir(&old).expect("old folder");
        let source = old.join("data.rdb");
        let key = key();
        let runtime = open(&source, format, &key).expect("open");
        run(
            &runtime,
            "CREATE TABLE events (id INT, msg TEXT) APPEND ONLY",
        );
        run(
            &runtime,
            "INSERT INTO events (id, msg) VALUES (1, 'a'), (2, 'b')",
        );
        drop(runtime);

        let manifest = OperationalManifest::for_db_path(&source);
        let codec = AppendOnlySegmentCodec::None;
        for id in [1, 2] {
            let row = AppendOnlySegmentRow {
                primary_key: vec![id],
                payload: b"@@plain@@zqoldcopy".to_vec(),
            };
            let bytes = encode_append_only_segment(codec, &[row]).expect("segment");
            manifest
                .publish_append_only_segment("events", id.into(), codec, &bytes)
                .expect("publish");
        }
        // A crash left these two behind. The first was found by a later start.
        let quarantined = manifest.quarantine_path_for_test("events-000000000003.raos");
        std::fs::write(quarantined, "zqoldcopy").expect("quarantined file");
        let unpublished = manifest.append_only_segment_path_for_test("events-000000000004.raos");
        std::fs::write(unpublished, "zqoldcopy").expect("unpublished file");
        let copies = |dir: &Path| {
            files(dir)
                .into_keys()
                .filter(|path| path.to_string_lossy().contains(".raos"))
                .count()
        };
        assert_eq!(copies(&old), 4, "{format:?}");
        let before = files(&old);

        let new = dir.path().join("new");
        let report = repair(&source, &new, format, &key)
            .unwrap_or_else(|error| panic!("{format:?}: {error}"));
        assert!(report.is_clean(), "{format:?}: {report:?}");
        assert_eq!(files(&old), before, "{format:?}: the source changed");
        assert_eq!(copies(&new), 0, "{format:?}");
        assert_eq!(files_with(&new, "zqoldcopy"), Vec::<PathBuf>::new());

        let path = new.join("data.rdb");
        for _ in 0..2 {
            let options = options(&path, format).expect("options");
            let runtime = open_with(options, &key).expect("open the new file");
            assert_eq!(count(&runtime, "events", "id > 0"), 2, "{format:?}");
        }
        let left = OperationalManifest::for_db_path(&path).append_only_segments();
        assert!(left.expect("manifest").is_empty(), "{format:?}");
    }
}

/// Without background work, a database keeps what a running server removes.
#[test]
fn database_without_background_work_keeps_old_versions_and_expired_rows() {
    for format in FORMATS {
        let dir = tempfile::tempdir().expect("temp dir");
        let path = dir.path().join("data.rdb");
        let key = key();
        let runtime = open(&path, format, &key).expect("open");
        write_old_database(&runtime);
        let expected = counts(&runtime);
        // Longer than the pause between two cleanups.
        std::thread::sleep(std::time::Duration::from_secs(2));
        // A write that needs memory may not clean up either.
        assert_eq!(runtime.try_reclaim_history_burst_for_test(), 0);
        assert_eq!(counts(&runtime), expected, "{format:?}");
        drop(runtime);

        let server = open_with(options(&path, format).expect("options"), &key).expect("server");
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
        loop {
            // A busy machine makes the server postpone its own cleanup.
            server.sweep_individual_ttl_tick(1024);
            server.try_reclaim_history_burst_for_test();
            let left = counts(&server);
            if left["users"] == 3 && left["expiring"] == 0 {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "{format:?}: the server did not clean up: {left:?}"
            );
            std::thread::sleep(std::time::Duration::from_millis(50));
        }
    }
}
