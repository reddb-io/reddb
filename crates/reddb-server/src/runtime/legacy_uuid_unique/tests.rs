use super::*;
use crate::{RedDBOptions, StorageDeployPreset};
use std::path::Path;
use std::process::{Command, Stdio};
use std::sync::{Arc, Barrier};

const UUID: &str = "aabbccdd-0011-2233-4455-66778899aabb";
const ALT: &str = "AABBCCDD00112233445566778899AABB";
const SECOND: &str = "00000000-0000-0000-0000-000000000002";
const THIRD: &str = "00000000-0000-0000-0000-000000000003";
const TABLE: &str = "assets";

thread_local! {
    pub(super) static FORCE_SCAN: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    pub(super) static OBSERVATION: std::cell::Cell<Option<(bool, std::time::Duration)>> = const { std::cell::Cell::new(None) };
}

fn options(path: &Path, paged: bool) -> RedDBOptions {
    let options = RedDBOptions::persistent(path).with_memory_budget(128 << 20);
    if paged {
        options
            .with_storage_profile(StorageDeployPreset::PrimaryReplicaDev.selection())
            .expect("paged profile")
    } else {
        options
    }
}

fn open(path: &Path, paged: bool) -> RedDBRuntime {
    let options = options(path, paged);
    if paged {
        crate::storage::RedDB::with_disk_residency_for_qualification(|| {
            RedDBRuntime::with_options(options)
        })
    } else {
        RedDBRuntime::with_options(options)
    }
    .expect("open database")
}

// Encode the old physical representation below SQL's current UUID coercion.
// Build the real secondary indexes over those rows before closing the file.
fn seed(path: &Path, paged: bool, tokens: &[Value], standalone: bool) {
    let rt = open(path, paged);
    let unique = if standalone { "" } else { " UNIQUE" };
    rt.execute_query(&format!(
        "CREATE TABLE assets (id INTEGER, token UUID{unique}, payload TEXT)"
    ))
    .expect("DDL");
    rt.execute_query("CREATE TABLE other_rows (id INTEGER)")
        .expect("unaffected table");
    // Install the legacy schema before injecting physical records. Current DDL
    // validates existing UUIDs and already rejects the colliding spellings.
    rt.execute_query("CREATE UNIQUE INDEX assets_token ON assets (token) USING HASH")
        .expect("legacy postings");
    for (offset, token) in tokens.iter().enumerate() {
        let id = 1001 + offset as u64;
        let mut entity = UnifiedEntity::table_row(
            EntityId::new(id),
            TABLE,
            id,
            vec![
                Value::Integer(id as i64),
                token.clone(),
                Value::text(format!("payload-{id}")),
            ],
        );
        let EntityData::Row(row) = &mut entity.data else {
            unreachable!()
        };
        row.schema = rt
            .db()
            .store()
            .get_collection(TABLE)
            .expect("table")
            .column_schema();
        entity.created_at = 100 + id;
        entity.updated_at = 200 + id;
        rt.db()
            .store()
            .insert(TABLE, entity)
            .expect("seed physical row");
        let mut metadata = reddb_engine::storage::metadata::Metadata::new();
        metadata.set(
            "original",
            reddb_engine::storage::metadata::MetadataValue::Int(id as i64),
        );
        rt.db()
            .store()
            .set_metadata(TABLE, EntityId::new(id), metadata)
            .expect("legacy metadata");
    }
    rt.execute_query("CREATE INDEX sorted_token ON assets (token) USING BTREE")
        .expect("range index");
    rt.checkpoint().expect("checkpoint old rows and index");
}

fn token(rt: &RedDBRuntime, id: u64) -> Value {
    let entity = rt
        .db()
        .store()
        .try_get(TABLE, EntityId::new(id), usize::MAX)
        .expect("read physical row")
        .expect("original entity identity");
    assert_eq!(
        (
            entity.created_at,
            entity.updated_at,
            entity.xmin,
            entity.xmax
        ),
        (100 + id, 200 + id, 0, 0)
    );
    let metadata = rt
        .db()
        .store()
        .try_get_metadata(TABLE, entity.id, usize::MAX)
        .expect("read metadata")
        .expect("original metadata");
    assert_eq!(
        metadata.get("original"),
        Some(&reddb_engine::storage::metadata::MetadataValue::Int(
            id as i64
        ))
    );
    let row = entity.data.as_row().expect("table row");
    assert_eq!(
        row.get_field("payload"),
        Some(&Value::text(format!("payload-{id}")))
    );
    row.get_field("token").expect("UUID column").clone()
}

fn uuid(text: &str) -> Value {
    reddb_types::coerce::coerce(text, DataType::Uuid, None).expect("valid UUID")
}

/// Optional release qualification. REDDB_UUID_LEGACY_BINARY is the released
/// red 1.46.0 executable; its own SQL writer creates both files from scratch.
#[test]
#[ignore = "requires the released red 1.46.0 executable"]
fn opens_files_written_by_1_46_0() {
    let binary = std::env::var_os("REDDB_UUID_LEGACY_BINARY").expect("path to red 1.46.0");
    let version = Command::new(&binary)
        .arg("--version")
        .output()
        .expect("version");
    assert_eq!(
        String::from_utf8_lossy(&version.stdout).trim(),
        "reddb 1.46.0"
    );
    for (second, conflict) in [(SECOND, false), (ALT, true)] {
        let dir = tempfile::tempdir().expect("release fixture");
        let path = dir.path().join("release.rdb");
        for sql in [
            "CREATE TABLE assets (id INTEGER, token UUID UNIQUE, payload TEXT)".to_owned(),
            format!("INSERT INTO assets (id,token,payload) VALUES (1001,'{UUID}','first'),(1002,'{second}','second')"),
        ] {
            let run = Command::new(&binary).arg("query").arg("--path").arg(&path)
                .args(["--format", "json", &sql]).output().expect("legacy writer");
            assert!(run.status.success(), "{}", String::from_utf8_lossy(&run.stderr));
        }
        for _ in 0..2 {
            let rt = open(&path, false);
            let rows = rt
                .execute_query("SELECT id,token,payload FROM assets ORDER BY id")
                .expect("read release rows")
                .result
                .records;
            assert_eq!(rows.len(), 2);
            for (row, (id, key, payload)) in rows
                .iter()
                .zip([(1001, UUID, "first"), (1002, second, "second")])
            {
                assert_eq!(row.get("id"), Some(&Value::Integer(id)));
                assert_eq!(row.get("payload"), Some(&Value::text(payload)));
                assert_eq!(
                    row.get("token"),
                    Some(&if conflict {
                        Value::text(key)
                    } else {
                        uuid(key)
                    })
                );
            }
            if conflict {
                let diagnostic = rt.legacy_uuid_unique_diagnostic(TABLE).expect("collision");
                assert!(diagnostic.contains(UUID), "{diagnostic}");
                eprintln!("{diagnostic}");
            } else {
                assert_eq!(rt.legacy_uuid_unique_diagnostic(TABLE), None);
                assert!(rt
                    .execute_query(&format!(
                        "INSERT INTO assets (id,token) VALUES (1003,'{ALT}')"
                    ))
                    .is_err());
            }
        }
    }
}

fn assert_healed(rt: &RedDBRuntime) {
    assert_eq!(rt.legacy_uuid_unique_diagnostic(TABLE), None);
    assert_eq!(token(rt, 1001), uuid(UUID));
    assert_eq!(token(rt, 1002), uuid(SECOND));
    for (id, key) in [(1001, ALT), (1002, SECOND)] {
        let found = rt
            .execute_query(&format!("SELECT id FROM assets WHERE token = '{key}'"))
            .expect("indexed lookup")
            .result
            .records;
        assert_eq!(found.len(), 1);
        assert_eq!(found[0].get("id"), Some(&Value::Integer(id)));
        let error = rt
            .execute_query(&format!(
                "INSERT INTO assets (id,token) VALUES (20,'{key}')"
            ))
            .expect_err("canonical key already exists");
        assert!(
            error.to_string().to_lowercase().contains("unique"),
            "{error}"
        );
    }
}

#[test]
fn heals_embedded_and_paged_rows_and_serializes_racing_inserts() {
    for paged in [false, true] {
        let dir = tempfile::tempdir().expect("temporary database");
        let path = dir.path().join("repair.rdb");
        seed(
            &path,
            paged,
            &[
                Value::text(ALT),
                Value::text(SECOND),
                Value::Null,
                Value::Null,
            ],
            paged,
        );
        let rt = open(&path, paged);
        assert_healed(&rt);
        assert_eq!(token(&rt, 1003), Value::Null);
        assert_eq!(token(&rt, 1004), Value::Null);
        if paged {
            assert!(rt
                .verify_persisted_indexes(TABLE)
                .expect("verify both indexes")
                .is_empty());
        }
        let barrier = Arc::new(Barrier::new(2));
        let results: Vec<_> = (0..2)
            .map(|offset| {
                let rt = rt.clone();
                let barrier = Arc::clone(&barrier);
                std::thread::spawn(move || {
                    let key = if offset == 0 {
                        THIRD.to_string()
                    } else {
                        THIRD.replace('-', "")
                    };
                    barrier.wait();
                    rt.execute_query(&format!(
                        "INSERT INTO assets (id,token) VALUES ({},'{key}')",
                        2001 + offset
                    ))
                    .map(|_| ())
                })
            })
            .collect::<Vec<_>>()
            .into_iter()
            .map(|t| t.join().expect("writer"))
            .collect();
        assert_eq!(
            results.iter().filter(|r| r.is_ok()).count(),
            1,
            "{results:?}"
        );
        assert!(results
            .iter()
            .find_map(|r| r.as_ref().err())
            .expect("losing writer")
            .to_string()
            .to_lowercase()
            .contains("unique"));
        drop(rt);
        let reopened = open(&path, paged);
        assert_healed(&reopened);
        assert_eq!(
            reopened
                .execute_query("SELECT id FROM assets")
                .expect("rows")
                .result
                .records
                .len(),
            5
        );
    }
}

#[test]
fn collisions_preserve_both_originals_and_fence_only_the_affected_table() {
    use crate::application::entity::{DeleteEntityInput, PatchEntityInput};
    use crate::application::ports::RuntimeEntityPort;
    for second in [Value::text(ALT), uuid(UUID), Value::text("bad")] {
        let dir = tempfile::tempdir().expect("temporary database");
        let path = dir.path().join("conflict.rdb");
        seed(&path, true, &[Value::text(UUID), second.clone()], false);
        for reopening in 0..2 {
            let rt = open(&path, true);
            let diagnostic = rt
                .legacy_uuid_unique_diagnostic(TABLE)
                .expect("operator diagnostic");
            if second == Value::text("bad") {
                assert!(
                    diagnostic.contains("invalid UUID") && diagnostic.contains("1002"),
                    "{diagnostic}"
                );
            } else {
                assert!(
                    diagnostic.contains("assets.token")
                        && diagnostic.contains(UUID)
                        && diagnostic.contains("1001 and 1002"),
                    "{diagnostic}"
                );
            }
            assert_eq!(token(&rt, 1001), Value::text(UUID));
            assert_eq!(token(&rt, 1002), second);
            assert_eq!(
                rt.execute_query("SELECT id FROM assets")
                    .expect("read fenced table")
                    .result
                    .records
                    .len(),
                2
            );
            for sql in [
                "INSERT INTO assets (id) VALUES (9)",
                "UPDATE assets SET id=9",
                "DELETE FROM assets",
                "TRUNCATE TABLE assets",
            ] {
                let err = rt.execute_query(sql).expect_err("fenced");
                assert!(
                    err.to_string().contains("legacy UUID UNIQUE repair"),
                    "{sql}: {err}"
                );
            }
            let patch = rt
                .patch_entity(PatchEntityInput {
                    collection: TABLE.into(),
                    id: EntityId::new(1001),
                    payload: crate::json!({"payload": "changed"}),
                    operations: vec![],
                })
                .expect_err("native patch is fenced");
            let delete = rt
                .delete_entity(DeleteEntityInput {
                    collection: TABLE.into(),
                    id: EntityId::new(1002),
                })
                .expect_err("native delete is fenced");
            assert!([patch, delete]
                .iter()
                .all(|err| err.to_string().contains("legacy UUID UNIQUE repair")));
            rt.execute_query(&format!("INSERT INTO other_rows (id) VALUES ({reopening})"))
                .expect("unrelated writes continue");
        }
    }
}

#[test]
fn crash_during_repair_and_after_wal_commit() {
    use std::io::{BufRead, BufReader};
    const CHILD: &str = "REDDB_UUID_REPAIR_CHILD_DB";
    const PAGED: &str = "REDDB_UUID_REPAIR_CHILD_PAGED";
    if let Some(path) = std::env::var_os(CHILD) {
        let _rt = open(Path::new(&path), std::env::var_os(PAGED).is_some());
        panic!("repair did not reach the selected crash point");
    }
    for (paged, staged) in [(true, true), (true, false), (false, true), (false, false)] {
        let dir = tempfile::tempdir().expect("temporary database");
        let path = dir.path().join("crash.rdb");
        seed(&path, paged, &[Value::text(ALT), Value::text(SECOND)], true);
        let mut command = Command::new(std::env::current_exe().expect("test binary"));
        command
            .args([
                "--exact",
                "runtime::legacy_uuid_unique::tests::crash_during_repair_and_after_wal_commit",
                "--nocapture",
            ])
            .env(CHILD, &path);
        if paged {
            command.env(PAGED, "1");
        }
        if staged {
            let mut child = command
                .env("REDDB_TEST_PAUSE_STAGED_UUID_ROW", TABLE)
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .spawn()
                .expect("repair child");
            let stdout = BufReader::new(child.stdout.take().expect("child stdout"));
            assert!(stdout
                .lines()
                .map_while(Result::ok)
                .any(|line| line.contains("UUID replacement staged")));
            // A second writer really attempts to open the same file while a
            // staged replacement is resident and its WAL has not committed.
            let contender = RedDBRuntime::with_options(options(&path, paged)).and_then(|rt| {
                rt.execute_query("INSERT INTO assets (id) VALUES (99)")
                    .map(|_| ())
            });
            child.kill().expect("kill staged repair");
            child.wait().expect("reap child");
            let error = contender
                .expect_err("another writer cannot enter during repair")
                .to_string()
                .to_lowercase();
            assert!(
                error.contains("lock")
                    || error.contains("already open")
                    || error.contains("being used"),
                "{error}"
            );
        } else {
            let status = command
                .env("REDDB_TEST_EXIT_AFTER_UUID_PUBLICATION", TABLE)
                .status()
                .expect("repair child");
            assert_eq!(status.code(), Some(216));
        }
        // Inspect replay below the runtime repair hook: a subsequent successful
        // repair by itself would also hide an incorrectly committed partial batch.
        {
            let snapshot = crate::storage::RedDB::open_with_options(
                &options(&path, paged).with_read_only(true),
            )
            .expect("read-only recovery before the healer");
            for (id, original) in [(1001, ALT), (1002, SECOND)] {
                let entity = snapshot
                    .store()
                    .try_get(TABLE, EntityId::new(id), usize::MAX)
                    .expect("read recovered row")
                    .expect("identity survived");
                let row = entity.data.as_row().expect("table row");
                assert_eq!(
                    row.get_field("token").or_else(|| row.get(1)),
                    Some(&if staged {
                        Value::text(original)
                    } else {
                        uuid(original)
                    })
                );
            }
        }
        for attempt in 0..3 {
            let rt = open(&path, paged);
            let (skipped, _) = OBSERVATION.get().expect("checked assets");
            if attempt == 0 {
                assert!(!skipped, "recovery trusted a premature mark");
            } else if attempt == 2 {
                assert!(
                    skipped,
                    "healthy published table still scanned (paged={paged})"
                );
            }
            assert_healed(&rt);
            assert_eq!(
                rt.execute_query("SELECT id FROM assets")
                    .expect("complete table")
                    .result
                    .records
                    .len(),
                2
            );
            rt.checkpoint().expect("publish recovered generation");
            if paged {
                assert!(rt
                    .verify_persisted_indexes(TABLE)
                    .expect("index integrity")
                    .is_empty());
            }
        }
    }
}

#[test]
fn verified_checkpoint_with_new_legacy_wal_does_not_mask_collision() {
    const CHILD: &str = "REDDB_UUID_DIRTY_WAL_CHILD";
    if let Some(path) = std::env::var_os(CHILD) {
        let rt = open(
            Path::new(&path),
            std::env::var_os("REDDB_UUID_PAGED").is_some(),
        );
        assert!(OBSERVATION.get().unwrap().0, "expected verified checkpoint");
        let mut old = rt
            .db()
            .store()
            .try_get(TABLE, EntityId::new(1002), usize::MAX)
            .unwrap()
            .unwrap();
        let row = match &mut old.data {
            EntityData::Row(row) => row,
            _ => unreachable!(),
        };
        if !row.columns.is_empty() {
            let pos = row
                .schema
                .as_ref()
                .and_then(|names| names.iter().position(|c| c == "token"))
                .unwrap_or(1);
            row.columns[pos] = Value::text(ALT);
        }
        if let Some(named) = &mut row.named {
            named.insert("token".into(), Value::text(ALT));
        }
        assert_eq!(field(row, 1, "token"), Some(&Value::text(ALT)));
        let mut changes = RowPublication::default();
        changes.replacements.push((TABLE.into(), old, None));
        rt.db().store().publish_rows(changes).unwrap();
        std::process::exit(217);
    }
    for paged in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("wal.rdb");
        seed(&path, paged, &[uuid(UUID), uuid(SECOND)], false);
        {
            let rt = open(&path, paged);
            assert!(!OBSERVATION.get().unwrap().0);
            rt.execute_query("INSERT INTO other_rows (id) VALUES (7)")
                .unwrap();
            rt.checkpoint().unwrap();
        }
        let mut child = Command::new(std::env::current_exe().unwrap());
        child.args(["--exact", "runtime::legacy_uuid_unique::tests::verified_checkpoint_with_new_legacy_wal_does_not_mask_collision", "--nocapture"])
            .env(CHILD, &path);
        if paged {
            child.env("REDDB_UUID_PAGED", "1");
        }
        let output = child.output().unwrap();
        assert_eq!(
            output.status.code(),
            Some(217),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        for _ in 0..2 {
            let rt = open(&path, paged);
            assert!(!OBSERVATION.get().unwrap().0);
            let diagnostic = rt.legacy_uuid_unique_diagnostic(TABLE).unwrap_or_else(|| {
                panic!(
                    "paged={paged} rows after WAL recovery: {:?}",
                    rt.execute_query("SELECT id, token, payload FROM assets ORDER BY id")
                        .unwrap()
                        .result
                        .records
                );
            });
            assert!(diagnostic.contains("1001 and 1002"), "{diagnostic}");
            assert_eq!(
                rt.execute_query("SELECT id FROM assets")
                    .unwrap()
                    .result
                    .records
                    .len(),
                2
            );
            rt.checkpoint().unwrap();
        }
    }
}

#[test]
fn newly_unique_column_requires_new_verification() {
    for paged in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("shape.rdb");
        {
            let rt = open(&path, paged);
            rt.execute_query("CREATE TABLE assets (token UUID UNIQUE, other UUID)")
                .unwrap();
            let schema = rt
                .db()
                .store()
                .get_collection(TABLE)
                .unwrap()
                .column_schema();
            let mut row = UnifiedEntity::table_row(
                EntityId::new(1001),
                TABLE,
                1,
                vec![uuid(UUID), Value::text("legacy-bad")],
            );
            if let EntityData::Row(data) = &mut row.data {
                data.schema = schema;
            }
            rt.db().store().insert(TABLE, row).unwrap();
            rt.checkpoint().unwrap();
        }
        {
            let rt = open(&path, paged);
            assert!(rt.legacy_uuid_unique_diagnostic(TABLE).is_none());
            rt.checkpoint().unwrap();
        }
        {
            let rt = open(&path, paged);
            assert!(OBSERVATION.get().unwrap().0);
            rt.execute_query("CREATE UNIQUE INDEX assets_other ON assets (other) USING HASH")
                .unwrap();
            rt.checkpoint().unwrap();
        }
        let rt = open(&path, paged);
        assert!(!OBSERVATION.get().unwrap().0);
        assert!(rt
            .legacy_uuid_unique_diagnostic(TABLE)
            .unwrap()
            .contains("assets.other"));
    }
}

#[test]
#[ignore = "large persistent reopen measurement, run with --ignored --nocapture"]
fn measure_verified_uuid_reopen() {
    use std::time::Instant;
    const TEST: &str = "runtime::legacy_uuid_unique::tests::measure_verified_uuid_reopen";
    fn timed_open(path: &Path, paged: bool, force: bool) -> (u128, u128) {
        FORCE_SCAN.set(force);
        let start = Instant::now();
        let rt = open(path, paged);
        let elapsed = start.elapsed();
        let (skipped, check) = OBSERVATION.get().unwrap();
        assert_eq!(skipped, !force);
        assert!(rt.legacy_uuid_unique_diagnostic(TABLE).is_none());
        FORCE_SCAN.set(false);
        (elapsed.as_micros(), check.as_micros())
    }
    if let Some(path) = std::env::var_os("REDDB_UUID_BENCH_DB") {
        let (total, check) = timed_open(
            Path::new(&path),
            std::env::var_os("REDDB_UUID_PAGED").is_some(),
            std::env::var_os("REDDB_UUID_FORCE_SCAN").is_some(),
        );
        println!("UUID_REOPEN {total} {check}");
        return;
    }
    fn copy_tree(from: &Path, to: &Path) -> u64 {
        std::fs::create_dir(to).unwrap();
        std::fs::read_dir(from)
            .unwrap()
            .map(|entry| {
                let entry = entry.unwrap();
                let dest = to.join(entry.file_name());
                if entry.file_type().unwrap().is_dir() {
                    copy_tree(&entry.path(), &dest)
                } else {
                    std::fs::copy(entry.path(), dest).unwrap()
                }
            })
            .sum()
    }
    let rows: u64 = std::env::var("REDDB_UUID_BENCH_ROWS").map_or(100_000, |s| s.parse().unwrap());
    for paged in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let seed = dir.path().join("seed");
        std::fs::create_dir(&seed).unwrap();
        let path = seed.join("assets.rdb");
        {
            let rt = open(&path, paged);
            rt.execute_query("CREATE TABLE assets (token UUID UNIQUE, payload TEXT)")
                .unwrap();
            for start in (0..rows).step_by(1024) {
                let batch = (start..rows.min(start + 1024))
                    .map(|i| {
                        let id = i + 10_000;
                        let payload = blake3::hash(&i.to_le_bytes())
                            .to_hex()
                            .to_string()
                            .repeat(2);
                        UnifiedEntity::table_row(
                            EntityId::new(id),
                            TABLE,
                            id,
                            vec![
                                Value::Uuid(u128::from(id).to_be_bytes()),
                                Value::text(payload),
                            ],
                        )
                    })
                    .collect();
                rt.db().store().bulk_insert(TABLE, batch).unwrap();
            }
            rt.checkpoint().unwrap();
        }
        {
            let start = Instant::now();
            let rt = open(&path, paged);
            let elapsed = start.elapsed();
            let (_, scan) = OBSERVATION.get().expect("first scan");
            println!(
                "FIRST paged={paged} rows={rows} open_us={} scan_us={}",
                elapsed.as_micros(),
                scan.as_micros()
            );
            let sample_id = 10_000 + rows / 2;
            let sample = rt
                .db()
                .store()
                .try_get(TABLE, EntityId::new(sample_id), usize::MAX)
                .unwrap()
                .expect("sample row");
            assert_eq!(
                field(sample.data.as_row().unwrap(), 0, "token"),
                Some(&Value::Uuid(u128::from(sample_id).to_be_bytes()))
            );
            assert_eq!(
                rt.db().store().get_collection(TABLE).unwrap().count() as u64,
                rows
            );
            assert!(!OBSERVATION.get().unwrap().0);
            rt.checkpoint().unwrap();
        }
        for pair in 0..8 {
            for force in [pair % 2 == 0, pair % 2 != 0] {
                if std::env::var_os("REDDB_UUID_BENCH_SAME_FILE").is_some() {
                    let (total, check) = timed_open(&path, paged, force);
                    println!("same_file paged={paged} rows={rows} pair={pair} scan={force} open_us/check_us {total} {check}");
                    continue;
                }
                let trial = tempfile::tempdir().unwrap();
                let dest = trial.path().join("clone");
                let bytes = copy_tree(&seed, &dest);
                let mut child = Command::new(std::env::current_exe().unwrap());
                child
                    .args(["--exact", TEST, "--ignored", "--nocapture"])
                    .env("REDDB_UUID_BENCH_DB", dest.join("assets.rdb"));
                if paged {
                    child.env("REDDB_UUID_PAGED", "1");
                }
                if force {
                    child.env("REDDB_UUID_FORCE_SCAN", "1");
                }
                let out = child.output().unwrap();
                assert!(
                    out.status.success(),
                    "{}",
                    String::from_utf8_lossy(&out.stderr)
                );
                let output = String::from_utf8(out.stdout).unwrap();
                let times = output
                    .lines()
                    .find_map(|line| line.strip_prefix("UUID_REOPEN "))
                    .unwrap();
                println!("paged={paged} rows={rows} bytes={bytes} pair={pair} scan={force} open_us/check_us {times}");
            }
        }
    }
}
