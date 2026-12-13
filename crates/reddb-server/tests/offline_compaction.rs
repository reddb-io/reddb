use reddb_server::auth::vault::{KeyPair, Vault, VaultState};
use reddb_server::storage::compact::{
    compact_paged, recover_paged_wal, salvage_paged_collections, salvage_paged_indexes,
    scrub_paged, scrub_paged_trees,
};
use reddb_server::storage::engine::{BTree, Page, PageType, Pager, PagerConfig, HEADER_SIZE};
use reddb_server::storage::wal::{WalReader, WalRecord, WalWriter};
use reddb_server::storage::{
    EntityData, EntityId, UnifiedEntity, UnifiedStore, UnifiedStoreConfig,
};
use reddb_server::{RedDBOptions, RedDBRuntime, StorageDeployPreset};
use reddb_types::Value;
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;

const PAGE_BYTES: u64 = 16_384;
const BUDGET_64M: u64 = 64 * 1024 * 1024;
const VAULT_ENV_KEYS: [&str; 4] = [
    "REDDB_CERTIFICATE",
    "REDDB_CERTIFICATE_FILE",
    "REDDB_VAULT_PASSPHRASE",
    "REDDB_VAULT_PASSPHRASE_FILE",
];

fn open_ro_pager(path: &Path) -> Pager {
    Pager::open(
        path,
        PagerConfig {
            read_only: true,
            create: false,
            ..PagerConfig::default()
        },
    )
    .expect("read-only pager")
}

fn open_disk_pager(path: &Path) -> Pager {
    Pager::open(
        path,
        PagerConfig {
            disk_residency: true,
            ..PagerConfig::default()
        },
    )
    .expect("disk-resident pager")
}

fn resident_opts(path: impl Into<PathBuf>) -> RedDBOptions {
    RedDBOptions::persistent(path)
        .with_memory_budget(BUDGET_64M)
        .with_bounded_disk_residency(true)
}

fn open_resident(path: impl Into<PathBuf>) -> RedDBRuntime {
    RedDBRuntime::with_options(resident_opts(path)).expect("resident runtime")
}

fn exec_all(rt: &RedDBRuntime, queries: &[&str]) {
    for query in queries {
        rt.execute_query(query)
            .unwrap_or_else(|error| panic!("{query}: {error}"));
    }
}

fn query_col(rt: &RedDBRuntime, sql: &str, col: &str) -> String {
    rt.execute_query(sql)
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .result
        .records[0]
        .get(col)
        .expect(col)
        .display_string()
}

fn query_one_col(rt: &RedDBRuntime, sql: &str, col: &str) -> String {
    let out = rt
        .execute_query(sql)
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    assert_eq!(out.result.records.len(), 1, "{sql}");
    out.result.records[0].get(col).expect(col).display_string()
}

fn assert_uses_index(rt: &RedDBRuntime, sql: &str) {
    let explain = rt.explain_query(sql).expect("explain query");
    let mut nodes = vec![&explain.logical_plan.root];
    let mut indexed = false;
    while let Some(node) = nodes.pop() {
        indexed |= node.operator == "index_seek";
        nodes.extend(&node.children);
    }
    assert!(
        indexed,
        "query must use secondary index: {:?}",
        explain.logical_plan.root
    );
}

fn flip_byte_at(path: &Path, offset: u64, mask: u8) {
    let mut file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(path)
        .expect("open for byte flip");
    file.seek(SeekFrom::Start(offset)).expect("seek");
    let mut byte = [0];
    file.read_exact(&mut byte).expect("read byte");
    file.seek(SeekFrom::Current(-1)).expect("rewind");
    file.write_all(&[byte[0] ^ mask])
        .expect("write flipped byte");
    file.sync_all().expect("sync byte flip");
}

fn damage_page(path: &Path, page_id: u32) {
    flip_byte_at(path, u64::from(page_id) * PAGE_BYTES + 100, 1);
}

fn catalog_resume(pager: &Pager) -> reddb_file::native_resume::CatalogResume {
    let catalog = pager.read_manifest_page().expect("catalog");
    reddb_file::native_resume::decode_catalog_resume(catalog.content())
        .expect("decode catalog resume")
        .expect("disk catalog resume")
}

fn first_root(pager: &Pager) -> u32 {
    let page = pager.read_manifest_page().expect("catalog");
    let mut offset = reddb_file::METADATA_HEADER_BYTES;
    reddb_file::decode_native_paged_collection_root(page.content(), &mut offset)
        .expect("first root")
        .root_page
}

fn collection_root(pager: &Pager, name: &str) -> u32 {
    let catalog = pager.read_manifest_page().expect("catalog");
    let header = reddb_file::decode_native_paged_metadata_header(catalog.content())
        .expect("catalog header")
        .expect("native header");
    let mut offset = reddb_file::METADATA_HEADER_BYTES;
    (0..header.collection_count)
        .map(|_| {
            reddb_file::decode_native_paged_collection_root(catalog.content(), &mut offset)
                .expect("collection root")
        })
        .find(|entry| entry.collection == name)
        .expect("matching collection")
        .root_page
}

fn write_catalog(pager: &Pager, roots: &[(&str, u32)], cross_ref: Option<(u64, u64, u8, &str)>) {
    let mut metadata = Vec::new();
    reddb_file::encode_native_paged_metadata_header(
        &mut metadata,
        reddb_file::NativePagedMetadataHeader {
            format_version: 11,
            collection_count: roots.len() as u32,
        },
    );
    for &(name, root) in roots {
        reddb_file::encode_native_paged_collection_root(&mut metadata, name, root);
    }
    let ref_count: u32 = u32::from(cross_ref.is_some());
    metadata.extend_from_slice(&ref_count.to_le_bytes());
    if let Some((from, to, kind, col)) = cross_ref {
        reddb_file::encode_native_paged_cross_ref(&mut metadata, from, to, kind, col);
    }
    let mut page = Page::new(PageType::Header, 1);
    page.content_mut()[..metadata.len()].copy_from_slice(&metadata);
    pager.write_page(1, page).expect("write catalog");
    pager.sync().expect("sync catalog");
}

fn insert_int_row(store: &UnifiedStore, col: &str, id: u64, value: i64) {
    store
        .insert_auto(
            col,
            UnifiedEntity::table_row(EntityId::new(id), col, id, vec![Value::Integer(value)]),
        )
        .expect("insert row");
}

fn assert_int_rows(store: &UnifiedStore, col: &str, expected: &[(u64, i64)]) {
    for &(id, value) in expected {
        assert_eq!(
            store
                .get(col, EntityId::new(id))
                .expect("expected row")
                .data
                .as_row()
                .expect("row data")
                .columns,
            vec![Value::Integer(value)]
        );
    }
}

fn seed_two_rows(path: &Path, config: Option<UnifiedStoreConfig>) {
    let store = match config {
        Some(cfg) => UnifiedStore::open_with_config(path, cfg),
        None => UnifiedStore::open(path),
    }
    .expect("open store");
    insert_int_row(&store, "rows", 1, 10);
    store.persist().expect("persist row 1");
    insert_int_row(&store, "rows", 2, 20);
}

fn write_wal_tx(wal: &Path, tx_id: u64, writes: &[(u32, Vec<u8>)], commit: bool) -> u64 {
    let mut writer = WalWriter::open(wal).expect("open WAL");
    writer.append(&WalRecord::Begin { tx_id }).expect("begin");
    for (page_id, data) in writes {
        writer
            .append(&WalRecord::PageWrite {
                tx_id,
                page_id: *page_id,
                data: data.clone(),
            })
            .expect("page write");
    }
    let lsn = if commit {
        writer.append(&WalRecord::Commit { tx_id }).expect("commit")
    } else {
        writer.current_lsn()
    };
    writer.sync().expect("sync WAL");
    lsn
}

fn seed_vault(pager: &Pager, key: &str, value: String) -> String {
    let certificate = KeyPair::generate().certificate_hex();
    let vault = Vault::with_certificate(pager, &certificate).expect("vault");
    let mut state = VaultState {
        bootstrapped: true,
        ..VaultState::default()
    };
    state.kv.insert(key.into(), value);
    vault.save(pager, &state).expect("save vault");
    certificate
}

fn run_vault_child(
    test_name: &str,
    source: &Path,
    dest: &Path,
    source_env: &str,
    dest_env: &str,
    cert: Option<&str>,
    extra_env: Option<(&str, &str)>,
    clear_extra: Option<&str>,
) {
    let mut child = std::process::Command::new(std::env::current_exe().expect("test exe"));
    child
        .args(["--exact", test_name, "--nocapture"])
        .env(source_env, source)
        .env(dest_env, dest);
    for key in VAULT_ENV_KEYS {
        child.env_remove(key);
    }
    if let Some(key) = clear_extra {
        child.env_remove(key);
    }
    if let Some(c) = cert {
        child.env("REDDB_CERTIFICATE", c);
    }
    if let Some((k, v)) = extra_env {
        child.env(k, v);
    }
    let output = child.output().expect("spawn child");
    assert!(
        output.status.success(),
        "{test_name}: {}",
        String::from_utf8_lossy(&output.stdout)
    );
}

fn assert_recover_rejected(
    source: &Path,
    dest: &Path,
    source_before: &[u8],
    wal: Option<(&Path, &[u8])>,
) -> String {
    let err = recover_paged_wal(source, dest).expect_err("expected recovery rejection");
    assert!(!dest.join(source.file_name().expect("file name")).exists());
    assert_eq!(std::fs::read(source).expect("read source"), source_before);
    if let Some((wal_path, wal_before)) = wal {
        assert_eq!(std::fs::read(wal_path).expect("read WAL"), wal_before);
    }
    err.to_string()
}

fn leaf_u64_keys(page: &Page, expected_key_len: usize) -> Vec<u64> {
    let bytes = page.as_bytes();
    (0..usize::from(page.cell_count()))
        .map(|i| {
            let slot = HEADER_SIZE + 8 + i * 2;
            let cell = u16::from_le_bytes([bytes[slot], bytes[slot + 1]]) as usize;
            let key_len = u16::from_le_bytes([bytes[cell], bytes[cell + 1]]) as usize;
            assert_eq!(key_len, expected_key_len);
            u64::from_be_bytes(bytes[cell + 4..cell + 12].try_into().expect("u64 key"))
        })
        .collect()
}

fn flip_first_hex_after(text: &mut String, marker: &str) {
    let pos = text.find(marker).expect("marker") + marker.len();
    let replacement = if &text[pos..pos + 1] == "0" { "1" } else { "0" };
    text.replace_range(pos..pos + 1, replacement);
}

fn seed_records_table(path: &Path, indexes: &[&str], row_count: i64, extra: &[&str]) {
    let rt = open_resident(path);
    exec_all(&rt, &["CREATE TABLE records (id INT, value TEXT)"]);
    exec_all(&rt, indexes);
    for id in 0..row_count {
        exec_all(
            &rt,
            &[&format!(
                "INSERT INTO records (id, value) VALUES ({id}, 'value-{id}')"
            )],
        );
    }
    exec_all(&rt, extra);
    rt.graceful_shutdown(false).expect("shutdown");
}

fn payload(id: u64) -> Vec<u8> {
    if !id.is_multiple_of(100) {
        return vec![(id % 251) as u8; 800];
    }
    let mut state = id + 1;
    (0..48_000)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state.to_le_bytes()[0]
        })
        .collect()
}

fn recovery_page_fixture(path: &Path) -> (u32, Page) {
    {
        let store = UnifiedStore::open(path).expect("open fixture");
        insert_int_row(&store, "rows", 1, 17);
        store.persist().expect("persist fixture");
    }
    let pager = Pager::open_default(path).expect("pager");
    let root = collection_root(&pager, "rows");
    (root, pager.read_page(root).expect("read root"))
}

fn authorize_fixture_dwb(path: &Path, frame: &[u8], phase: reddb_file::file_format::DwbPhase) {
    use reddb_file::{file_format as f, PAGED_SUPERBLOCK_SLOT_SIZE};
    let bytes = std::fs::read(path).expect("fixture headers");
    let selected = reddb_file::select_paged_superblock(&bytes).expect("valid fixture superblock");
    let start = selected.copy_index * PAGED_SUPERBLOCK_SLOT_SIZE;
    let mut image = [0; PAGED_SUPERBLOCK_SLOT_SIZE];
    image.copy_from_slice(&bytes[start..start + PAGED_SUPERBLOCK_SLOT_SIZE]);
    let authority = f::DwbPublication {
        phase,
        frame_bytes: u32::try_from(frame.len()).expect("bounded fixture frame"),
        digest: f::dwb_frame_digest(frame),
    };
    f::set_database_header_dwb_publication(&mut image, Some(authority))
        .expect("known-current authority");
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .open(path)
        .expect("fixture header writer");
    for step in 1..=reddb_file::PAGED_SUPERBLOCK_SLOT_COUNT {
        let copy = (selected.copy_index + step) % reddb_file::PAGED_SUPERBLOCK_SLOT_COUNT;
        reddb_file::seal_paged_superblock_slot(&mut image, copy, selected.generation + step as u64)
            .expect("fixture header seal");
        file.seek(SeekFrom::Start(reddb_file::paged_superblock_slot_offset(
            copy,
        )))
        .expect("header offset");
        file.write_all(&image).expect("persist fixture authority");
        file.sync_all().expect("durable fixture authority");
    }
}

fn assert_recovered_fixture(path: &Path) {
    for _ in 0..2 {
        let store = UnifiedStore::open(path).expect("open recovered fixture");
        assert_int_rows(&store, "rows", &[(1, 17)]);
    }
}

#[test]
fn recover_pending_double_write_repairs_only_the_staged_copy() {
    use reddb_engine::storage::pager_io::{
        dwb_zone_offset, DWB_ZONE_START_PAGE, FIRST_ALLOCATABLE_PAGE,
    };
    use reddb_file::file_format::DwbPhase;

    let directory = tempfile::tempdir().unwrap();
    let source = directory.path().join("source.rdb");
    let (root, page) = recovery_page_fixture(&source);
    let tail = {
        let pager = Pager::open_default(&source).unwrap();
        pager.read_page(pager.page_count().unwrap() - 1).unwrap()
    };
    assert_ne!(root, tail.page_id(), "the COW catalog follows its data");
    let frame = reddb_file::encode_paged_dwb_frame([
        (root, page.as_bytes()),
        (tail.page_id(), tail.as_bytes()),
    ]);
    {
        let mut file = std::fs::OpenOptions::new()
            .write(true)
            .open(&source)
            .unwrap();
        file.seek(SeekFrom::Start(u64::from(DWB_ZONE_START_PAGE) * PAGE_BYTES))
            .unwrap();
        file.write_all(&frame).unwrap();
        file.sync_all().unwrap();
    }
    authorize_fixture_dwb(&source, &frame, DwbPhase::Ready);
    damage_page(&source, root);
    let before = std::fs::read(&source).unwrap();
    let output = directory.path().join("recovered");
    recover_paged_wal(&source, &output).unwrap();
    assert!(
        !output.join(".wal-replay").exists(),
        "successful recovery must retire its private replay workspace"
    );
    assert_eq!(std::fs::read(&source).unwrap(), before);
    assert_recovered_fixture(&output.join("source.rdb"));

    for phase in [DwbPhase::Preparing, DwbPhase::Consumed] {
        // A crash can interrupt staging before homes are eligible, or clearing
        // after both Consumed headers. Neither phase may replay partial bytes.
        let mut interrupted = before.clone();
        let offset = root as usize * PAGE_BYTES as usize;
        interrupted[offset..offset + PAGE_BYTES as usize].copy_from_slice(page.as_bytes());
        let start = dwb_zone_offset() as usize;
        if phase == DwbPhase::Preparing {
            interrupted[start + 17..start + frame.len()].fill(0);
        } else {
            let mut clear = Page::new(PageType::Header, DWB_ZONE_START_PAGE);
            clear.update_checksum();
            interrupted[start..start + 17].copy_from_slice(&clear.as_bytes()[..17]);
        }
        let input = directory.path().join(format!("interrupted-{phase:?}.rdb"));
        std::fs::write(&input, interrupted).expect("interrupted frame fixture");
        authorize_fixture_dwb(&input, &frame, phase);
        let evidence = std::fs::read(&input).expect("interrupted source evidence");
        let output = directory.path().join(format!("recovered-{phase:?}"));
        recover_paged_wal(&input, &output).expect("discard safely interrupted staging/clearing");
        assert!(std::fs::read(&input).expect("source retained") == evidence);
        assert_recovered_fixture(&output.join(input.file_name().expect("source name")));
    }

    assert_eq!(
        u64::from(tail.page_id()) + 1,
        before.len() as u64 / PAGE_BYTES,
        "DWB must include the torn final catalog page"
    );
    let mut partial = before.clone();
    partial.truncate(tail.page_id() as usize * PAGE_BYTES as usize + 1024);
    let partial_source = directory.path().join("partial.rdb");
    std::fs::write(&partial_source, &partial).unwrap();
    let partial_output = directory.path().join("partial-recovered");
    recover_paged_wal(&partial_source, &partial_output)
        .expect("restore a torn final page from DWB");
    assert_eq!(std::fs::read(&partial_source).unwrap(), partial);
    assert_recovered_fixture(&partial_output.join("partial.rdb"));

    let mut unsupported = partial;
    for id in DWB_ZONE_START_PAGE..FIRST_ALLOCATABLE_PAGE {
        let mut clear = Page::new(PageType::Header, id);
        clear.update_checksum();
        let offset = id as usize * PAGE_BYTES as usize;
        unsupported[offset..offset + PAGE_BYTES as usize].copy_from_slice(clear.as_bytes());
    }
    let missing_image = directory.path().join("missing-image.rdb");
    std::fs::write(&missing_image, &unsupported).unwrap();
    write_wal_tx(
        &reddb_file::unified_wal_path(&missing_image),
        999,
        &[],
        false,
    );
    assert_recover_rejected(
        &missing_image,
        &directory.path().join("missing-image-output"),
        &unsupported,
        None,
    );

    let mut invalid = before.clone();
    invalid[DWB_ZONE_START_PAGE as usize * PAGE_BYTES as usize + 20] ^= 1;
    let corrupted = directory.path().join("corrupt-frame.rdb");
    std::fs::write(&corrupted, &invalid).unwrap();
    assert_recover_rejected(
        &corrupted,
        &directory.path().join("corrupt-output"),
        &invalid,
        None,
    );

    let mut duplicate = before;
    let dup_frame =
        reddb_file::encode_paged_dwb_frame([(root, page.as_bytes()), (root, page.as_bytes())]);
    let offset = DWB_ZONE_START_PAGE as usize * PAGE_BYTES as usize;
    duplicate[offset..offset + dup_frame.len()].copy_from_slice(&dup_frame);
    let duplicate_source = directory.path().join("duplicate.rdb");
    std::fs::write(&duplicate_source, &duplicate).unwrap();
    assert_recover_rejected(
        &duplicate_source,
        &directory.path().join("duplicate-output"),
        &duplicate,
        None,
    );
}

#[test]
fn recovery_refuses_stale_legacy_pager_wal_without_losing_newer_data() {
    let directory = tempfile::tempdir().unwrap();
    let source = directory.path().join("source.rdb");
    let (root, old_page) = recovery_page_fixture(&source);
    {
        let store = UnifiedStore::open(&source).unwrap();
        insert_int_row(&store, "rows", 2, 29);
        store.persist().unwrap();
    }
    let wal = reddb_file::pager_legacy_wal_path(&source);
    write_wal_tx(&wal, 1, &[(root, old_page.as_bytes().to_vec())], true);
    let before = std::fs::read(&source).unwrap();
    let wal_before = std::fs::read(&wal).unwrap();
    assert_recover_rejected(
        &source,
        &directory.path().join("rejected"),
        &before,
        Some((&wal, &wal_before)),
    );
    std::fs::remove_file(&wal).unwrap();
    let store = UnifiedStore::open(&source).unwrap();
    assert_int_rows(&store, "rows", &[(2, 29)]);
}

#[test]
fn recovery_refuses_unmaterialized_multimodel_wal_without_changing_source() {
    let directory = tempfile::tempdir().unwrap();
    let source = directory.path().join("source.rdb");
    recovery_page_fixture(&source);
    let wal = reddb_file::unified_wal_path(&source);
    for (name, record) in [
        (
            "vector",
            WalRecord::VectorInsert {
                collection: "embeddings".into(),
                entity_id: 42,
                vector: vec![1.0, 2.0],
            },
        ),
        (
            "probabilistic",
            WalRecord::ProbabilisticDelta {
                kind: 1,
                operation: 1,
                name: "visitors".into(),
                operands: vec![b"alice".to_vec()],
            },
        ),
    ] {
        {
            let mut writer = WalWriter::open(&wal).unwrap();
            writer.append(&record).unwrap();
            writer.sync().unwrap();
        }
        let before = std::fs::read(&source).unwrap();
        let wal_before = std::fs::read(&wal).unwrap();
        assert_recover_rejected(
            &source,
            &directory.path().join(name),
            &before,
            Some((&wal, &wal_before)),
        );
        std::fs::remove_file(&wal).unwrap();
    }
}

#[test]
fn pending_multimodel_wal_child() {
    let Some(path) = std::env::var_os("REDDB_TEST_MULTIMODEL_WAL_PATH") else {
        return;
    };
    let runtime = open_resident(PathBuf::from(path));
    let queries: &[&str] = if std::env::var_os("REDDB_TEST_PROBABILISTIC_BEFORE_DDL").is_some() {
        &[
            "HLL ADD visitors 'alice' 'bob' 'carol'",
            "SKETCH ADD frequencies 'red' 3",
            "FILTER ADD seen 'alice'",
            "DROP HLL obsolete_hll",
            "INSERT INTO embeddings VECTOR (embedding, content) VALUES ([1, 0], 'alice')",
        ]
    } else {
        &[
            "DROP HLL obsolete_hll",
            "INSERT INTO embeddings VECTOR (embedding, content) VALUES ([1, 0], 'alice')",
            "HLL ADD visitors 'alice' 'bob' 'carol'",
            "SKETCH ADD frequencies 'red' 3",
            "FILTER ADD seen 'alice'",
        ]
    };
    exec_all(&runtime, queries);
    std::process::exit(0);
}

#[test]
fn recover_multimodel_wal_survives_checkpoint_and_reopening() {
    run_multimodel_wal_recovery(false);
}

#[test]
fn recover_multimodel_wal_after_catalog_checkpoint() {
    run_multimodel_wal_recovery(true);
}

fn run_multimodel_wal_recovery(probabilistic_before_ddl: bool) {
    let directory = tempfile::tempdir().unwrap();
    let source = directory.path().join("multimodel.rdb");
    {
        let runtime = open_resident(&source);
        exec_all(
            &runtime,
            &[
                "CREATE HLL visitors",
                "CREATE HLL obsolete_hll",
                "CREATE SKETCH frequencies",
                "CREATE FILTER seen",
                "CREATE COLLECTION embeddings KIND vector.turbo DIM 2 METRIC cosine",
            ],
        );
        runtime.checkpoint().unwrap();
        runtime.graceful_shutdown(false).unwrap();
    }
    let mut command = std::process::Command::new(std::env::current_exe().unwrap());
    command
        .args(["--exact", "pending_multimodel_wal_child", "--nocapture"])
        .env("REDDB_TEST_MULTIMODEL_WAL_PATH", &source);
    if probabilistic_before_ddl {
        command.env("REDDB_TEST_PROBABILISTIC_BEFORE_DDL", "1");
    }
    let child = command.output().unwrap();
    assert!(
        child.status.success(),
        "{}",
        String::from_utf8_lossy(&child.stderr)
    );
    let wal = reddb_file::unified_wal_path(&source);
    let before = std::fs::read(&source).unwrap();
    let wal_before = std::fs::read(&wal).unwrap();
    let records: Vec<_> = WalReader::open(&wal)
        .unwrap()
        .iter()
        .map(|record| record.unwrap().1)
        .collect();
    assert!(records
        .iter()
        .any(|record| matches!(record, WalRecord::VectorInsert { .. })));
    for kind in 1..=3 {
        assert!(
            records.iter().any(|record| matches!(
                record,
                WalRecord::ProbabilisticDelta {
                    kind: found,
                    operation: 1,
                    ..
                } if *found == kind
            )),
            "kind {kind}"
        );
    }
    let snapshot = reddb_file::support_dir_for(&source).join("snapshots/embeddings.tv");
    // Synthesize a legacy empty cache so recovery still validates and retires
    // old derived artifacts, although new runtimes no longer publish them.
    assert!(!snapshot.exists());
    std::fs::create_dir_all(snapshot.parent().unwrap()).unwrap();
    reddb_file::write_turboquant_snapshot(&snapshot, 2, 0x7155_8807_FED4_2913, 0, &[]).unwrap();
    let snapshot_before = std::fs::read(&snapshot).unwrap();
    let destination = directory.path().join("recovered");
    recover_paged_wal(&source, &destination).unwrap();
    assert_eq!(std::fs::read(&source).unwrap(), before);
    assert_eq!(std::fs::read(&wal).unwrap(), wal_before);
    assert_eq!(std::fs::read(&snapshot).unwrap(), snapshot_before);

    let mut damaged_snapshot = snapshot_before.clone();
    *damaged_snapshot.last_mut().unwrap() ^= 1;
    std::fs::write(&snapshot, &damaged_snapshot).unwrap();
    assert_recover_rejected(
        &source,
        &directory.path().join("bad-snapshot"),
        &before,
        Some((&wal, &wal_before)),
    );
    assert_eq!(std::fs::read(&snapshot).unwrap(), damaged_snapshot);
    std::fs::write(&snapshot, &snapshot_before).unwrap();

    let wrong_vector = records
        .iter()
        .find_map(|record| match record {
            WalRecord::VectorInsert {
                collection,
                entity_id,
                vector,
            } => {
                let mut vector = vector.clone();
                vector[0] += 0.5;
                Some(WalRecord::VectorInsert {
                    collection: collection.clone(),
                    entity_id: *entity_id,
                    vector,
                })
            }
            _ => None,
        })
        .unwrap();
    {
        let mut writer = WalWriter::open(&wal).unwrap();
        writer.append(&wrong_vector).unwrap();
        writer.sync().unwrap();
    }
    let mismatched_wal = std::fs::read(&wal).unwrap();
    assert_recover_rejected(
        &source,
        &directory.path().join("mismatched-vector"),
        &before,
        Some((&wal, &mismatched_wal)),
    );
    std::fs::write(&wal, &wal_before).unwrap();

    let recovered = resident_opts(destination.join("multimodel.rdb"));
    for _ in 0..2 {
        let runtime = RedDBRuntime::with_options(recovered.clone()).unwrap();
        assert_eq!(query_col(&runtime, "HLL COUNT visitors", "count"), "3");
        assert_eq!(
            query_col(&runtime, "SKETCH COUNT frequencies 'red'", "estimate"),
            "3"
        );
        assert_eq!(
            query_col(&runtime, "FILTER CHECK seen 'alice'", "exists"),
            "true"
        );
        assert!(runtime.execute_query("HLL COUNT obsolete_hll").is_err());
        for mode in ["EXACT", "APPROXIMATE"] {
            let vectors = runtime
                .execute_query(&format!(
                    "VECTOR SEARCH embeddings SIMILAR TO [1, 0] MODE {mode} LIMIT 2"
                ))
                .unwrap();
            assert!(
                vectors
                    .result
                    .records
                    .iter()
                    .any(|row| row.get("content") == Some(&Value::text("alice"))),
                "{mode}"
            );
        }
        runtime.checkpoint().unwrap();
        runtime.graceful_shutdown(false).unwrap();
    }
}

#[test]
fn recover_interrupted_engine_checkpoint_from_committed_wal() {
    let directory = tempfile::tempdir().unwrap();
    let source = directory.path().join("source.rdb");
    let (root, page) = recovery_page_fixture(&source);
    let tail = {
        let pager = Pager::open_default(&source).unwrap();
        pager.read_page(pager.page_count().unwrap() - 1).unwrap()
    };
    assert_ne!(root, tail.page_id());
    let wal = reddb_file::engine_wal_path(&source);
    let mut obsolete_page = page.clone();
    obsolete_page.set_cell_count(0);
    obsolete_page.update_checksum();
    let mut latest_page = page.clone();
    // The content is the published generation; only its stale checksum
    // needs refreshing during physical redo.
    latest_page.as_bytes_mut()[28] ^= 1;
    assert!(
        latest_page.verify_checksum().is_err(),
        "engine WAL captures pages before checksum refresh"
    );
    let checkpoint_lsn = write_wal_tx(
        &wal,
        7,
        &[
            (root, obsolete_page.as_bytes().to_vec()),
            (root, latest_page.as_bytes().to_vec()),
            (tail.page_id(), tail.as_bytes().to_vec()),
        ],
        true,
    );
    write_wal_tx(&wal, 8, &[(root, obsolete_page.as_bytes().to_vec())], false);
    Pager::open_default(&source)
        .unwrap()
        .set_checkpoint_in_progress(true, checkpoint_lsn)
        .unwrap();
    damage_page(&source, root);
    let before = std::fs::read(&source).unwrap();
    let wal_before = std::fs::read(&wal).unwrap();
    let output = directory.path().join("recovered");
    recover_paged_wal(&source, &output).unwrap();
    assert_eq!(std::fs::read(&source).unwrap(), before);
    assert_eq!(std::fs::read(&wal).unwrap(), wal_before);
    assert_recovered_fixture(&output.join("source.rdb"));

    // An older DWB image must be applied before the newer committed WAL image.
    let mut combined = before.clone();
    let frame = reddb_file::encode_paged_dwb_frame([(root, obsolete_page.as_bytes())]);
    let offset =
        reddb_engine::storage::pager_io::DWB_ZONE_START_PAGE as usize * PAGE_BYTES as usize;
    combined[offset..offset + frame.len()].copy_from_slice(&frame);
    let combined_source = directory.path().join("combined.rdb");
    let combined_wal = reddb_file::engine_wal_path(&combined_source);
    std::fs::write(&combined_source, &combined).unwrap();
    authorize_fixture_dwb(
        &combined_source,
        &frame,
        reddb_file::file_format::DwbPhase::Ready,
    );
    let combined = std::fs::read(&combined_source).expect("authorized recovery fixture");
    std::fs::write(&combined_wal, &wal_before).unwrap();
    let combined_output = directory.path().join("combined-recovery");
    recover_paged_wal(&combined_source, &combined_output).unwrap();
    assert_eq!(std::fs::read(&combined_source).unwrap(), combined);
    assert_eq!(std::fs::read(&combined_wal).unwrap(), wal_before);
    assert_recovered_fixture(&combined_output.join("combined.rdb"));

    assert_eq!(
        u64::from(tail.page_id()) + 1,
        before.len() as u64 / PAGE_BYTES
    );
    let mut partial = before.clone();
    partial.truncate(tail.page_id() as usize * PAGE_BYTES as usize + 1024);
    let partial_source = directory.path().join("partial-checkpoint.rdb");
    let partial_wal = reddb_file::engine_wal_path(&partial_source);
    std::fs::write(&partial_source, &partial).unwrap();
    std::fs::write(&partial_wal, &wal_before).unwrap();
    let partial_output = directory.path().join("partial-checkpoint-recovery");
    recover_paged_wal(&partial_source, &partial_output).unwrap();
    assert_eq!(std::fs::read(&partial_source).unwrap(), partial);
    assert_eq!(std::fs::read(&partial_wal).unwrap(), wal_before);
    assert_recovered_fixture(&partial_output.join("partial-checkpoint.rdb"));

    let missing_target = &wal_before[..checkpoint_lsn as usize];
    std::fs::write(&wal, missing_target).unwrap();
    let err = assert_recover_rejected(
        &source,
        &directory.path().join("missing-checkpoint-target"),
        &before,
        Some((&wal, missing_target)),
    );
    assert!(err.contains("checkpoint target"), "{err}");

    let mut truncated = wal_before;
    truncated.pop();
    std::fs::write(&wal, &truncated).unwrap();
    assert_recover_rejected(
        &source,
        &directory.path().join("truncated-checkpoint"),
        &before,
        Some((&wal, &truncated)),
    );
}

// Prepare an interrupted physical redo with independently published authority
// for its replacement image. A bare WAL image cannot redefine a sealed tree.
fn publish_fixture_tree_proof(pager: &Pager, mut catalog: Page, tree: &BTree) {
    let data = catalog.content();
    let header = reddb_file::decode_native_paged_metadata_header(data)
        .expect("decode fixture catalog")
        .expect("native fixture catalog");
    let mut pos = reddb_file::METADATA_HEADER_BYTES;
    for _ in 0..header.collection_count {
        reddb_file::decode_native_paged_collection_root(data, &mut pos).expect("fixture root");
    }
    let count = u32::from_le_bytes(data[pos..pos + 4].try_into().expect("reference count"));
    pos += 4;
    for _ in 0..count {
        reddb_file::decode_native_paged_cross_ref(data, &mut pos).expect("fixture reference");
    }
    reddb_file::decode_native_paged_retired_trees(data, &mut pos).expect("fixture retired roots");
    reddb_file::decode_native_paged_deferred_pages(data, &mut pos).expect("fixture deferred pages");
    reddb_file::native_store::decode_native_paged_ownership_epoch(data, &mut pos)
        .expect("fixture ownership epoch");
    let start = pos;
    let mut proofs = reddb_file::page_proof::decode_catalog(data, &mut pos)
        .expect("decode fixture proofs")
        .expect("fixture has published proofs");
    let (root, proof) = tree
        .seal_page_proofs()
        .expect("seal replacement tree")
        .expect("verified replacement tree");
    assert!(proofs.insert(root, proof).is_some());
    let mut encoded = Vec::new();
    reddb_file::page_proof::encode_catalog(&mut encoded, &proofs).expect("encode fixture proofs");
    assert_eq!(encoded.len(), pos - start);
    catalog.content_mut()[start..pos].copy_from_slice(&encoded);
    catalog.update_checksum();
    let reference = reddb_file::page_proof::PageReference {
        page_id: catalog.page_id(),
        digest: reddb_file::page_proof::page_digest(catalog.as_bytes()),
    };
    pager
        .write_page(catalog.page_id(), catalog)
        .expect("write fixture catalog");
    pager.sync().expect("sync replacement generation");
    pager
        .publish_manifest_reference(reference)
        .expect("seal fixture authority");
}

fn restore_fixture_home(path: &Path, page: &Page) {
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .open(path)
        .expect("fixture file");
    file.seek(SeekFrom::Start(u64::from(page.page_id()) * PAGE_BYTES))
        .expect("fixture home");
    file.write_all(page.as_bytes())
        .expect("inject incomplete physical redo");
    file.sync_all().expect("sync injected fault");
}

fn stage_published_physical_wal_update(
    source: &Path,
    scratch: &Path,
    collection: &str,
    tx_id: u64,
    mutate: impl FnOnce(&BTree, u32),
) -> Option<u64> {
    std::fs::copy(source, scratch).expect("copy source");
    let pager = Arc::new(open_disk_pager(scratch));
    let catalog = pager.read_manifest_page().expect("catalog");
    let resume = reddb_file::native_resume::decode_catalog_resume(catalog.content())
        .expect("decode resume")
        .expect("resume");
    let old_floor = resume.xid_high_water_mark;
    let root = resume.collections[collection].root_page;
    let format = reddb_file::decode_native_paged_metadata_header(catalog.content())
        .expect("header")
        .expect("native header")
        .format_version;
    let proof =
        reddb_file::native_store::decode_native_paged_catalog_tree_proofs(catalog.content())
            .expect("fixture proofs")
            .expect("verified fixture")[&root];
    let original_page = pager.read_page(root).expect("previous generation image");
    let tree = BTree::with_verified_root(Arc::clone(&pager), root, proof)
        .expect("restore verified fixture tree");
    mutate(&tree, format);
    assert_eq!(tree.root_page_id(), root);
    let page = pager.read_page(root).expect("updated root");
    publish_fixture_tree_proof(&pager, catalog, &tree);
    drop(tree);
    drop(pager);
    std::fs::copy(scratch, source).expect("copy published replacement authority");
    restore_fixture_home(source, &original_page);
    let wal = reddb_file::engine_wal_path(source);
    write_wal_tx(&wal, tx_id, &[(root, page.as_bytes().to_vec())], true);
    old_floor
}

#[test]
fn physical_wal_without_published_generation_is_rejected() {
    let directory = tempfile::tempdir().expect("directory");
    let source = directory.path().join("source.rdb");
    let (root, mut page) = recovery_page_fixture(&source);
    page.set_cell_count(0);
    page.update_checksum();
    let wal = reddb_file::engine_wal_path(&source);
    write_wal_tx(&wal, 42, &[(root, page.as_bytes().to_vec())], true);
    let before = std::fs::read(&source).expect("source image");
    let wal_before = std::fs::read(&wal).expect("WAL image");
    let err = assert_recover_rejected(
        &source,
        &directory.path().join("rejected"),
        &before,
        Some((&wal, &wal_before)),
    );
    assert!(err.contains("generation proof"), "{err}");
    assert_recovered_fixture(&source);
}

#[test]
fn physical_wal_recovery_advances_xid_floor_for_changed_existing_root() {
    let directory = tempfile::tempdir().unwrap();
    let source = directory.path().join("xid.rdb");
    let config = UnifiedStoreConfig {
        resident_memory_bytes_max: Some(BUDGET_64M),
        ..Default::default()
    };
    {
        let store = UnifiedStore::open_with_config(&source, config.clone()).unwrap();
        insert_int_row(&store, "rows", 1, 17);
        insert_int_row(&store, "rows", 2, 18);
        store.persist().unwrap();
    }
    let old_floor = stage_published_physical_wal_update(
        &source,
        &directory.path().join("prepare.rdb"),
        "rows",
        90_000,
        |tree, format| {
            let mut entity = UnifiedEntity::table_row(
                EntityId::new(50_000),
                "rows",
                60_000,
                vec![Value::Integer(17)],
            );
            entity.xmin = 50_000;
            entity.xmax = 70_000;
            entity.sequence_id = 70_000;
            let encoded = reddb_engine::storage::metadata_codec::serialize_entity_record(
                &entity, None, format,
            );
            tree.insert(&50_000u64.to_be_bytes(), &encoded).unwrap();
        },
    )
    .unwrap();
    let before = std::fs::read(&source).unwrap();
    let output = directory.path().join("xid-recovered");
    recover_paged_wal(&source, &output).unwrap();
    assert_eq!(std::fs::read(&source).unwrap(), before);
    let pager = open_ro_pager(&output.join("xid.rdb"));
    let resume = catalog_resume(&pager);
    assert!(resume.xid_high_water_mark.unwrap() >= old_floor.max(90_000));
    assert!(resume.entity_id_next > 50_000);
    assert!(resume.collections["rows"].entity_id_next > 50_000);
    assert!(resume.collections["rows"].row_id_next > 60_000);
    assert!(resume.collections["rows"].sequence_id_next > 70_000);
    assert_eq!(resume.collections["rows"].entities, 3);
    drop(pager);
    let store = UnifiedStore::open_with_config(output.join("xid.rdb"), config).unwrap();
    assert!(store.next_entity_id().raw() > 50_000);
    let rows = store.get_collection("rows").unwrap();
    assert!(rows.next_row_id() > 60_000);
    assert!(rows.sequence_id_next() > 70_000);
}

#[test]
fn physical_wal_recovery_keeps_secondary_index_consistent_with_changed_data() {
    let directory = tempfile::tempdir().unwrap();
    let source = directory.path().join("indexed.rdb");
    seed_records_table(
        &source,
        &["CREATE INDEX record_value ON records (value) USING HASH"],
        0,
        &["INSERT INTO records (id, value) VALUES (1, 'before')"],
    );
    stage_published_physical_wal_update(
        &source,
        &directory.path().join("modified.rdb"),
        "records",
        700,
        |tree, format| {
            let mut cursor = tree.cursor_first().unwrap();
            let (key, bytes) = cursor.next_with_budget(1024 * 1024).unwrap().unwrap();
            let id = EntityId::new(u64::from_be_bytes(key.as_slice().try_into().unwrap()));
            let (mut entity, metadata) =
                reddb_engine::storage::collection_read::EncodedRecord { id, bytes }
                    .decode(format)
                    .unwrap();
            let EntityData::Row(row) = &mut entity.data else {
                panic!("row")
            };
            if let Some(named) = row.named.as_mut() {
                named.insert("value".into(), Value::text("after"));
            }
            if row.columns.len() > 1 {
                row.columns[1] = Value::text("after");
            }
            let encoded = reddb_engine::storage::metadata_codec::serialize_paged_entity_record(
                &entity,
                metadata.as_ref(),
                format,
            );
            drop(cursor);
            tree.upsert(&key, &encoded).unwrap();
        },
    );
    let output = directory.path().join("index-recovered");
    recover_paged_wal(&source, &output).unwrap();
    let options = resident_opts(output.join("indexed.rdb"));
    for _ in 0..2 {
        let runtime = RedDBRuntime::with_options(options.clone()).unwrap();
        assert_eq!(
            query_one_col(
                &runtime,
                "SELECT id FROM records WHERE value = 'after'",
                "id"
            ),
            "1"
        );
        assert!(runtime
            .execute_query("SELECT id FROM records WHERE value = 'before'")
            .unwrap()
            .result
            .records
            .is_empty());
        assert_uses_index(&runtime, "SELECT id FROM records WHERE value = 'after'");
        runtime.graceful_shutdown(false).unwrap();
    }
}

#[test]
fn recover_pending_wal_on_copy_preserves_source_and_committed_records() {
    let directory = tempfile::tempdir().unwrap();
    let source = directory.path().join("source.rdb");
    seed_two_rows(&source, None);
    let wal = reddb_file::unified_wal_path(&source);
    let uncommitted = reddb_file::encode_store_wal_action_frame(
        &reddb_file::StoreWalActionFrame::DeleteEntityRecord {
            collection: "rows".into(),
            entity_id: EntityId::new(1).raw(),
        },
    )
    .unwrap();
    let record_end = write_wal_tx(&wal, 999, &[(0, uncommitted)], false) as usize;
    let source_image = std::fs::read(&source).unwrap();
    let wal_image = std::fs::read(&wal).unwrap();
    assert!(wal_image.len() > reddb_file::WAL_FILE_HEADER_BYTES);
    let output = directory.path().join("recovered");
    recover_paged_wal(&source, &output).expect("recover pending WAL");
    assert_eq!(std::fs::read(&source).unwrap(), source_image);
    assert_eq!(std::fs::read(&wal).unwrap(), wal_image);
    for _ in 0..2 {
        let store = UnifiedStore::open(output.join("source.rdb")).unwrap();
        assert_int_rows(&store, "rows", &[(1, 10), (2, 20)]);
    }

    let truncated = wal_image[..record_end - 1].to_vec();
    std::fs::write(&wal, &truncated).unwrap();
    assert_recover_rejected(
        &source,
        &directory.path().join("truncated"),
        &source_image,
        Some((&wal, &truncated)),
    );

    let mut corrupt = wal_image.clone();
    corrupt[record_end - 1] ^= 1;
    std::fs::write(&wal, &corrupt).unwrap();
    assert_recover_rejected(
        &source,
        &directory.path().join("corrupt-wal"),
        &source_image,
        Some((&wal, &corrupt)),
    );

    std::fs::write(&wal, &wal_image).unwrap();
    {
        let mut writer = WalWriter::open(&wal).unwrap();
        let action = reddb_file::encode_store_wal_action_frame(
            &reddb_file::StoreWalActionFrame::CreateCollection {
                name: "new_table".into(),
            },
        )
        .unwrap();
        writer
            .append(&WalRecord::TxCommitBatch {
                tx_id: 1000,
                actions: vec![action],
            })
            .unwrap();
        writer.sync().unwrap();
    }
    let legacy_action = reddb_file::encode_store_wal_action_frame(
        &reddb_file::StoreWalActionFrame::CreateCollection {
            name: "committed_legacy".into(),
        },
    )
    .unwrap();
    write_wal_tx(&wal, 1001, &[(0, legacy_action)], true);
    let schema_wal = std::fs::read(&wal).unwrap();
    let schema_output = directory.path().join("schema-wal");
    recover_paged_wal(&source, &schema_output).expect("replay committed collection creation");
    let recovered = UnifiedStore::open(schema_output.join("source.rdb")).unwrap();
    let cols = recovered.list_collections();
    assert!(cols.iter().any(|name| name == "new_table"));
    assert!(cols.iter().any(|name| name == "committed_legacy"));
    assert_eq!(std::fs::read(&source).unwrap(), source_image);
    assert_eq!(std::fs::read(&wal).unwrap(), schema_wal);
}

#[test]
fn recover_pending_wal_preserves_and_continues_the_audit_chain() {
    use reddb_server::runtime::audit_log::AuditLogger;
    use std::time::Duration;

    let directory = tempfile::tempdir().unwrap();
    let source = directory.path().join("audited.rdb");
    seed_two_rows(&source, None);
    let audit = reddb_file::legacy_audit_log_path(&source);
    {
        let logger = AuditLogger::for_data_path(&source);
        for action in ["admin/checkpoint", "admin/recover"] {
            logger.record(
                action,
                "operator",
                "audited.rdb",
                "ok",
                reddb_server::serde_json::Value::Null,
            );
        }
        assert!(logger.wait_idle(Duration::from_secs(2)));
    }
    let archived_plain = std::fs::read_to_string(&audit).unwrap();
    let archived_tip = archived_plain.lines().next_back().unwrap();
    let archived_hash =
        reddb_server::utils::to_hex(&reddb_server::crypto::sha256(archived_tip.as_bytes()));
    let rotated_audit = reddb_file::rotate_audit_log(&audit, 42)
        .unwrap()
        .compressed_path
        .unwrap();
    let rotated_before = std::fs::read(&rotated_audit).unwrap();
    let boundary = format!(r#"{{"event":"rotation-boundary","prev_hash":"{archived_hash}"}}"#);
    let boundary_hash =
        reddb_server::utils::to_hex(&reddb_server::crypto::sha256(boundary.as_bytes()));
    std::fs::write(
        &audit,
        format!("{boundary}\n{{\"event\":\"active\",\"prev_hash\":\"{boundary_hash}\"}}\n"),
    )
    .unwrap();
    let audit_before = std::fs::read(&audit).unwrap();
    let source_before = std::fs::read(&source).unwrap();
    let wal = reddb_file::unified_wal_path(&source);
    let wal_before = std::fs::read(&wal).unwrap();
    let output = directory.path().join("recovered");

    recover_paged_wal(&source, &output).expect("recover a store with audit evidence");
    assert_eq!(std::fs::read(&source).unwrap(), source_before);
    assert_eq!(std::fs::read(&wal).unwrap(), wal_before);
    assert_eq!(std::fs::read(&audit).unwrap(), audit_before);
    assert_eq!(std::fs::read(&rotated_audit).unwrap(), rotated_before);

    let recovered = output.join("audited.rdb");
    let recovered_audit = reddb_file::legacy_audit_log_path(&recovered);
    let recovered_rotated = output.join(rotated_audit.file_name().unwrap());
    assert_eq!(std::fs::read(&recovered_audit).unwrap(), audit_before);
    assert_eq!(std::fs::read(&recovered_rotated).unwrap(), rotated_before);
    let report = scrub_paged(&recovered).expect("scrub recovered store with verified audit");
    assert!(report.assets_verified);
    assert!(report.trees.findings.is_empty());
    assert_eq!(report.unclassified_pages, 0);
    assert_eq!(std::fs::read(&recovered_audit).unwrap(), audit_before);
    assert_eq!(std::fs::read(&recovered_rotated).unwrap(), rotated_before);

    let previous_line = String::from_utf8(audit_before)
        .unwrap()
        .lines()
        .next_back()
        .unwrap()
        .to_string();
    {
        let logger = AuditLogger::for_data_path(&recovered);
        logger.record(
            "admin/reopen",
            "operator",
            "audited.rdb",
            "ok",
            reddb_server::serde_json::Value::Null,
        );
        assert!(logger.wait_idle(Duration::from_secs(2)));
    }
    let body = std::fs::read_to_string(&recovered_audit).unwrap();
    let appended: reddb_server::serde_json::Value =
        reddb_server::serde_json::from_str(body.lines().next_back().unwrap()).unwrap();
    let expected =
        reddb_server::utils::to_hex(&reddb_server::crypto::sha256(previous_line.as_bytes()));
    assert_eq!(
        appended.get("prev_hash").and_then(|value| value.as_str()),
        Some(expected.as_str())
    );
    assert!(scrub_paged(&recovered).is_ok());

    let mut damaged = body.clone();
    flip_first_hex_after(&mut damaged, "\"prev_hash\":\"");
    std::fs::write(&recovered_audit, damaged).unwrap();
    let error = scrub_paged(&recovered).expect_err("scrub must reject a broken audit chain");
    assert!(
        error.to_string().contains("audit log hash chain"),
        "{error}"
    );
    std::fs::write(&recovered_audit, body).unwrap();

    let mut tampered = std::fs::read_to_string(&audit).unwrap();
    flip_first_hex_after(&mut tampered, "\"prev_hash\":\"");
    std::fs::write(&audit, tampered).unwrap();
    let err = assert_recover_rejected(
        &source,
        &directory.path().join("rejected-audit"),
        &source_before,
        Some((&wal, &wal_before)),
    );
    assert!(err.contains("audit log hash chain"), "{err}");

    let oversized = format!(
        r#"{{"detail":"{}","prev_hash":"{archived_hash}"}}"#,
        "x".repeat(1024 * 1024)
    );
    std::fs::write(&audit, oversized).unwrap();
    let rejected = directory.path().join("rejected-large-audit");
    let error = recover_paged_wal(&source, &rejected).expect_err("reject an oversized audit event");
    assert!(
        error.to_string().contains("audit log event exceeds"),
        "{error}"
    );
    assert!(!rejected.join("audited.rdb").exists());
}

#[test]
fn recover_pending_wal_for_disk_resident_store() {
    let directory = tempfile::tempdir().unwrap();
    let source = directory.path().join("resident.rdb");
    let config = UnifiedStoreConfig {
        resident_memory_bytes_max: Some(BUDGET_64M),
        ..Default::default()
    };
    seed_two_rows(&source, Some(config.clone()));
    let source_image = std::fs::read(&source).unwrap();
    let wal = reddb_file::unified_wal_path(&source);
    let wal_image = std::fs::read(&wal).unwrap();
    let destination = directory.path().join("resident-recovered");
    recover_paged_wal(&source, &destination).unwrap();
    assert_eq!(std::fs::read(&source).unwrap(), source_image);
    assert_eq!(std::fs::read(&wal).unwrap(), wal_image);
    for _ in 0..2 {
        let store =
            UnifiedStore::open_with_config(destination.join("resident.rdb"), config.clone())
                .unwrap();
        assert_int_rows(&store, "rows", &[(1, 10), (2, 20)]);
    }
}

#[test]
fn recover_wal_larger_than_256_mib_without_collecting_uncommitted_payloads() {
    fn digest(path: &Path) -> blake3::Hash {
        let mut input = std::fs::File::open(path).unwrap();
        let mut hash = blake3::Hasher::new();
        let mut bytes = vec![0; 1024 * 1024];
        loop {
            let n = input.read(&mut bytes).unwrap();
            if n == 0 {
                break;
            }
            hash.update(&bytes[..n]);
        }
        hash.finalize()
    }
    let directory = tempfile::tempdir().unwrap();
    let source = directory.path().join("large-wal.rdb");
    seed_two_rows(&source, None);
    let wal = reddb_file::unified_wal_path(&source);
    let mut random = 1u64;
    let bytes: Vec<u8> = (0..1024 * 1024)
        .map(|_| {
            random ^= random << 13;
            random ^= random >> 7;
            random ^= random << 17;
            random.to_le_bytes()[0]
        })
        .collect();
    let action = reddb_file::encode_store_wal_action_frame(
        &reddb_file::StoreWalActionFrame::SetAuxMetadata { bytes },
    )
    .unwrap();
    let frame = WalRecord::PageWrite {
        tx_id: 999,
        page_id: 0,
        data: action,
    }
    .encode();
    {
        let mut writer = WalWriter::open(&wal).unwrap();
        writer.append(&WalRecord::Begin { tx_id: 999 }).unwrap();
        for _ in 0..258 {
            writer.append_bytes(&frame).unwrap();
        }
        writer.sync().unwrap();
    }
    assert!(std::fs::metadata(&wal).unwrap().len() > 256 * 1024 * 1024);
    let wal_hash = digest(&wal);
    let source_image = std::fs::read(&source).unwrap();
    let output = directory.path().join("large-recovered");
    recover_paged_wal(&source, &output).expect("stream large WAL");
    assert_eq!(digest(&wal), wal_hash);
    assert_eq!(std::fs::read(&source).unwrap(), source_image);
    let store = UnifiedStore::open(output.join("large-wal.rdb")).unwrap();
    assert_int_rows(&store, "rows", &[(1, 10), (2, 20)]);
}

#[test]
fn pending_runtime_wal_child() {
    let Some(path) = std::env::var_os("REDDB_TEST_PENDING_RUNTIME_PATH") else {
        return;
    };
    let runtime = open_resident(PathBuf::from(path));
    exec_all(
        &runtime,
        &["INSERT INTO records (id, value) VALUES (2, 'after-crash')"],
    );
    std::process::exit(0);
}

#[test]
fn recover_pending_runtime_wal_preserves_sql_and_index_results() {
    let directory = tempfile::tempdir().unwrap();
    let source = directory.path().join("runtime.rdb");
    seed_records_table(
        &source,
        &["CREATE INDEX record_value ON records (value) USING HASH"],
        0,
        &["INSERT INTO records (id, value) VALUES (1, 'before-crash')"],
    );
    let child = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "pending_runtime_wal_child"])
        .env("REDDB_TEST_PENDING_RUNTIME_PATH", &source)
        .output()
        .unwrap();
    assert!(
        child.status.success(),
        "{}",
        String::from_utf8_lossy(&child.stdout)
    );
    let wal = reddb_file::unified_wal_path(&source);
    let before = std::fs::read(&source).unwrap();
    let wal_before = std::fs::read(&wal).unwrap();
    let metadata = reddb_file::physical_metadata_binary_path(&source);
    assert!(
        !metadata.exists(),
        "runtime metadata belongs inside the database"
    );
    assert!(wal_before.len() > reddb_file::WAL_FILE_HEADER_BYTES);
    let output = directory.path().join("runtime-recovered");
    recover_paged_wal(&source, &output).unwrap();
    assert_eq!(std::fs::read(&source).unwrap(), before);
    assert_eq!(std::fs::read(&wal).unwrap(), wal_before);
    assert!(!metadata.exists());
    assert!(!reddb_file::physical_metadata_binary_path(&output.join("runtime.rdb")).exists());
    let runtime = open_resident(output.join("runtime.rdb"));
    assert_eq!(
        query_one_col(
            &runtime,
            "SELECT id FROM records WHERE value = 'after-crash'",
            "id"
        ),
        "2"
    );
    assert_uses_index(
        &runtime,
        "SELECT id FROM records WHERE value = 'after-crash'",
    );
    runtime.graceful_shutdown(false).unwrap();
}

#[test]
fn pending_schema_wal_child() {
    let Some(path) = std::env::var_os("REDDB_TEST_SCHEMA_WAL_PATH") else {
        return;
    };
    let runtime = open_resident(PathBuf::from(path));
    exec_all(
        &runtime,
        &[
            "CREATE TABLE customers (id INT, name TEXT)",
            "CREATE INDEX customer_name ON customers (name) USING HASH",
            "ALTER TABLE customers ADD COLUMN points INT",
            "INSERT INTO customers (id, name, points) VALUES (7, 'Ada', 42)",
            "DROP TABLE obsolete",
        ],
    );
    std::process::exit(0);
}

#[test]
fn recover_schema_wal_preserves_created_and_dropped_tables_and_index() {
    let directory = tempfile::tempdir().unwrap();
    let source = directory.path().join("schema.rdb");
    {
        let runtime = open_resident(&source);
        exec_all(
            &runtime,
            &[
                "CREATE TABLE obsolete (id INT)",
                "INSERT INTO obsolete (id) VALUES (99)",
            ],
        );
        runtime.graceful_shutdown(false).unwrap();
    }
    let child = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "pending_schema_wal_child", "--nocapture"])
        .env("REDDB_TEST_SCHEMA_WAL_PATH", &source)
        .output()
        .unwrap();
    assert!(
        child.status.success(),
        "{}",
        String::from_utf8_lossy(&child.stderr)
    );
    let wal = reddb_file::unified_wal_path(&source);
    let action = reddb_file::encode_store_wal_action_frame(
        &reddb_file::StoreWalActionFrame::CreateCollection {
            name: "uncommitted_table".into(),
        },
    )
    .unwrap();
    write_wal_tx(&wal, 9001, &[(0, action)], false);
    let before = std::fs::read(&source).unwrap();
    let wal_before = std::fs::read(&wal).unwrap();
    let output = directory.path().join("recovered");
    recover_paged_wal(&source, &output).expect("recover committed DDL and data");
    assert_eq!(std::fs::read(&source).unwrap(), before);
    assert_eq!(std::fs::read(&wal).unwrap(), wal_before);
    let recovered = resident_opts(output.join("schema.rdb"));
    for _ in 0..2 {
        let runtime = RedDBRuntime::with_options(recovered.clone()).unwrap();
        let row = runtime
            .execute_query("SELECT id, points FROM customers WHERE name = 'Ada'")
            .unwrap();
        assert_eq!(row.result.records.len(), 1);
        assert_eq!(
            row.result.records[0].get("id").unwrap().display_string(),
            "7"
        );
        assert_eq!(
            row.result.records[0]
                .get("points")
                .unwrap()
                .display_string(),
            "42"
        );
        assert!(runtime.execute_query("SELECT id FROM obsolete").is_err());
        assert!(runtime
            .execute_query("SELECT * FROM uncommitted_table")
            .is_err());
        assert_uses_index(&runtime, "SELECT id FROM customers WHERE name = 'Ada'");
        runtime.graceful_shutdown(false).unwrap();
    }
}

#[test]
fn recover_wal_child_process() {
    let Some(source) = std::env::var_os("REDDB_WAL_RECOVERY_TEST_SOURCE") else {
        return;
    };
    let destination = std::env::var_os("REDDB_WAL_RECOVERY_TEST_DEST").unwrap();
    let _ = recover_paged_wal(Path::new(&source), Path::new(&destination));
}

#[test]
fn recover_wal_with_vault_child() {
    let Some(source) = std::env::var_os("REDDB_WAL_VAULT_TEST_SOURCE") else {
        return;
    };
    let destination = PathBuf::from(std::env::var_os("REDDB_WAL_VAULT_TEST_DEST").unwrap());
    if std::env::var_os("REDDB_WAL_VAULT_EXPECT_DENIAL").is_some() {
        let error = recover_paged_wal(Path::new(&source), &destination)
            .expect_err("vault must be authenticated");
        assert!(error.to_string().contains("vault"), "{error}");
        assert!(!destination.exists());
        return;
    }
    recover_paged_wal(Path::new(&source), &destination).expect("replay with vault");
    let output = destination.join("source.rdb");
    {
        let pager = open_ro_pager(&output);
        let state = Vault::open(&pager).unwrap().load(&pager).unwrap().unwrap();
        assert_eq!(state.kv["red.secret"], "preserved-secret");
    }
    let store = UnifiedStore::open(&output).unwrap();
    assert!(store.get("rows", EntityId::new(1)).is_some());
    assert!(store.get("rows", EntityId::new(2)).is_some());
}

#[test]
fn recover_pending_wal_authenticates_and_preserves_vault() {
    let directory = tempfile::tempdir().unwrap();
    let source = directory.path().join("source.rdb");
    let certificate = {
        let store = UnifiedStore::open(&source).unwrap();
        insert_int_row(&store, "rows", 1, 10);
        store.persist().unwrap();
        let pager = store.pager().unwrap();
        let cert = seed_vault(&pager, "red.secret", "preserved-secret".into());
        pager.sync().unwrap();
        insert_int_row(&store, "rows", 2, 20);
        cert
    };
    let original = std::fs::read(&source).unwrap();
    let wal = reddb_file::unified_wal_path(&source);
    let wal_original = std::fs::read(&wal).unwrap();
    let wrong_cert = KeyPair::generate().certificate_hex();
    for (mode, cert, deny) in [
        ("missing", None, true),
        ("wrong", Some(wrong_cert.as_str()), true),
        ("correct", Some(certificate.as_str()), false),
    ] {
        run_vault_child(
            "recover_wal_with_vault_child",
            &source,
            &directory.path().join(mode),
            "REDDB_WAL_VAULT_TEST_SOURCE",
            "REDDB_WAL_VAULT_TEST_DEST",
            cert,
            deny.then_some(("REDDB_WAL_VAULT_EXPECT_DENIAL", "1")),
            Some("REDDB_WAL_VAULT_EXPECT_DENIAL"),
        );
        assert_eq!(std::fs::read(&source).unwrap(), original);
        assert_eq!(std::fs::read(&wal).unwrap(), wal_original);
    }
}

#[test]
fn interrupted_wal_copy_does_not_publish_or_modify_source() {
    let directory = tempfile::tempdir().unwrap();
    let source = directory.path().join("source.rdb");
    fixture(&source);
    let wal = reddb_file::unified_wal_path(&source);
    write_wal_tx(&wal, 123, &[], false);
    let source_image = std::fs::read(&source).unwrap();
    let wal_image = std::fs::read(&wal).unwrap();
    let destination = directory.path().join("interrupted");
    let mut child = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "recover_wal_child_process"])
        .env("REDDB_WAL_RECOVERY_TEST_SOURCE", &source)
        .env("REDDB_WAL_RECOVERY_TEST_DEST", &destination)
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
        .unwrap();
    let started = std::time::Instant::now();
    while !destination.join(".wal-replay").join("source.rdb").exists() {
        assert!(
            child.try_wait().unwrap().is_none(),
            "recovery ended before interruption"
        );
        if started.elapsed() > std::time::Duration::from_secs(30) {
            child.kill().unwrap();
            child.wait().unwrap();
            panic!("recovery did not start copying");
        }
        std::thread::yield_now();
    }
    child.kill().unwrap();
    child.wait().unwrap();
    assert!(!destination.join("source.rdb").exists());
    assert!(
        destination.join(".wal-replay").join("source.rdb").exists(),
        "interrupted recovery must preserve its private replay evidence"
    );
    assert_eq!(std::fs::read(&source).unwrap(), source_image);
    assert_eq!(std::fs::read(&wal).unwrap(), wal_image);
}

fn fixture(path: &Path) {
    let pager = Arc::new(Pager::open_default(path).expect("new pager"));
    // Reproduce abandoned allocations below the live root, not just a free tail.
    for _ in 0..512 {
        let page = pager
            .allocate_page(PageType::Overflow)
            .expect("abandoned page");
        pager
            .write_page(page.page_id(), page)
            .expect("write abandoned page");
    }
    let tree = BTree::new(Arc::clone(&pager));
    for id in 0u64..1000 {
        tree.insert(&id.to_be_bytes(), &payload(id))
            .expect("insert");
    }
    write_catalog(&pager, &[("rows", tree.root_page_id())], None);
}

#[test]
fn system_collection_aliases_persist_under_canonical_names_without_renaming_user_collections() {
    let directory = tempfile::tempdir().unwrap();
    let source = directory.path().join("names.rdb");
    let names = [
        ("red_index_registry", "red.index.registry"),
        // Retired spelling: no longer mapped, so it persists under its own name.
        ("red_config", "red_config"),
        ("red_queue_meta", "red.queue.meta"),
        ("red.timeseries.meta", "red.timeseries.meta"),
        ("red_queue_meta_user", "red_queue_meta_user"),
    ];
    {
        let store = UnifiedStore::open(&source).unwrap();
        for (position, (input, _)) in names.iter().enumerate() {
            let id = (position + 1) as u64;
            store
                .insert_auto(
                    input,
                    UnifiedEntity::table_row(
                        EntityId::new(id),
                        *input,
                        id,
                        vec![Value::text(format!("value-{id}"))],
                    ),
                )
                .unwrap();
        }
        store.persist().unwrap();
    }
    for _ in 0..2 {
        let store = UnifiedStore::open(&source).unwrap();
        let collections = store.list_collections();
        for (position, (input, expected)) in names.iter().enumerate() {
            let id = (position + 1) as u64;
            assert!(
                collections.iter().any(|name| name == expected),
                "missing {expected}: {collections:?}"
            );
            if input != expected {
                assert!(!collections.iter().any(|name| name == input));
            }
            for spelling in [input, expected] {
                let entity = store
                    .get(spelling, EntityId::new(id))
                    .expect("preserved row");
                assert_eq!(entity.kind.collection(), *expected);
                assert_eq!(
                    entity.data.as_row().unwrap().columns,
                    vec![Value::text(format!("value-{id}"))]
                );
            }
        }
        store.persist().unwrap();
    }
}

#[test]
fn compact_rewrites_live_records_and_preserves_source() {
    let directory = tempfile::tempdir().expect("directory");
    let source = directory.path().join("source.rdb");
    fixture(&source);
    let before = std::fs::read(&source).expect("source image");
    let destination = directory.path().join("compacted");
    let report = compact_paged(&source, &destination).expect("compact");
    assert!(
        !destination.join("compaction.progress.json").exists(),
        "a completed single-file compact must remove transient progress state"
    );
    assert!(report.destination_bytes < report.source_bytes / 2);
    assert_eq!(report.records, 1000);
    assert_eq!(std::fs::read(&source).expect("preserved image"), before);
    let pager = Arc::new(open_ro_pager(&destination.join("source.rdb")));
    let tree = BTree::with_root(Arc::clone(&pager), first_root(&pager));
    for id in 0u64..1000 {
        assert_eq!(
            tree.get(&id.to_be_bytes()).expect("lookup"),
            Some(payload(id))
        );
    }
}

#[test]
fn compact_rewrites_a_source_with_page_aligned_trailing_allocation() {
    let directory = tempfile::tempdir().expect("directory");
    let source = directory.path().join("source.rdb");
    fixture(&source);
    let committed_bytes = std::fs::metadata(&source).expect("source metadata").len();
    {
        let mut file = std::fs::OpenOptions::new()
            .append(true)
            .open(&source)
            .expect("open source tail");
        file.write_all(&vec![0xA5; 2 * PAGE_BYTES as usize])
            .expect("append stale page-aligned allocation");
        file.sync_all().expect("sync source tail");
    }
    let before = std::fs::read(&source).expect("source image");
    let destination = directory.path().join("compacted");
    let report = compact_paged(&source, &destination).expect("compact trailing allocation");
    assert_eq!(report.source_bytes, committed_bytes + 2 * PAGE_BYTES);
    assert_eq!(std::fs::read(&source).expect("preserved source"), before);
    assert!(report.destination_bytes < committed_bytes);
    let pager = open_ro_pager(&destination.join("source.rdb"));
    assert_eq!(
        pager.page_count().expect("compacted page count") as u64 * PAGE_BYTES,
        report.destination_bytes
    );
}

#[test]
fn compact_rejects_truncated_or_partial_trailing_allocation() {
    let directory = tempfile::tempdir().expect("directory");
    for (name, length_adjustment) in [("truncated", -(PAGE_BYTES as i64)), ("partial-tail", 1_i64)]
    {
        let source = directory.path().join(format!("{name}.rdb"));
        fixture(&source);
        let committed_bytes = std::fs::metadata(&source).expect("source metadata").len();
        std::fs::OpenOptions::new()
            .write(true)
            .open(&source)
            .expect("open source")
            .set_len(
                committed_bytes
                    .checked_add_signed(length_adjustment)
                    .expect("fixture length"),
            )
            .expect("resize source");
        let destination = directory.path().join(format!("{name}-compacted"));
        let error = compact_paged(&source, &destination).expect_err("reject unsafe boundary");
        assert!(
            error
                .to_string()
                .contains("source allocation boundary differs from file length"),
            "unexpected {name} error: {error}"
        );
        assert!(!destination.exists());
    }
}

#[test]
fn scrub_paged_trees_reports_corruption_without_changing_source() {
    let directory = tempfile::tempdir().expect("directory");
    let source = directory.path().join("source.rdb");
    fixture(&source);
    let root = {
        let pager = Arc::new(Pager::open_default(&source).expect("open source"));
        let first = first_root(&pager);
        let second = BTree::new(Arc::clone(&pager));
        for id in 0u64..3 {
            second
                .insert(&id.to_be_bytes(), b"healthy")
                .expect("insert");
        }
        write_catalog(
            &pager,
            &[("rows", first), ("healthy", second.root_page_id())],
            None,
        );
        first
    };
    let before = std::fs::read(&source).expect("source image");
    let report = scrub_paged_trees(&source).expect("scrub healthy trees");
    assert_eq!(report.trees_verified, 2);
    assert_eq!(report.records_verified, 1003);
    assert!(report.findings.is_empty());
    assert_eq!(std::fs::read(&source).expect("preserved image"), before);

    flip_byte_at(&source, u64::from(root) * PAGE_BYTES + 100, 0x80);
    let damaged = std::fs::read(&source).expect("damaged image");
    let report = scrub_paged_trees(&source).expect("report corruption");
    assert_eq!(report.trees_verified, 1);
    assert_eq!(report.records_verified, 3);
    assert_eq!(report.findings.len(), 1);
    assert_eq!(report.findings[0].collection, "rows");
    assert_eq!(report.findings[0].root_page, root);
    let destination = directory.path().join("unsafe-recovery");
    assert!(salvage_paged_indexes(&source, &destination).is_err());
    assert!(!destination.exists());
    assert_eq!(std::fs::read(&source).expect("preserved damage"), damaged);
}

#[test]
fn destroyed_paged_superblocks_do_not_trigger_embedded_carving() {
    let directory = tempfile::tempdir().expect("directory");
    let source = directory.path().join("source.rdb");
    let destination = directory.path().join("recovered.rdb");
    fixture(&source);
    {
        let mut file = std::fs::OpenOptions::new()
            .write(true)
            .open(&source)
            .expect("open source for fault injection");
        file.write_all(&vec![0; reddb_file::PAGED_SUPERBLOCK_ZONE_SIZE])
            .expect("destroy both superblocks");
        file.seek(SeekFrom::End(0)).expect("end");
        let mut embedded_value =
            reddb_file::encode_native_store_header(reddb_file::STORE_VERSION_CURRENT);
        embedded_value.extend_from_slice(&[0; 16]);
        reddb_file::append_native_store_crc32_footer(&mut embedded_value);
        file.write_all(&embedded_value)
            .expect("embedded-looking bytes");
        file.sync_all().expect("sync fault injection");
    }
    let damaged = std::fs::read(&source).expect("damaged image");
    let error = reddb_file::salvage_embedded_store(&source, &destination)
        .expect_err("paged source must not be carved as embedded");
    assert!(error.to_string().contains("paged"), "{error}");
    assert!(!destination.exists());
    assert_eq!(std::fs::read(&source).expect("preserved source"), damaged);
}

#[test]
fn compact_refuses_busy_source_and_existing_destination() {
    let directory = tempfile::tempdir().expect("directory");
    let source = directory.path().join("source.rdb");
    fixture(&source);
    let destination = directory.path().join("compacted");
    let pager = Pager::open_default(&source).expect("writer");
    assert!(scrub_paged_trees(&source).is_err());
    assert!(salvage_paged_indexes(&source, &destination).is_err());
    assert!(compact_paged(&source, &destination).is_err());
    assert!(!destination.exists());
    drop(pager);
    std::fs::create_dir(&destination).expect("existing output");
    assert!(compact_paged(&source, &destination).is_err());
}

#[test]
fn compact_preserves_chained_authenticated_vault_and_native_blob() {
    let directory = tempfile::tempdir().expect("directory");
    let source = directory.path().join("source.rdb");
    fixture(&source);
    let pager = Pager::open_default(&source).expect("pager");
    let secret = "private-secret".repeat(9000);
    let certificate = seed_vault(&pager, "red.secret.large", secret.clone());
    let payload = vec![0x73; 5000];
    let mut blob = pager.allocate_page(PageType::NativeMeta).expect("blob");
    let encoded = reddb_file::encode_native_blob_page(0, &payload);
    blob.content_mut()[..encoded.len()].copy_from_slice(&encoded);
    let root = blob.page_id();
    pager.write_page(root, blob).expect("blob page");
    let summary = reddb_file::NativeVectorArtifactPageSummary {
        collection: "rows".into(),
        artifact_kind: "test-opaque".into(),
        root_page: root,
        page_count: 1,
        byte_len: payload.len() as u64,
        checksum: reddb_file::native_store_page_checksum(&payload),
    };
    let encoded = reddb_file::encode_native_vector_artifact_store_page(&[summary]);
    let mut summary = pager
        .allocate_page(PageType::NativeMeta)
        .expect("artifact summary");
    summary.content_mut()[..encoded.len()].copy_from_slice(&encoded);
    let mut physical = pager.physical_header().expect("physical");
    physical.vector_artifact_page = summary.page_id();
    physical.vector_artifact_checksum = reddb_file::native_store_page_checksum(&encoded);
    pager
        .write_page(summary.page_id(), summary)
        .expect("write summary");
    pager
        .update_physical_header(physical)
        .expect("publish physical");
    pager.sync().expect("sync");
    drop(pager);

    let destination = directory.path().join("compacted");
    compact_paged(&source, &destination).expect("compact");
    let pager = Pager::open_default(destination.join("source.rdb")).expect("reopen");
    let restored = Vault::with_certificate(&pager, &certificate)
        .expect("original certificate")
        .load(&pager)
        .expect("authenticated decrypt")
        .expect("vault state");
    assert!(restored.bootstrapped);
    assert_eq!(restored.kv["red.secret.large"], secret);
    let physical = pager.physical_header().expect("physical");
    let page = pager
        .read_page(physical.vector_artifact_page)
        .expect("summary");
    let summary =
        reddb_file::decode_native_vector_artifact_store_page(page.content()).expect("decode");
    let blob = pager.read_page(summary[0].root_page).expect("blob");
    assert_eq!(
        reddb_file::decode_native_blob_page(blob.content())
            .expect("payload")
            .1,
        payload
    );
}

#[test]
fn index_salvage_refuses_unverified_vault() {
    let directory = tempfile::tempdir().expect("directory");
    let source = directory.path().join("source.rdb");
    let destination = directory.path().join("recovered");
    fixture(&source);
    {
        let pager = Pager::open_default(&source).expect("pager");
        seed_vault(&pager, "red.secret", "secret".into());
        pager.sync().expect("checkpoint");
    }
    let image = std::fs::read(&source).unwrap();
    assert!(scrub_paged(&source).is_err());
    let error = salvage_paged_indexes(&source, &destination).expect_err("unverified vault");
    assert!(error.to_string().contains("vault"), "{error}");
    assert!(!destination.exists());
    assert_eq!(std::fs::read(&source).unwrap(), image);
}

#[test]
fn authenticated_vault_recovery_child() {
    let Some(source) = std::env::var_os("REDDB_TEST_VAULT_SOURCE") else {
        return;
    };
    let source = Path::new(&source);
    let destination = PathBuf::from(std::env::var_os("REDDB_TEST_VAULT_DEST").unwrap());
    if std::env::var_os("REDDB_TEST_VAULT_ACCEPT").is_none() {
        let scrub_error = scrub_paged(source).expect_err("vault must be rejected");
        assert!(scrub_error.to_string().contains("vault"), "{scrub_error}");
        let salvage_error =
            salvage_paged_indexes(source, &destination).expect_err("vault must be rejected");
        assert!(
            salvage_error.to_string().contains("vault"),
            "{salvage_error}"
        );
        assert!(!destination.exists());
        return;
    }
    assert_eq!(scrub_paged(source).unwrap().trees.findings.len(), 1);
    let report = salvage_paged_indexes(source, &destination).expect("recover authenticated vault");
    assert_eq!(report.indexes.len(), 1);
    let pager = open_ro_pager(&destination.join("source.rdb"));
    let state = Vault::open(&pager).unwrap().load(&pager).unwrap().unwrap();
    assert_eq!(state.kv["red.secret.large"], "private-secret".repeat(9000));
}

#[test]
fn salvage_authenticates_vault_before_and_after_relocation() {
    let directory = tempfile::tempdir().unwrap();
    let source = directory.path().join("source.rdb");
    seed_records_table(
        &source,
        &["CREATE INDEX record_value ON records (value) USING HASH"],
        0,
        &["INSERT INTO records (id, value) VALUES (1, 'saved')"],
    );
    let (certificate, root) = {
        let pager = open_disk_pager(&source);
        let cert = seed_vault(&pager, "red.secret.large", "private-secret".repeat(9000));
        let root = catalog_resume(&pager).collections["records"].secondary_indices["record_value"]
            .root_page;
        pager.sync().unwrap();
        (cert, root)
    };
    damage_page(&source, root);
    let before = std::fs::read(&source).unwrap();
    let wrong_cert = KeyPair::generate().certificate_hex();
    for (mode, cert, accept) in [
        ("missing", None, false),
        ("wrong", Some(wrong_cert.as_str()), false),
        ("correct", Some(certificate.as_str()), true),
    ] {
        run_vault_child(
            "authenticated_vault_recovery_child",
            &source,
            &directory.path().join(mode),
            "REDDB_TEST_VAULT_SOURCE",
            "REDDB_TEST_VAULT_DEST",
            cert,
            accept.then_some(("REDDB_TEST_VAULT_ACCEPT", "1")),
            Some("REDDB_TEST_VAULT_ACCEPT"),
        );
        assert_eq!(std::fs::read(&source).unwrap(), before);
    }
    let mut damaged_vault = before;
    damaged_vault[2 * PAGE_BYTES as usize + HEADER_SIZE + 60] ^= 1;
    let tampered = directory.path().join("tampered.rdb");
    std::fs::write(&tampered, &damaged_vault).unwrap();
    run_vault_child(
        "authenticated_vault_recovery_child",
        &tampered,
        &directory.path().join("tampered-output"),
        "REDDB_TEST_VAULT_SOURCE",
        "REDDB_TEST_VAULT_DEST",
        Some(&certificate),
        None,
        Some("REDDB_TEST_VAULT_ACCEPT"),
    );
    assert_eq!(std::fs::read(&tampered).unwrap(), damaged_vault);
}

#[test]
fn physical_scrub_detects_native_metadata_damage_without_writes() {
    let directory = tempfile::tempdir().expect("directory");
    let source = directory.path().join("source.rdb");
    fixture(&source);
    let id = {
        let pager = Pager::open_default(&source).expect("pager");
        let data =
            reddb_file::encode_native_collection_roots_page(&std::collections::BTreeMap::new());
        let mut page = pager
            .allocate_page(PageType::NativeMeta)
            .expect("native metadata");
        let id = page.page_id();
        page.content_mut()[..data.len()].copy_from_slice(&data);
        pager.write_page(id, page).expect("write metadata");
        let mut physical = pager.physical_header().unwrap();
        physical.collection_roots_page = id;
        physical.collection_roots_checksum = reddb_file::native_store_page_checksum(&data);
        pager.update_physical_header(physical).unwrap();
        pager.sync().unwrap();
        id
    };
    let before = std::fs::read(&source).unwrap();
    let report = scrub_paged(&source).expect("scrub healthy metadata");
    assert!(report.assets_verified);
    assert!(report.trees.findings.is_empty());
    assert!(
        report.unclassified_pages >= 512,
        "abandoned allocations remain explicitly unclassified"
    );
    assert_eq!(std::fs::read(&source).unwrap(), before);
    damage_page(&source, id);
    let damaged = std::fs::read(&source).unwrap();
    assert!(scrub_paged(&source).is_err());
    assert_eq!(std::fs::read(&source).unwrap(), damaged);
}

#[test]
fn salvage_preserves_healthy_collection_and_reports_lost_data_page() {
    let directory = tempfile::tempdir().expect("directory");
    let initial = directory.path().join("initial.rdb");
    {
        let store = UnifiedStore::open(&initial).expect("store");
        for (collection, first_id) in [("healthy", 1), ("damaged", 101)] {
            store.create_collection(collection).unwrap();
            for id in first_id..first_id + 5 {
                let entity = UnifiedEntity::table_row(
                    EntityId::new(id),
                    collection,
                    id,
                    vec![Value::Integer(id as i64)],
                );
                store.insert(collection, entity).unwrap();
            }
        }
        store.persist().expect("checkpoint");
    }
    let compacted = directory.path().join("input");
    compact_paged(&initial, &compacted).expect("prepare fully owned store");
    let source = compacted.join("initial.rdb");
    let root = {
        let pager = open_ro_pager(&source);
        let root = collection_root(&pager, "damaged");
        assert_ne!(root, 0);
        assert_eq!(
            pager.read_page(root).unwrap().page_type().unwrap(),
            PageType::BTreeLeaf
        );
        root
    };
    damage_page(&source, root);
    let before = std::fs::read(&source).unwrap();
    let destination = directory.path().join("recovered");
    let report =
        salvage_paged_collections(&source, &destination).expect("recover healthy collection");
    assert_eq!(report.collections.len(), 1);
    assert_eq!(report.collections[0].collection, "damaged");
    assert_eq!(report.collections[0].root_page, root);
    let loss_report = std::fs::read_to_string(destination.join("salvage.json")).unwrap();
    for needle in [
        "\"skipped_entities\":null",
        "\"page_generation_freshness_verified\":false",
        "\"safe_for_writes\":false",
    ] {
        assert!(loss_report.contains(needle), "{needle}");
    }
    assert_eq!(std::fs::read(&source).unwrap(), before);

    let output = destination.join("initial.rdb");
    let recovered_image = std::fs::read(&output).unwrap();
    let error = match UnifiedStore::open(&output) {
        Ok(_) => panic!("recovered legacy store must reject writable open"),
        Err(error) => error,
    };
    assert!(error.to_string().contains("read-only"), "{error}");
    assert_eq!(std::fs::read(&output).unwrap(), recovered_image);
    let pager = Arc::new(open_ro_pager(&output));
    assert!(pager.header().unwrap().is_recovery_read_only());
    assert!(
        reddb_file::file_format::PAGE_RECOVERY_READ_ONLY_FILE_VERSION
            > reddb_file::file_format::PAGE_SECONDARY_INDEX_FILE_VERSION
    );
    let catalog = pager.read_manifest_page().unwrap();
    let header = reddb_file::decode_native_paged_metadata_header(catalog.content())
        .unwrap()
        .unwrap();
    let healthy_root = collection_root(&pager, "healthy");
    assert_eq!(collection_root(&pager, "damaged"), 0);
    let tree = BTree::with_root(pager, healthy_root);
    let mut cursor = tree.cursor_first().unwrap();
    let mut records = Vec::new();
    while let Some(record) = cursor.next_with_budget(1024 * 1024).unwrap() {
        records.push(record);
    }
    assert_eq!(records.len(), 5);
    let bytes = records
        .into_iter()
        .find(|(key, _)| key == &1u64.to_be_bytes())
        .unwrap()
        .1;
    let (entity, _) = reddb_engine::storage::collection_read::EncodedRecord {
        id: EntityId::new(1),
        bytes,
    }
    .decode(header.format_version)
    .unwrap();
    let EntityData::Row(row) = entity.data else {
        panic!("expected row")
    };
    assert_eq!(row.columns[0], Value::Integer(1));
    drop(cursor);
    drop(tree);

    for copy in 0..reddb_file::PAGED_SUPERBLOCK_SLOT_COUNT {
        let path = directory.path().join(format!("one-superblock-{copy}.rdb"));
        let mut bytes = recovered_image.clone();
        bytes[copy * reddb_file::PAGED_SUPERBLOCK_SLOT_SIZE + 40] ^= 1;
        std::fs::write(&path, &bytes).unwrap();
        let error = match Pager::open(
            &path,
            PagerConfig {
                disk_residency: true,
                ..PagerConfig::default()
            },
        ) {
            Ok(_) => panic!("single surviving fence must refuse a writer"),
            Err(error) => error,
        };
        assert!(error.to_string().contains("read-only"), "{error}");
        assert_eq!(std::fs::read(&path).unwrap(), bytes);
    }
}

#[test]
fn ordinary_format_upgrade_cannot_create_recovery_only_version() {
    let directory = tempfile::tempdir().unwrap();
    let source = directory.path().join("source.rdb");
    let pager = Pager::open_default(&source).unwrap();
    let initial = pager.header().unwrap().version;
    let error = pager
        .fence_file_format_version(reddb_file::file_format::PAGE_RECOVERY_READ_ONLY_FILE_VERSION)
        .expect_err("recovery fence must not be available as a normal upgrade");
    assert!(error.to_string().contains("reserved"), "{error}");
    assert_eq!(pager.header().unwrap().version, initial);
    pager
        .allocate_page(PageType::BTreeLeaf)
        .expect("ordinary writer remains usable");
}

#[test]
fn collection_salvage_refuses_a_damaged_interior_root() {
    let directory = tempfile::tempdir().expect("directory");
    let source = directory.path().join("source.rdb");
    fixture(&source);
    let root = {
        let pager = Pager::open_default(&source).unwrap();
        let root = first_root(&pager);
        assert_eq!(
            pager.read_page(root).unwrap().page_type().unwrap(),
            PageType::BTreeInterior
        );
        root
    };
    damage_page(&source, root);
    let before = std::fs::read(&source).unwrap();
    let destination = directory.path().join("rejected");
    let error =
        salvage_paged_collections(&source, &destination).expect_err("cannot classify descendants");
    assert!(error.to_string().contains("leaf-root"), "{error}");
    assert!(!destination.exists());
    assert_eq!(std::fs::read(&source).unwrap(), before);
}

#[test]
fn salvage_recovers_readable_leaves_of_a_multi_page_collection() {
    let directory = tempfile::tempdir().unwrap();
    let initial = directory.path().join("source.rdb");
    fixture(&initial);
    let compacted = directory.path().join("compacted");
    compact_paged(&initial, &compacted).unwrap();
    let source = compacted.join("source.rdb");
    let (damaged_id, lost, overflow_leaf) = {
        let pager = Arc::new(Pager::open_default(&source).unwrap());
        let tree = BTree::with_root(Arc::clone(&pager), first_root(&pager));
        let leaves = structural_leaves(&pager, &tree);
        assert!(leaves.len() > 2);
        let (damaged_id, lost) = leaves
            .iter()
            .find_map(|id| {
                let keys = leaf_u64_keys(&pager.read_page(*id).unwrap(), 8);
                (!keys.is_empty() && keys.iter().all(|key| key % 100 != 0)).then_some((*id, keys))
            })
            .expect("leaf without overflow values");
        let overflow_leaf = leaves
            .iter()
            .copied()
            .find(|id| {
                leaf_u64_keys(&pager.read_page(*id).unwrap(), 8)
                    .into_iter()
                    .any(|key| key % 100 == 0)
            })
            .expect("leaf with overflow value");
        assert!(!lost.is_empty() && lost.len() < 1000);
        (damaged_id, lost, overflow_leaf)
    };
    let clean = std::fs::read(&source).unwrap();
    damage_page(&source, damaged_id);
    let original = std::fs::read(&source).unwrap();
    let recovered = directory.path().join("recovered-leaves");
    let report = salvage_paged_collections(&source, &recovered).expect("recover intact leaves");
    assert_eq!(report.collections.len(), 1);
    assert!(report.machine_json().contains(&damaged_id.to_string()));
    assert_eq!(std::fs::read(&source).unwrap(), original);
    let output = recovered.join("source.rdb");
    assert!(Pager::open_default(&output).is_err());
    let pager = Arc::new(open_ro_pager(&output));
    let tree = BTree::with_root(Arc::clone(&pager), first_root(&pager));
    for id in 0u64..1000 {
        assert_eq!(
            tree.get(&id.to_be_bytes()).unwrap(),
            (!lost.contains(&id)).then(|| payload(id)),
            "record {id}"
        );
    }
    let overflow_source = directory.path().join("overflow.rdb");
    let mut ambiguous = clean;
    ambiguous[overflow_leaf as usize * PAGE_BYTES as usize + 100] ^= 1;
    std::fs::write(&overflow_source, &ambiguous).unwrap();
    let refused = directory.path().join("unclassified-overflow");
    let error = salvage_paged_collections(&overflow_source, &refused)
        .expect_err("unknown overflow ownership must be refused");
    assert!(error.to_string().contains("unclassified"), "{error}");
    assert!(!refused.join("overflow.rdb").exists());
    assert_eq!(std::fs::read(&overflow_source).unwrap(), ambiguous);
}

#[test]
fn salvage_recovers_tree_with_multiple_interior_levels() {
    let directory = tempfile::tempdir().unwrap();
    let source = directory.path().join("deep.rdb");
    let key = |id: u64| {
        let mut value = id.to_be_bytes().to_vec();
        value.extend_from_slice(&[0x5a; 800]);
        value
    };
    {
        let pager = Arc::new(Pager::open_default(&source).unwrap());
        let tree = BTree::new(Arc::clone(&pager));
        for id in 0u64..800 {
            tree.insert(&key(id), &id.to_le_bytes()).unwrap();
        }
        write_catalog(&pager, &[("rows", tree.root_page_id())], None);
    }
    let compacted = directory.path().join("deep-compacted");
    compact_paged(&source, &compacted).unwrap();
    let source = compacted.join("deep.rdb");
    let (damaged, lost) = {
        let pager = Arc::new(Pager::open_default(&source).unwrap());
        let tree = BTree::with_root(Arc::clone(&pager), first_root(&pager));
        assert!(
            tree.retired_pages()
                .unwrap()
                .iter()
                .filter(|id| {
                    pager.read_page(**id).unwrap().page_type().unwrap() == PageType::BTreeInterior
                })
                .count()
                > 1
        );
        let leaves = structural_leaves(&pager, &tree);
        let damaged = leaves[leaves.len() / 2];
        let lost = leaf_u64_keys(&pager.read_page(damaged).unwrap(), 808);
        (damaged, lost)
    };
    damage_page(&source, damaged);
    let before = std::fs::read(&source).unwrap();
    let output = directory.path().join("deep-recovered");
    salvage_paged_collections(&source, &output).unwrap();
    assert_eq!(std::fs::read(&source).unwrap(), before);
    let pager = Arc::new(open_ro_pager(&output.join("deep.rdb")));
    let tree = BTree::with_root(Arc::clone(&pager), first_root(&pager));
    for id in 0u64..800 {
        assert_eq!(
            tree.get(&key(id)).unwrap(),
            (!lost.contains(&id)).then(|| id.to_le_bytes().to_vec())
        );
    }
}

#[test]
fn collection_salvage_refuses_catalog_cross_references() {
    let directory = tempfile::tempdir().expect("directory");
    let source = directory.path().join("source.rdb");
    fixture(&source);
    {
        let pager = Pager::open_default(&source).unwrap();
        let root = first_root(&pager);
        write_catalog(&pager, &[("rows", root)], Some((1, 2, 0, "rows")));
    }
    let before = std::fs::read(&source).unwrap();
    let destination = directory.path().join("rejected");
    let error = salvage_paged_collections(&source, &destination)
        .expect_err("cross references require separate recovery");
    assert!(error.to_string().contains("reference-free"), "{error}");
    assert!(!destination.exists());
    assert_eq!(std::fs::read(&source).unwrap(), before);
}

#[test]
fn collection_salvage_never_discards_damaged_system_collections() {
    let directory = tempfile::tempdir().unwrap();
    let source = directory.path().join("source.rdb");
    fixture(&source);
    let root = {
        let pager = Pager::open_default(&source).unwrap();
        let root = first_root(&pager);
        write_catalog(&pager, &[("red.config", root)], None);
        root
    };
    damage_page(&source, root);
    let before = std::fs::read(&source).unwrap();
    let destination = directory.path().join("rejected");
    let error =
        salvage_paged_collections(&source, &destination).expect_err("system collection damage");
    assert!(error.to_string().contains("system collections"), "{error}");
    assert!(!destination.exists());
    assert_eq!(std::fs::read(&source).unwrap(), before);
}

#[test]
fn compact_rejects_pending_wal_and_does_not_publish_corruption() {
    let directory = tempfile::tempdir().expect("directory");
    let source = directory.path().join("source.rdb");
    fixture(&source);
    let wal = reddb_file::unified_wal_path(&source);
    let mut pending = reddb_file::encode_wal_file_header().to_vec();
    pending.extend_from_slice(b"uncheckpointed");
    std::fs::write(&wal, pending).expect("pending WAL");
    assert!(scrub_paged_trees(&source)
        .expect_err("pending WAL")
        .to_string()
        .contains("WAL"));
    let destination = directory.path().join("compacted");
    assert!(salvage_paged_indexes(&source, &destination).is_err());
    assert!(compact_paged(&source, &destination)
        .expect_err("pending WAL")
        .to_string()
        .contains("WAL"));
    assert!(!destination.exists());
    std::fs::remove_file(&wal).expect("fixture WAL");
    {
        let mut file = std::fs::OpenOptions::new()
            .write(true)
            .open(&source)
            .expect("fixture corruption");
        file.seek(SeekFrom::Start(PAGE_BYTES + 100)).expect("seek");
        file.write_all(&[0xFF]).expect("corrupt catalog");
    }
    assert!(scrub_paged_trees(&source).is_err());
    assert!(compact_paged(&source, &destination).is_err());
    assert!(!destination.join("source.rdb").exists());
}

#[test]
fn offline_recovery_refuses_real_committed_and_incomplete_wal_without_modifying_source() {
    let directory = tempfile::tempdir().unwrap();
    let source = directory.path().join("source.rdb");
    fixture(&source);
    let source_image = std::fs::read(&source).unwrap();
    for (name, path) in [
        ("unified", reddb_file::unified_wal_path(&source)),
        ("engine", reddb_file::engine_wal_path(&source)),
        ("legacy", reddb_file::pager_legacy_wal_path(&source)),
    ] {
        for committed in [false, true] {
            write_wal_tx(&path, 42, &[(1, vec![42; 32])], committed);
            let wal_image = std::fs::read(&path).unwrap();
            let output = directory.path().join(format!("{name}-{committed}"));
            assert!(scrub_paged(&source)
                .expect_err("pending WAL")
                .to_string()
                .contains("WAL"));
            assert!(salvage_paged_indexes(&source, &output)
                .expect_err("pending WAL")
                .to_string()
                .contains("WAL"));
            assert!(!output.exists());
            assert_eq!(std::fs::read(&path).unwrap(), wal_image);
            assert_eq!(std::fs::read(&source).unwrap(), source_image);
            std::fs::remove_file(&path).unwrap();
        }
    }
}

#[cfg(unix)]
#[test]
fn offline_tools_use_real_source_sidecars_for_symlink_paths() {
    let directory = tempfile::tempdir().unwrap();
    let source = directory.path().join("source.rdb");
    let alias = directory.path().join("alias.rdb");
    fixture(&source);
    std::os::unix::fs::symlink(&source, &alias).unwrap();
    let mut pending = reddb_file::encode_wal_file_header().to_vec();
    pending.extend_from_slice(b"uncheckpointed");
    std::fs::write(reddb_file::unified_wal_path(&source), pending).unwrap();
    let before = std::fs::read(&source).unwrap();
    assert!(scrub_paged_trees(&alias).is_err());
    assert!(scrub_paged(&alias).is_err());
    let destination = directory.path().join("recovered");
    assert!(salvage_paged_indexes(&alias, &destination).is_err());
    assert!(!destination.exists());
    assert_eq!(std::fs::read(&source).unwrap(), before);
}

#[test]
fn compact_real_runtime_preserves_resume_indexes_and_subsequent_writes() {
    let directory = tempfile::tempdir().expect("directory");
    let source = directory.path().join("source.rdb");
    seed_records_table(
        &source,
        &["CREATE INDEX record_value ON records (value) USING HASH"],
        80,
        &[
            "UPDATE records SET value = 'changed' WHERE id = 10",
            "DELETE FROM records WHERE id = 20",
        ],
    );
    let report = scrub_paged_trees(&source).expect("scrub real runtime trees");
    assert!(report.findings.is_empty(), "{:?}", report.findings);
    assert!(report.trees_verified >= 2, "collection and secondary index");
    let destination = directory.path().join("compacted");
    compact_paged(&source, &destination).expect("compact actual runtime");
    let options = resident_opts(destination.join("source.rdb"));
    for round in 0..2 {
        let runtime = RedDBRuntime::with_options(options.clone()).expect("reopen runtime");
        assert_eq!(
            query_col(&runtime, "SELECT COUNT(*) AS n FROM records", "n"),
            if round == 0 { "79" } else { "80" }
        );
        assert_eq!(
            query_one_col(
                &runtime,
                "SELECT id FROM records WHERE value = 'changed'",
                "id"
            ),
            "10"
        );
        if round == 0 {
            exec_all(
                &runtime,
                &["INSERT INTO records (id, value) VALUES (99, 'after')"],
            );
        }
        runtime
            .graceful_shutdown(false)
            .expect("post-compact shutdown");
    }
}

#[test]
fn salvage_rebuilds_corrupt_secondary_index_from_verified_rows() {
    let directory = tempfile::tempdir().expect("directory");
    let source = directory.path().join("source.rdb");
    seed_records_table(
        &source,
        &[
            "CREATE INDEX record_value ON records (value) USING HASH",
            "CREATE INDEX record_id ON records (id) USING HASH",
        ],
        80,
        &[
            "UPDATE records SET value = 'changed' WHERE id = 10",
            "DELETE FROM records WHERE id = 20",
        ],
    );
    let root = {
        let pager = open_ro_pager(&source);
        let healthy = scrub_paged(&source).expect("physical scrub");
        assert!(healthy.assets_verified);
        assert!(healthy.trees.findings.is_empty());
        let root = catalog_resume(&pager).collections["records"].secondary_indices["record_value"]
            .root_page;
        assert_ne!(root, 0);
        root
    };
    damage_page(&source, root);
    let damaged = std::fs::read(&source).unwrap();
    let scrub = scrub_paged(&source).expect("scrub damaged index");
    assert!(!scrub.assets_verified);
    assert_eq!(scrub.trees.findings.len(), 1);
    assert_eq!(std::fs::read(&source).unwrap(), damaged);

    let nested = source.with_file_name("source.rdb.ops").join("recovered");
    reddb_file::OperationalManifest::for_db_path(&source)
        .recover_or_bootstrap(&["records".into()])
        .expect("legacy operational manifest fixture");
    let error = salvage_paged_indexes(&source, &nested).expect_err("destination inside source");
    assert!(
        error.to_string().contains("destination is inside source"),
        "{error}"
    );
    assert!(!nested.exists());

    let destination = directory.path().join("recovered");
    let report = salvage_paged_indexes(&source, &destination).expect("recover index");
    assert_eq!(report.indexes.len(), 1);
    assert_eq!(report.indexes[0].collection, "records");
    assert_eq!(report.indexes[0].index, "record_value");
    let saved = std::fs::read_to_string(destination.join("salvage.json")).expect("loss report");
    for needle in [
        "record_value",
        "discarded_for_rebuild",
        "\"page_generation_freshness_verified\":false",
    ] {
        assert!(saved.contains(needle), "{needle}");
    }
    assert_eq!(std::fs::read(&source).unwrap(), damaged);

    let recovered = resident_opts(destination.join("source.rdb"));
    for round in 0..2 {
        let runtime = RedDBRuntime::with_options(recovered.clone()).expect("open recovered store");
        assert_eq!(
            query_col(&runtime, "SELECT COUNT(*) AS n FROM records", "n"),
            "79"
        );
        assert_eq!(
            query_one_col(
                &runtime,
                "SELECT id FROM records WHERE value = 'changed'",
                "id"
            ),
            "10"
        );
        assert_uses_index(&runtime, "SELECT id FROM records WHERE value = 'changed'");
        assert!(runtime
            .execute_query("SELECT id FROM records WHERE value = 'value-20'")
            .unwrap()
            .result
            .records
            .is_empty());
        runtime
            .graceful_shutdown(false)
            .expect("checkpoint recovered store");
        drop(runtime);
        if round == 0 {
            let pager = open_ro_pager(&destination.join("source.rdb"));
            let indices = &catalog_resume(&pager).collections["records"].secondary_indices;
            assert!(
                indices.contains_key("record_value"),
                "index should be rebuilt before publication"
            );
            assert!(indices.contains_key("record_id"));
        }
    }

    // A damaged operational manifest must not be copied as if it were verified.
    let manifest = source
        .with_file_name("source.rdb.ops")
        .join("manifest.json");
    let manifest_bytes = std::fs::read(&manifest).unwrap();
    let mut bad_manifest = manifest_bytes.clone();
    let checksum = bad_manifest
        .windows(b"checksum".len())
        .position(|part| part == b"checksum")
        .unwrap();
    let digit = (checksum + b"checksum".len()..bad_manifest.len())
        .find(|&i| bad_manifest[i].is_ascii_hexdigit())
        .unwrap();
    bad_manifest[digit] = if bad_manifest[digit] == b'0' {
        b'1'
    } else {
        b'0'
    };
    std::fs::write(&manifest, bad_manifest).unwrap();
    let rejected = directory.path().join("rejected-manifest");
    assert!(salvage_paged_indexes(&source, &rejected).is_err());
    assert!(!rejected.exists());
    std::fs::write(&manifest, manifest_bytes).unwrap();

    // A valid page paired with the wrong published digest is also unsafe.
    let mut physical = {
        let pager = open_disk_pager(&source);
        let mut physical = pager.physical_header().unwrap();
        assert_ne!(physical.manifest_page, 0);
        physical.manifest_checksum ^= 1;
        pager.update_physical_header(physical).unwrap();
        pager.sync().unwrap();
        physical
    };
    let rejected = directory.path().join("rejected-metadata");
    assert!(scrub_paged(&source).is_err());
    let err = salvage_paged_indexes(&source, &rejected).expect_err("metadata digest mismatch");
    assert!(err.to_string().contains("metadata"), "{err}");
    assert!(!rejected.exists());
    {
        let pager = open_disk_pager(&source);
        physical.manifest_checksum ^= 1;
        pager.update_physical_header(physical).unwrap();
        pager.sync().unwrap();
    }

    // An allocation with unknown ownership must not be silently discarded.
    {
        let pager = open_disk_pager(&source);
        let page = pager.allocate_page(PageType::Overflow).unwrap();
        pager.write_page(page.page_id(), page).unwrap();
        pager.sync().unwrap();
    }
    let unclassified = std::fs::read(&source).unwrap();
    let rejected = directory.path().join("rejected-unclassified");
    let err = salvage_paged_indexes(&source, &rejected).expect_err("unclassified page");
    assert!(err.to_string().contains("unclassified"), "{err}");
    assert!(!rejected.join("source.rdb").exists());
    assert_eq!(std::fs::read(&source).unwrap(), unclassified);

    // A second damaged authority must not be silently repaired or omitted
    // from a report that only describes index recovery.
    flip_byte_at(&source, 100, 1);
    let damaged_authority = std::fs::read(&source).unwrap();
    let rejected = directory.path().join("rejected-superblock");
    assert!(salvage_paged_indexes(&source, &rejected).is_err());
    assert!(!rejected.exists());
    assert_eq!(std::fs::read(&source).unwrap(), damaged_authority);
}

#[test]
fn salvage_rebuilds_valid_crc_indexes_only_with_intact_generation_authority() {
    let directory = tempfile::tempdir().expect("directory");
    let source = directory.path().join("source.rdb");
    seed_records_table(
        &source,
        &[
            "CREATE INDEX record_hash ON records (value) USING HASH",
            "CREATE INDEX record_tree ON records (id) USING BTREE",
        ],
        0,
        &[
            "INSERT INTO records (id, value) VALUES (1, 'value-1')",
            "INSERT INTO records (id, value) VALUES (2, 'value-2')",
            "INSERT INTO records (id, value) VALUES (3, 'value-3')",
        ],
    );
    let pager = open_ro_pager(&source);
    let catalog = pager.read_manifest_page().expect("catalog");
    let resume = catalog_resume(&pager);
    let proofs =
        reddb_file::native_store::decode_native_paged_catalog_tree_proofs(catalog.content())
            .expect("proofs")
            .expect("sealed catalog");
    let healthy = std::fs::read(&source).expect("healthy source");
    for index in ["record_hash", "record_tree"] {
        let root = resume.collections["records"].secondary_indices[index].root_page;
        let mut damaged_page = pager.read_page(root).expect("index image");
        assert_eq!(
            damaged_page.page_type().expect("index type"),
            PageType::BTreeLeaf
        );
        damaged_page.set_cell_count(0);
        damaged_page.update_checksum();
        damaged_page
            .verify_checksum()
            .expect("fault has a valid CRC");
        let mut damaged = healthy.clone();
        let offset = root as usize * PAGE_BYTES as usize;
        damaged[offset..offset + PAGE_BYTES as usize].copy_from_slice(damaged_page.as_bytes());
        let input = directory.path().join(format!("{index}.rdb"));
        std::fs::write(&input, &damaged).expect("stale valid-CRC index");
        let scrub = scrub_paged(&input).expect("detect wrong index generation");
        assert_eq!(scrub.trees.findings.len(), 1);
        let output = directory.path().join(format!("{index}-recovered"));
        let report = salvage_paged_indexes(&input, &output).expect("rebuild from verified rows");
        assert_eq!(report.indexes.len(), 1);
        assert_eq!(report.indexes[0].index, index);
        assert_eq!(std::fs::read(&input).expect("preserved source"), damaged);

        let options = resident_opts(output.join(format!("{index}.rdb")));
        for _ in 0..2 {
            let runtime =
                RedDBRuntime::with_options(options.clone()).expect("cold recovered runtime");
            for id in 1..=3 {
                assert_eq!(
                    query_one_col(
                        &runtime,
                        &format!("SELECT id FROM records WHERE value = 'value-{id}'"),
                        "id"
                    ),
                    id.to_string()
                );
                let result = runtime
                    .execute_query(&format!("SELECT value FROM records WHERE id = {id}"))
                    .expect("B-tree lookup");
                assert_eq!(result.result.records.len(), 1);
                assert_eq!(
                    result.result.records[0].get("value"),
                    Some(&Value::text(format!("value-{id}")))
                );
            }
            runtime
                .graceful_shutdown(false)
                .expect("checkpoint rebuilt indexes");
        }

        // Corrupting the independent map cannot turn it into permission to
        // discard unknown pages, even when both page CRCs remain valid.
        let proof_root = proofs[&root].reference.page_id;
        let mut proof_page = pager.read_page(proof_root).expect("proof node");
        proof_page.as_bytes_mut()[100] ^= 1;
        proof_page.update_checksum();
        let offset = proof_root as usize * PAGE_BYTES as usize;
        damaged[offset..offset + PAGE_BYTES as usize].copy_from_slice(proof_page.as_bytes());
        let input = directory.path().join(format!("{index}-unproven.rdb"));
        std::fs::write(&input, &damaged).expect("damaged proof source");
        let output = directory.path().join(format!("{index}-rejected"));
        assert!(salvage_paged_indexes(&input, &output).is_err());
        assert!(!output.join(format!("{index}-unproven.rdb")).exists());
        assert_eq!(
            std::fs::read(&input).expect("preserved unproven source"),
            damaged
        );
    }
}

#[test]
fn salvage_rebuilds_a_multi_page_secondary_index_after_leaf_damage() {
    let directory = tempfile::tempdir().unwrap();
    let source = directory.path().join("source.rdb");
    {
        let runtime = open_resident(&source);
        exec_all(
            &runtime,
            &[
                "CREATE TABLE records (id INT, value TEXT)",
                "CREATE INDEX record_value ON records (value) USING HASH",
            ],
        );
        for start in (0..1500).step_by(300) {
            let tuples = (start..start + 300)
                .map(|id| format!("({id}, 'value-{id:04}')"))
                .collect::<Vec<_>>()
                .join(",");
            exec_all(
                &runtime,
                &[&format!("INSERT INTO records (id, value) VALUES {tuples}")],
            );
        }
        runtime.graceful_shutdown(false).unwrap();
    }
    let leaf = {
        let pager = Arc::new(open_ro_pager(&source));
        let root = catalog_resume(&pager).collections["records"].secondary_indices["record_value"]
            .root_page;
        assert_eq!(
            pager.read_page(root).unwrap().page_type().unwrap(),
            PageType::BTreeInterior
        );
        let tree = BTree::with_root(Arc::clone(&pager), root);
        let leaves = structural_leaves(&pager, &tree);
        assert!(leaves.len() > 1);
        leaves[leaves.len() / 2]
    };
    damage_page(&source, leaf);
    let before = std::fs::read(&source).unwrap();
    let output = directory.path().join("recovered");
    let report = salvage_paged_indexes(&source, &output).expect("recover multi-page index");
    assert_eq!(report.indexes.len(), 1);
    assert_eq!(std::fs::read(&source).unwrap(), before);
    let runtime = open_resident(output.join("source.rdb"));
    assert_eq!(
        query_col(&runtime, "SELECT COUNT(*) AS n FROM records", "n"),
        "1500"
    );
    assert_eq!(
        query_one_col(
            &runtime,
            "SELECT id FROM records WHERE value = 'value-0777'",
            "id"
        ),
        "777"
    );
    runtime.graceful_shutdown(false).unwrap();
}

#[test]
fn compact_child_process() {
    let Some(source) = std::env::var_os("REDDB_COMPACTION_TEST_SOURCE") else {
        return;
    };
    let destination = std::env::var_os("REDDB_COMPACTION_TEST_DESTINATION").expect("destination");
    compact_paged(Path::new(&source), Path::new(&destination)).expect("child compaction");
}

#[test]
fn compact_process_loss_preserves_original_and_does_not_publish_partial_file() {
    let directory = tempfile::tempdir().expect("directory");
    let source = directory.path().join("source.rdb");
    fixture(&source);
    let before = std::fs::read(&source).expect("source bytes");
    let destination = directory.path().join("interrupted");
    let mut child = std::process::Command::new(std::env::current_exe().expect("test executable"))
        .args(["--exact", "compact_child_process", "--nocapture"])
        .env("REDDB_COMPACTION_TEST_SOURCE", &source)
        .env("REDDB_COMPACTION_TEST_DESTINATION", &destination)
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
        .expect("child");
    let started = std::time::Instant::now();
    loop {
        if std::fs::metadata(destination.join(".compacting.rdb"))
            .is_ok_and(|metadata| metadata.len() > 1280 * 1024)
        {
            break;
        }
        assert!(
            child.try_wait().expect("status").is_none(),
            "child exited before crash injection"
        );
        if started.elapsed() > std::time::Duration::from_secs(30) {
            child.kill().expect("timeout kill");
            child.wait().expect("reap");
            panic!("child did not reach rewrite");
        }
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
    child.kill().expect("forced process loss");
    child.wait().expect("reap killed child");
    assert!(
        !destination.join("source.rdb").exists(),
        "incomplete database must not be published"
    );
    assert_eq!(std::fs::read(&source).expect("source after crash"), before);
    compact_paged(&source, &directory.path().join("retry")).expect("retry after process loss");
}

#[test]
fn compact_preserves_overflow_catalog_and_empty_collections() {
    let directory = tempfile::tempdir().expect("directory");
    let source = directory.path().join("source.rdb");
    {
        let store = UnifiedStore::open(&source).expect("store");
        for id in 0..700 {
            store
                .create_collection(format!(
                    "collection_{id:04}_with_long_names_for_catalog_overflow"
                ))
                .expect("collection");
        }
        store.persist().expect("catalog checkpoint");
    }
    let destination = directory.path().join("compacted");
    compact_paged(&source, &destination).expect("compact overflow catalog");
    let store = UnifiedStore::open(destination.join("source.rdb")).expect("reopen catalog");
    assert_eq!(store.list_collections().len(), 700);
    store.persist().expect("checkpoint after relocation");
}

#[test]
fn compact_rejects_unknown_catalog_extension_and_preserves_bytes() {
    let directory = tempfile::tempdir().expect("directory");
    let source = directory.path().join("source.rdb");
    fixture(&source);
    {
        let pager = Pager::open_default(&source).expect("pager");
        let mut page = pager.read_manifest_page().expect("catalog");
        page.content_mut()[28..32].copy_from_slice(b"FUTR");
        pager.write_page(1, page).expect("future catalog extension");
        pager.sync().expect("sync");
    }
    let before = std::fs::read(&source).expect("source");
    let destination = directory.path().join("compacted");
    assert!(compact_paged(&source, &destination)
        .expect_err("unsupported extension")
        .to_string()
        .contains("unknown catalog extension"));
    assert_eq!(std::fs::read(&source).expect("preserved source"), before);
    assert!(!destination.exists());
}

#[test]
fn compact_repeat_has_stable_size() {
    let directory = tempfile::tempdir().expect("directory");
    let source = directory.path().join("source.rdb");
    fixture(&source);
    let first = directory.path().join("first");
    let report = compact_paged(&source, &first).expect("first compaction");
    let second = directory.path().join("second");
    let repeated = compact_paged(&first.join("source.rdb"), &second).expect("repeated compaction");
    assert_eq!(report.destination_bytes, repeated.destination_bytes);
    assert_eq!(report.records, repeated.records);
    // st_blocks includes filesystem extent metadata: the same dense file can
    // occupy different block counts on a fragmented filesystem. Require exact
    // database size/record stability above, and actual space reclamation here.
    for compacted in [&report, &repeated] {
        if let (Some(original), Some(allocated)) = (
            report.source_allocated_bytes,
            compacted.destination_allocated_bytes,
        ) {
            assert!(
                allocated < original,
                "compaction must reclaim abandoned pages"
            );
        }
    }
    eprintln!("compaction size evidence: {}", report.machine_json());
}

#[test]
fn compact_preserves_empty_support_scaffolding_but_refuses_hidden_wal() {
    let directory = tempfile::tempdir().expect("directory");
    let source = directory.path().join("source.rdb");
    fixture(&source);
    let support = reddb_file::support_dir_for(&source);
    std::fs::create_dir_all(support.join("indexes")).expect("index scaffold");
    std::fs::create_dir_all(support.join("snapshots")).expect("snapshot scaffold");
    let destination = directory.path().join("compacted");
    compact_paged(&source, &destination).expect("empty support scaffold");
    let copied = reddb_file::support_dir_for(&destination.join("source.rdb"));
    assert!(copied.join("indexes").is_dir());
    assert!(copied.join("snapshots").is_dir());
    std::fs::create_dir_all(support.join("wal")).expect("tiered WAL directory");
    std::fs::write(
        reddb_file::unified_wal_path_in(&support, &source),
        b"uncheckpointed",
    )
    .expect("hidden WAL");
    let rejected = directory.path().join("rejected");
    assert!(compact_paged(&source, &rejected)
        .expect_err("non-empty support layout")
        .to_string()
        .contains("non-empty support layout"));
    assert!(!rejected.exists());
}

#[test]
fn compact_retires_legacy_turbo_snapshot_and_cold_opens_vectors() {
    let directory = tempfile::tempdir().expect("directory");
    let source = directory.path().join("source.rdb");
    let snapshot = reddb_file::support_dir_for(&source).join("snapshots/embeddings.tv");
    let legacy_vectors = {
        let runtime = open_resident(&source);
        exec_all(
            &runtime,
            &["CREATE COLLECTION embeddings KIND vector.turbo DIM 2 METRIC cosine"],
        );
        let old = runtime
            .db()
            .vector("embeddings")
            .dense(vec![1.0, 0.0])
            .content("old")
            .save()
            .expect("old vector");
        runtime
            .db()
            .vector("embeddings")
            .dense(vec![0.0, 1.0])
            .content("new")
            .save()
            .expect("new vector");
        runtime.checkpoint().expect("checkpoint");
        let v = vec![(old.raw(), vec![1.0, 0.0])];
        runtime.graceful_shutdown(false).expect("shutdown");
        v
    };
    assert_eq!(legacy_vectors.len(), 1, "exercise a stale derived cache");
    std::fs::create_dir_all(snapshot.parent().expect("snapshot directory"))
        .expect("legacy support layout");
    reddb_file::write_turboquant_snapshot(&snapshot, 2, 0x7155_8807_FED4_2913, 0, &legacy_vectors)
        .expect("valid legacy turbo snapshot");
    let source_before = std::fs::read(&source).expect("source bytes");
    let snapshot_before = std::fs::read(&snapshot).expect("snapshot bytes");

    let destination = directory.path().join("compacted");
    compact_paged(&source, &destination).expect("compact with derived turbo snapshot");
    assert_eq!(
        std::fs::read(&source).expect("source retained"),
        source_before
    );
    assert_eq!(
        std::fs::read(&snapshot).expect("snapshot retained"),
        snapshot_before
    );
    let compacted = destination.join("source.rdb");
    assert!(
        !reddb_file::support_dir_for(&compacted)
            .join("snapshots/embeddings.tv")
            .exists(),
        "the compacted generation must rebuild instead of retaining a stale cache"
    );
    for _ in 0..2 {
        let runtime = open_resident(&compacted);
        let result = runtime
            .execute_query("VECTOR SEARCH embeddings SIMILAR TO [0, 1] MODE APPROXIMATE LIMIT 1")
            .expect("rebuild turbo index from compacted entities");
        assert!(
            matches!(result.result.records[0].get("content"), Some(Value::Text(content)) if content.as_ref() == "new"),
            "a stale one-vector cache must not hide the newer persisted vector"
        );
        runtime.graceful_shutdown(false).expect("cold shutdown");
    }
}

#[cfg(unix)]
#[test]
fn compact_snapshot_support_rejects_non_snapshot_symlink_and_special_files() {
    use std::os::unix::net::UnixListener;

    for kind in [
        "non-snapshot",
        "misplaced-snapshot",
        "nested-snapshot",
        "symlink",
        "special",
    ] {
        let directory = tempfile::tempdir().expect("directory");
        let source = directory.path().join("source.rdb");
        fixture(&source);
        let support = reddb_file::support_dir_for(&source);
        let snapshots = support.join("snapshots");
        std::fs::create_dir_all(&snapshots).expect("snapshot directory");
        let path = match kind {
            "non-snapshot" => snapshots.join("rogue.bin"),
            "misplaced-snapshot" => support.join("misplaced.tv"),
            "nested-snapshot" => snapshots.join("nested/hidden.tv"),
            "symlink" => snapshots.join("linked.tv"),
            "special" => snapshots.join("socket.tv"),
            _ => unreachable!("fixed fixture kind"),
        };
        std::fs::create_dir_all(path.parent().expect("support entry parent"))
            .expect("support entry parent");
        let _socket = match kind {
            "non-snapshot" | "misplaced-snapshot" | "nested-snapshot" => {
                std::fs::write(&path, b"not a turbo snapshot").expect("unsupported file");
                None
            }
            "symlink" => {
                std::os::unix::fs::symlink(&source, &path).expect("snapshot symlink");
                None
            }
            "special" => Some(UnixListener::bind(&path).expect("snapshot socket")),
            _ => unreachable!("fixed fixture kind"),
        };
        let source_before = std::fs::read(&source).expect("source bytes");
        let destination = directory.path().join("rejected");
        let error = compact_paged(&source, &destination).expect_err("unsupported support entry");
        assert!(
            error
                .to_string()
                .contains("non-empty support layout requires separate compaction qualification"),
            "{kind}: {error}"
        );
        assert_eq!(
            std::fs::read(&source).expect("source retained"),
            source_before
        );
        assert!(!destination.join("source.rdb").exists());
    }
}

fn structural_leaves(pager: &Arc<Pager>, tree: &BTree) -> Vec<u32> {
    tree.retired_pages()
        .expect("structural inventory")
        .into_iter()
        .rev()
        .filter(|id| {
            pager
                .read_page(*id)
                .expect("page")
                .page_type()
                .expect("type")
                == PageType::BTreeLeaf
        })
        .collect()
}

fn assert_leaf_links(pager: &Arc<Pager>, tree: &BTree) {
    let leaves = structural_leaves(pager, tree);
    assert!(leaves.len() > 3, "exercise non-rightmost splits");
    for (index, id) in leaves.iter().enumerate() {
        let page = pager.read_page(*id).expect("leaf");
        let previous = u32::from_le_bytes(page.content()[..4].try_into().expect("previous"));
        let next = u32::from_le_bytes(page.content()[4..8].try_into().expect("next"));
        assert_eq!(
            previous,
            index.checked_sub(1).map_or(0, |i| leaves[i]),
            "previous link at {id}"
        );
        assert_eq!(
            next,
            leaves.get(index + 1).copied().unwrap_or(0),
            "next link at {id}"
        );
    }
}

#[test]
fn non_rightmost_splits_preserve_bidirectional_links_after_reopen() {
    let directory = tempfile::tempdir().expect("directory");
    let source = directory.path().join("source.rdb");
    let pager = Arc::new(Pager::open_default(&source).expect("pager"));
    let tree = BTree::new(Arc::clone(&pager));
    for id in (0u64..256).rev() {
        tree.insert(
            &id.to_be_bytes(),
            &vec![u8::try_from(id).expect("fixture byte"); 800],
        )
        .expect("descending insert");
    }
    assert_leaf_links(&pager, &tree);
    for id in (0u64..256).step_by(3) {
        tree.delete(&id.to_be_bytes())
            .expect("delete and rebalance");
    }
    assert_leaf_links(&pager, &tree);
    let root = tree.root_page_id();
    pager.sync().expect("sync");
    drop(tree);
    drop(pager);
    let pager = Arc::new(Pager::open_default(&source).expect("reopen"));
    let tree = BTree::with_root(Arc::clone(&pager), root);
    assert_leaf_links(&pager, &tree);
    for id in 0u64..256 {
        assert_eq!(
            tree.get(&id.to_be_bytes()).expect("lookup"),
            (!id.is_multiple_of(3)).then(|| vec![u8::try_from(id).expect("fixture byte"); 800])
        );
    }
}

#[test]
fn compact_repairs_historical_backlinks_but_refuses_forward_omissions() {
    for forward in [false, true] {
        let directory = tempfile::tempdir().expect("directory");
        let source = directory.path().join("source.rdb");
        fixture(&source);
        {
            let pager = Arc::new(Pager::open_default(&source).expect("pager"));
            let tree = BTree::with_root(Arc::clone(&pager), first_root(&pager));
            let leaves = structural_leaves(&pager, &tree);
            assert!(leaves.len() > 3);
            // Historical split: A -> B -> C is intact, but C still points to A.
            // A forward skip must instead fail, even if the leaf checksums pass.
            let (id, offset, link) = if forward {
                (leaves[0], 4, leaves[2])
            } else {
                (leaves[2], 0, leaves[0])
            };
            let mut page = pager.read_page(id).expect("leaf");
            page.content_mut()[offset..offset + 4].copy_from_slice(&link.to_le_bytes());
            pager.write_page(id, page).expect("historical link");
            pager.sync().expect("sync");
        }
        let before = std::fs::read(&source).expect("source bytes");
        let destination = directory.path().join("compacted");
        if forward {
            let error = compact_paged(&source, &destination).expect_err("forward omission");
            assert!(error.to_string().contains("leaf chain"));
            assert!(!destination.join("source.rdb").exists());
        } else {
            let report = compact_paged(&source, &destination)
                .expect("repair independently verified backlink");
            assert_eq!(report.records, 1000);
            assert!(report
                .machine_json()
                .contains("\"repaired_leaf_backlinks\":1"));
            let pager =
                Arc::new(Pager::open_default(destination.join("source.rdb")).expect("reopen"));
            let tree = BTree::with_root(Arc::clone(&pager), first_root(&pager));
            assert_leaf_links(&pager, &tree);
            for id in 0u64..1000 {
                assert_eq!(
                    tree.get(&id.to_be_bytes()).expect("lookup"),
                    Some(payload(id))
                );
            }
        }
        assert_eq!(std::fs::read(&source).expect("unchanged source"), before);
    }
}

#[test]
fn compact_relocates_internal_vector_metadata_without_sidecars() {
    let directory = tempfile::tempdir().expect("fixture");
    let source = directory.path().join("vectors.rdb");
    let options = |path: &Path| {
        RedDBOptions::persistent(path)
            .with_storage_profile(StorageDeployPreset::Serverless.selection())
            .expect("native profile")
            .with_memory_budget(BUDGET_64M)
            .with_bounded_disk_residency(false)
    };
    {
        let runtime = RedDBRuntime::with_options(options(&source)).expect("runtime");
        exec_all(
            &runtime,
            &[
                "CREATE VECTOR embeddings DIM 2 METRIC cosine",
                "INSERT INTO embeddings VECTOR (embedding, content) VALUES ([1, 0], 'kept')",
                "VECTOR SEARCH embeddings SIMILAR TO [1,0] LIMIT 1",
            ],
        );
        runtime.checkpoint().expect("checkpoint");
        runtime
            .db()
            .rebuild_index_registry(Some("embeddings"))
            .expect("publish artifact references");
        let metadata = runtime.db().physical_metadata().expect("internal metadata");
        assert!(
            metadata
                .indexes
                .iter()
                .any(|index| index.artifact_root_page.is_some()),
            "fixture must exercise native artifact addresses"
        );
        runtime.graceful_shutdown(false).expect("shutdown");
    }
    assert!(!reddb_file::physical_metadata_binary_path(&source).exists());
    let before = std::fs::read(&source).expect("source bytes");
    let destination = directory.path().join("compacted-vectors");
    compact_paged(&source, &destination).expect("relocate internal metadata");
    assert_eq!(std::fs::read(&source).expect("source bytes"), before);
    let compacted = destination.join("vectors.rdb");
    assert!(!reddb_file::physical_metadata_binary_path(&compacted).exists());
    for _ in 0..2 {
        let runtime = RedDBRuntime::with_options(options(&compacted)).expect("cold boot");
        let result = runtime
            .execute_query("VECTOR SEARCH embeddings SIMILAR TO [1,0] LIMIT 1")
            .expect("native index after relocation");
        assert_eq!(result.result.records.len(), 1);
        assert_eq!(
            result.result.records[0].get("content"),
            Some(&Value::text("kept"))
        );
        runtime
            .graceful_shutdown(false)
            .expect("checkpoint relocated metadata");
    }
}
