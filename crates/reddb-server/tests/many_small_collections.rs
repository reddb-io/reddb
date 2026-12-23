//! Older versions stored prebuilt search data and listed it in one page. Another
//! page holds the roots of the collections. More collections than they hold must
//! not stop the store.
use reddb_server::api::DurabilityMode;
use reddb_server::physical::ArtifactState;
use reddb_server::storage::compact::scrub_paged;
use reddb_server::storage::engine::{Page, PageType, HEADER_SIZE};
use reddb_server::storage::{UnifiedStore, UnifiedStoreConfig};
use reddb_server::{RedDBOptions, RedDBRuntime, StorageDeployPreset};
use reddb_types::Value;
use std::path::Path;
use std::process::{Child, Command};
use std::time::{Duration, Instant};

const CHILD_PATH: &str = "REDDB_TEST_MANY_SMALL_COLLECTIONS";
/// The page lists the descriptors of fewer than 79 of them.
const VECTOR_COLLECTIONS: usize = 80;

/// The numbers have no leading zeros, so a new name moves the end of the page to
/// another part of a descriptor. A cut inside a name made the list unreadable.
fn vectors(number: usize) -> String {
    format!("vectors_{number}_{}", "x".repeat(67))
}

/// Here the page always ends inside the numbers of the same descriptor. The list
/// was cut as well, but nothing reported it.
fn vectors_of_one_length(number: usize) -> String {
    format!("vectors_{number:03}_{}", "x".repeat(62))
}

fn open(path: &Path) -> RedDBRuntime {
    RedDBRuntime::with_options(
        // The rows stay in memory: older versions stored search data only for those.
        RedDBOptions::persistent(path)
            .with_storage_profile(StorageDeployPreset::Serverless.selection())
            .expect("paged profile")
            .with_durability_mode(DurabilityMode::Strict),
    )
    .expect("open")
}

fn run(runtime: &RedDBRuntime, sql: &str) {
    runtime
        .execute_query(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
}

fn add_vectors(runtime: &RedDBRuntime, name: fn(usize) -> String, number: usize) {
    let name = name(number);
    run(
        runtime,
        &format!("CREATE VECTOR {name} DIM 2 METRIC cosine"),
    );
    run(
        runtime,
        &format!("INSERT INTO {name} VECTOR (dense, content) VALUES ([1.0, 0.0], 'near {number}')"),
    );
    run(
        runtime,
        &format!("INSERT INTO {name} VECTOR (dense, content) VALUES ([0.0, 1.0], 'far {number}')"),
    );
}

fn verify_vectors(runtime: &RedDBRuntime, name: fn(usize) -> String, count: usize) {
    for number in 0..count {
        let name = name(number);
        let found = runtime
            .execute_query(&format!("VECTOR SEARCH {name} SIMILAR TO [1,0] LIMIT 2"))
            .unwrap_or_else(|error| panic!("search {name}: {error}"))
            .result
            .records;
        assert_eq!(found.len(), 2, "{name}");
        assert_eq!(
            found[0].get("content"),
            Some(&Value::text(format!("near {number}"))),
            "{name}"
        );
    }
}

fn verify_healthy(runtime: &RedDBRuntime) {
    let health = runtime.db().health();
    assert!(health.issues.is_empty(), "{:?}", health.issues);
}

/// Every vector index is ready and points to no stored data.
fn verify_index_list(runtime: &RedDBRuntime, count: usize) {
    let indexes: Vec<_> = runtime
        .indexes()
        .into_iter()
        .filter(|index| index.kind == reddb_server::index::IndexKind::VectorHnsw)
        .collect();
    assert_eq!(indexes.len(), count);
    for index in indexes {
        assert_eq!(
            (index.artifact_kind, index.artifact_root_page),
            (None, None)
        );
        let state = ArtifactState::from_build_state(&index.build_state, index.enabled);
        assert_eq!(state, ArtifactState::Ready, "{}", index.name);
    }
}

/// Stores search data and its list, as older versions did. `entries` is the
/// length of the list. Returns the first page of each stored part.
fn store_search_data(path: &Path, collections: usize, entries: usize) -> Vec<u32> {
    let store = UnifiedStore::open_with_config(path, UnifiedStoreConfig::default())
        .expect("open the store alone");
    let mut header = store.physical_file_header().expect("header");
    let data: Vec<_> = (0..collections)
        .flat_map(|number| {
            ["hnsw", "ivf"].map(|kind| (vectors(number), kind.to_string(), vec![7u8; 40_000]))
        })
        .collect();
    let (page_id, _, real) = store
        .write_native_vector_artifact_store(&data, Some(header.vector_artifact_page))
        .expect("search data");
    assert!(real.iter().all(|entry| entry.page_count > 1));
    let many: Vec<_> = (0..entries)
        .map(|number| real[number % real.len()].clone())
        .collect();
    let data = reddb_file::encode_native_vector_artifact_store_page(&many);
    let mut page = Page::new(PageType::NativeMeta, page_id);
    let room = (page.as_bytes().len() - HEADER_SIZE).min(data.len());
    page.as_bytes_mut()[HEADER_SIZE..HEADER_SIZE + room].copy_from_slice(&data[..room]);
    store
        .pager()
        .expect("pager")
        .write_page(page_id, page)
        .expect("list");
    header.vector_artifact_page = page_id;
    header.vector_artifact_checksum = reddb_file::native_store_page_checksum(&data);
    store.update_physical_file_header(header).expect("header");
    store.persist().expect("persist");
    real.iter().map(|entry| entry.root_page).collect()
}

fn close_and_scrub(runtime: RedDBRuntime, path: &Path) {
    // The last checkpoint of a shutdown keeps vector inserts in the log, which the
    // scrub refuses. An ordinary checkpoint first writes them elsewhere.
    runtime.checkpoint().expect("checkpoint");
    let report = runtime.graceful_shutdown(false).expect("shutdown");
    assert!(report.final_checkpoint, "the last checkpoint did not run");
    drop(runtime);
    let scrub = scrub_paged(path).expect("scrub");
    assert!(
        scrub.trees.findings.is_empty(),
        "{:?}",
        scrub.trees.findings
    );
    assert!(scrub.assets_verified);
}

struct Killed(Child);

impl Drop for Killed {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[test]
fn more_vector_collections_than_one_page_lists_survive_a_kill_and_a_stop() {
    survive_a_kill_and_a_stop(
        "more_vector_collections_than_one_page_lists_survive_a_kill_and_a_stop",
        vectors,
    );
}

#[test]
fn more_vector_collections_with_names_of_one_length_survive_a_kill_and_a_stop() {
    survive_a_kill_and_a_stop(
        "more_vector_collections_with_names_of_one_length_survive_a_kill_and_a_stop",
        vectors_of_one_length,
    );
}

fn survive_a_kill_and_a_stop(test: &str, name: fn(usize) -> String) {
    if let Some(path) = std::env::var_os(CHILD_PATH) {
        let path = Path::new(&path);
        let runtime = open(path);
        for number in 0..VECTOR_COLLECTIONS {
            add_vectors(&runtime, name, number);
        }
        runtime.checkpoint().expect("checkpoint");
        verify_healthy(&runtime);
        add_vectors(&runtime, name, VECTOR_COLLECTIONS);
        std::fs::write(path.with_extension("ready"), "").expect("ready");
        std::thread::sleep(Duration::from_secs(600));
        return;
    }
    let directory = tempfile::tempdir().expect("directory");
    let path = directory.path().join("data.rdb");
    let mut child = Killed(
        Command::new(std::env::current_exe().expect("test executable"))
            .args(["--exact", test, "--nocapture"])
            .env(CHILD_PATH, &path)
            .spawn()
            .expect("spawn"),
    );
    let deadline = Instant::now() + Duration::from_secs(300);
    while !path.with_extension("ready").exists() {
        assert!(
            child.0.try_wait().expect("child status").is_none(),
            "the child stopped early"
        );
        assert!(Instant::now() < deadline, "the child timed out");
        std::thread::sleep(Duration::from_millis(20));
    }
    drop(child);

    let runtime = open(&path);
    verify_vectors(&runtime, name, VECTOR_COLLECTIONS + 1);
    let store = runtime.db().store();
    let header = store.physical_file_header().expect("header");
    let listed = store
        .read_native_vector_artifact_store(header.vector_artifact_page)
        .expect("readable list");
    assert!(listed.is_empty());
    run(
        &runtime,
        &format!("DROP VECTOR {}", name(VECTOR_COLLECTIONS)),
    );
    add_vectors(&runtime, name, VECTOR_COLLECTIONS);
    drop(store);
    close_and_scrub(runtime, &path);

    let runtime = open(&path);
    verify_healthy(&runtime);
    verify_vectors(&runtime, name, VECTOR_COLLECTIONS + 1);
}

#[test]
fn search_data_of_an_older_version_is_given_back() {
    let directory = tempfile::tempdir().expect("directory");
    for entries in [6, 400] {
        let path = directory.path().join(format!("data-{entries}.rdb"));
        let runtime = open(&path);
        for number in 0..3 {
            add_vectors(&runtime, vectors, number);
        }
        close_and_scrub(runtime, &path);
        // v1.62.24 cut a list of 400 entries at the end of its page.
        let old_pages = store_search_data(&path, 3, entries);

        let runtime = open(&path);
        verify_index_list(&runtime, 3);
        verify_vectors(&runtime, vectors, 3);
        add_vectors(&runtime, vectors, 3);
        runtime.checkpoint().expect("checkpoint");
        verify_healthy(&runtime);
        verify_index_list(&runtime, 4);
        let store = runtime.db().store();
        let header = store.physical_file_header().expect("header");
        let listed = store
            .read_native_vector_artifact_store(header.vector_artifact_page)
            .expect("readable list");
        assert!(listed.is_empty());
        // A readable list proves which pages it owns. A cut one doesn't.
        let (pending, released) = store
            .pager()
            .expect("pager")
            .deferred_reclamation_pages()
            .expect("reclamation");
        for page in old_pages {
            // A page that was given back can have new data already.
            let image = store.pager().expect("pager").read_page(page);
            let used_again = !image.is_ok_and(|image| {
                reddb_file::decode_native_blob_page(image.content())
                    .is_ok_and(|(_, data)| data.starts_with(&[7; 64]))
            });
            let given_back = pending.contains(&page) || released.contains(&page) || used_again;
            assert_eq!(given_back, entries == 6, "page {page} of {entries} entries");
        }
        drop(store);
        close_and_scrub(runtime, &path);
        let runtime = open(&path);
        verify_vectors(&runtime, vectors, 4);
        verify_healthy(&runtime);
    }
}

#[test]
fn more_tables_than_one_page_has_roots_for_stay_healthy() {
    let directory = tempfile::tempdir().expect("directory");
    let path = directory.path().join("data.rdb");
    let table = |number: usize| format!("table_{number:03}_{}", "x".repeat(150));
    let runtime = open(&path);
    for number in 0..120 {
        run(
            &runtime,
            &format!("CREATE TABLE {} (id INT)", table(number)),
        );
    }
    run(
        &runtime,
        &format!("INSERT INTO {} (id) VALUES (7)", table(119)),
    );
    runtime.checkpoint().expect("checkpoint");
    verify_healthy(&runtime);
    close_and_scrub(runtime, &path);
    let runtime = open(&path);
    verify_healthy(&runtime);
    let rows = runtime
        .execute_query(&format!("SELECT id FROM {}", table(119)))
        .expect("select")
        .result
        .records;
    assert_eq!(rows.len(), 1);
}
