//! The stored catalog, decoded once.
//!
//! Every change of a definition reads the whole catalog and writes it again.
//! With many tables nearly all of that work was decoding and encoding what had
//! not changed.
//!
//! The store stays the only source: whoever asks has read the text there, and
//! the copy is used only if it belongs to the same text. So a definition that
//! was just written, taken back or replaced by a replica can't be missed.
use std::collections::HashMap;
use std::io;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use parking_lot::Mutex;

use super::metadata_file::{decode_collection_contract, encode_collection_contract};
use super::{CollectionContract, PhysicalMetadataFile};

#[derive(Default)]
pub(crate) struct CatalogCopy {
    /// The catalog that was read or written last.
    last: Mutex<Option<Arc<Decoded>>>,
    bytes: AtomicU64,
    #[cfg(test)]
    pub(crate) contracts_encoded: AtomicU64,
    #[cfg(test)]
    pub(crate) contracts_decoded: AtomicU64,
}

/// The text of a catalog and what it says.
struct Decoded {
    text: String,
    metadata: PhysicalMetadataFile,
    /// The text of each definition, in the order of
    /// `metadata.collection_contracts`. An empty one must not be used again.
    contracts: Vec<String>,
}

/// A catalog in the form that is stored.
pub(crate) struct EncodedCatalog {
    pub(crate) text: String,
    contracts: Vec<String>,
    /// Which of `contracts` are not the last ones.
    changed: Vec<usize>,
}

impl Decoded {
    fn new(text: String, metadata: PhysicalMetadataFile, mut contracts: Vec<String>) -> Self {
        // A document of an old version can hold definitions that are left out,
        // or names that this version changes. Those are encoded anew.
        if metadata.collection_contracts.len() != contracts.len() {
            contracts = Vec::new();
        }
        for (text, contract) in contracts.iter_mut().zip(&metadata.collection_contracts) {
            if !names(text, &contract.name) {
                *text = String::new();
            }
        }
        Self {
            text,
            metadata,
            contracts,
        }
    }

    fn contracts(&self) -> impl Iterator<Item = (&CollectionContract, &str)> {
        self.metadata
            .collection_contracts
            .iter()
            .zip(self.contracts.iter().map(String::as_str))
            .filter(|(_, text)| !text.is_empty())
    }

    /// The decoded form takes about twice the space of the text.
    fn bytes(&self) -> usize {
        3 * self.text.len()
            + self
                .contracts
                .iter()
                .map(|text| text.len() + std::mem::size_of::<String>())
                .sum::<usize>()
    }
}

impl CatalogCopy {
    fn last(&self) -> Option<Arc<Decoded>> {
        self.last.lock().clone()
    }

    fn keep(&self, decoded: Decoded) {
        self.bytes.store(decoded.bytes() as u64, Ordering::Release);
        *self.last.lock() = Some(Arc::new(decoded));
    }

    /// Encodes only the definitions that differ from the last ones.
    pub(crate) fn encode(&self, metadata: &PhysicalMetadataFile) -> io::Result<EncodedCatalog> {
        let last = self.last();
        let known: HashMap<&str, (&CollectionContract, &str)> = last
            .iter()
            .flat_map(|last| last.contracts())
            .map(|(contract, text)| (contract.name.as_str(), (contract, text)))
            .collect();
        let mut changed = Vec::new();
        let contracts = metadata
            .collection_contracts
            .iter()
            .enumerate()
            .map(
                |(place, contract)| match known.get(contract.name.as_str()) {
                    Some((same, text)) if *same == contract => (*text).to_string(),
                    _ => {
                        #[cfg(test)]
                        self.contracts_encoded.fetch_add(1, Ordering::Relaxed);
                        changed.push(place);
                        encode_collection_contract(contract)
                    }
                },
            )
            .collect();
        let mut parts = metadata.to_document_envelope(contracts);
        let text = PhysicalMetadataFile::encode_envelope(&parts, false)?;
        Ok(EncodedCatalog {
            text,
            contracts: std::mem::take(&mut parts.collection_contracts_json),
            changed,
        })
    }

    /// Call it after the store has taken the text of `metadata`.
    pub(crate) fn written(&self, metadata: &PhysicalMetadataFile, catalog: EncodedCatalog) {
        // Whoever reads it next decodes the text and gets the error.
        let Ok(mut metadata) = metadata.as_read_back() else {
            return;
        };
        // Reading fills in what a definition can leave out, for example the SQL
        // type of a column.
        for &place in &catalog.changed {
            let Ok(read) = decode_collection_contract(&catalog.contracts[place]) else {
                return;
            };
            let contract = &mut metadata.collection_contracts[place];
            let name = std::mem::take(&mut contract.name);
            *contract = CollectionContract { name, ..read };
        }
        // The copy must not differ from the text.
        #[cfg(test)]
        if metadata.collection_contracts.len() < 40 {
            let read = PhysicalMetadataFile::from_document_json(&catalog.text, "written")
                .expect("a catalog that can be read again");
            tests::assert_same(&metadata, &read);
        }
        self.keep(Decoded::new(catalog.text, metadata, catalog.contracts));
    }

    /// What `text`, just read from the store, says.
    pub(crate) fn decode(
        &self,
        text: &str,
        context: &'static str,
    ) -> io::Result<PhysicalMetadataFile> {
        let last = self.last();
        if let Some(last) = last.as_ref().filter(|last| last.text == text) {
            return Ok(last.metadata.clone());
        }
        let mut parts = PhysicalMetadataFile::decode_envelope(text, context)?;
        let known: HashMap<&str, &CollectionContract> = last
            .iter()
            .flat_map(|last| last.contracts())
            .map(|(contract, text)| (text, contract))
            .collect();
        #[cfg(test)]
        self.contracts_decoded.fetch_add(
            parts
                .collection_contracts_json
                .iter()
                .filter(|text| !known.contains_key(text.as_str()))
                .count() as u64,
            Ordering::Relaxed,
        );
        let contracts = std::mem::take(&mut parts.collection_contracts_json);
        let metadata = PhysicalMetadataFile::from_document_parts(parts, &contracts, &known)?;
        self.keep(Decoded::new(text.to_string(), metadata.clone(), contracts));
        Ok(metadata)
    }

    pub(crate) fn bytes_in_use(&self) -> u64 {
        self.bytes.load(Ordering::Acquire)
    }
}

/// Whether the definition has this name in its text too. An unusual name whose
/// text is escaped says no, and is only encoded once more.
fn names(text: &str, name: &str) -> bool {
    text.contains(&format!("\"name\":\"{name}\""))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::unified::RedDB;
    use crate::{RedDBOptions, RedDBRuntime, StorageDeployPreset};
    use std::path::Path;

    fn open(path: &Path) -> RedDBRuntime {
        RedDBRuntime::with_options(
            RedDBOptions::persistent(path)
                .with_memory_budget(256 * 1024 * 1024)
                .with_storage_profile(StorageDeployPreset::PrimaryReplicaDev.selection())
                .expect("paged profile"),
        )
        .expect("runtime")
    }

    fn stored(db: &RedDB) -> String {
        let key = crate::storage::unified::store::PHYSICAL_METADATA_KEY;
        match db.store().try_get_storage_metadata(key).expect("read") {
            Some(reddb_types::Value::Text(text)) => text.to_string(),
            other => panic!("no catalog: {other:?}"),
        }
    }

    /// The copy says and writes what a program without a copy does.
    fn agrees(db: &RedDB) {
        let (again, fresh) = says_the_same(db);
        assert_eq!(again, fresh.to_document_json(false).expect("encode"));
    }

    /// The copy says what a program without a copy reads from the store, also
    /// after it was written again. Answers with that text and what was read.
    fn says_the_same(db: &RedDB) -> (String, PhysicalMetadataFile) {
        let store = db.store();
        let _publication = store.vault_publication_lock.lock();
        let text = stored(db);
        let copy = db.catalog_copy.decode(&text, "copy").expect("copy");
        let fresh = PhysicalMetadataFile::from_document_json(&text, "store").expect("store");
        let again = db.catalog_copy.encode(&copy).expect("encode").text;
        let read_again = PhysicalMetadataFile::from_document_json(&again, "again").expect("again");
        for other in [&copy, &read_again] {
            let (kept, read) = (&other.collection_contracts, &fresh.collection_contracts);
            assert_eq!(kept.len(), read.len());
            for (kept, read) in kept.iter().zip(read) {
                assert!(kept == read, "{kept:?}\n{read:?}");
            }
            assert_same(other, &fresh);
        }
        (again, fresh)
    }

    /// Names the lines that differ: the whole catalog is too long to read. Some
    /// maps have no fixed order, so the lines are compared sorted.
    pub(super) fn assert_same(kept: &PhysicalMetadataFile, read: &PhysicalMetadataFile) {
        let (kept, read) = (format!("{kept:#?}"), format!("{read:#?}"));
        let sorted = |text: &str| -> Vec<String> {
            let mut lines: Vec<String> = text.lines().map(str::to_string).collect();
            lines.sort_unstable();
            lines
        };
        let (kept, read) = (sorted(&kept), sorted(&read));
        let differ: Vec<_> = kept.iter().zip(&read).filter(|(a, b)| a != b).collect();
        assert!(
            kept == read,
            "kept and read differ: {:#?}",
            &differ[..differ.len().min(8)]
        );
    }

    fn work(db: &RedDB) -> u64 {
        db.catalog_copy.contracts_encoded.load(Ordering::Relaxed)
            + db.catalog_copy.contracts_decoded.load(Ordering::Relaxed)
    }

    #[test]
    fn the_copy_says_the_same_as_the_store() {
        let folder = tempfile::tempdir().expect("folder");
        let path = folder.path().join("kinds.rdb");
        let statements = [
            "CREATE TABLE notes (id INT PRIMARY KEY, state TEXT DEFAULT 'new', at TIMESTAMP NOT NULL)",
            "CREATE TABLE lines (id INT, note INT, n INT CHECK (n > 0), FOREIGN KEY (note) REFERENCES notes (id))",
            "CREATE VECTOR points DIM 2 METRIC cosine",
            "CREATE TIMESERIES ticks RETENTION 90 d",
            "CREATE HYPERTABLE readings TIME_COLUMN ts CHUNK_INTERVAL '1d'",
            "CREATE QUEUE jobs WITH DLQ dead_letters",
            "CREATE TABLE events (id INTEGER) WITH timestamps = true",
            "KV PUT settings.a = 1",
            "ALTER COLLECTION events SET RETENTION 1 d",
            "ALTER TABLE notes ADD COLUMN \"odd \"\"name\"\"\" TEXT",
            "ALTER TABLE notes ENABLE EVENTS TO changes",
            "ALTER TABLE lines SET APPEND_ONLY = true",
            "CREATE INDEX notes_state ON notes (state)",
            "DROP TABLE lines",
            "CREATE TABLE lines (other TEXT)",
            "DROP VECTOR points",
        ];
        {
            let runtime = open(&path);
            for statement in statements {
                runtime
                    .execute_query(statement)
                    .unwrap_or_else(|error| panic!("{statement}: {error}"));
                agrees(&runtime.db());
                runtime.checkpoint().expect("checkpoint");
                agrees(&runtime.db());
            }
            assert!(runtime.db().catalog_copy.bytes_in_use() > stored(&runtime.db()).len() as u64);
        }
        let runtime = open(&path);
        agrees(&runtime.db());
        let names: Vec<String> = runtime
            .db()
            .physical_metadata()
            .expect("metadata")
            .collection_contracts
            .into_iter()
            .map(|contract| contract.name)
            .collect();
        for name in ["notes", "lines", "ticks", "readings", "jobs", "events"] {
            assert!(names.iter().any(|known| known == name), "{name}: {names:?}");
        }
        assert!(!names.iter().any(|name| name == "points"));
    }

    /// Reading fills in the SQL type of a column. The copy says it too, and
    /// keeps the text without it, which means the same.
    #[test]
    fn a_definition_with_a_part_left_out_is_kept_as_it_is_read() {
        let folder = tempfile::tempdir().expect("folder");
        let runtime = open(&folder.path().join("part.rdb"));
        let db = runtime.db();
        runtime
            .execute_query("CREATE TABLE people (id INT, email TEXT)")
            .expect("table");
        let mut contract = db.collection_contract("people").expect("contract");
        contract.declared_columns[1].sql_type = None;
        db.save_collection_contract(contract).expect("saved");
        let kept = db.collection_contract("people").expect("contract");
        assert!(kept.declared_columns[1].sql_type.is_some());
        says_the_same(&db);
    }

    /// Without the copy each of them decodes and encodes all tables again.
    #[test]
    fn one_more_table_does_not_work_through_all_of_them() {
        let folder = tempfile::tempdir().expect("folder");
        let runtime = open(&folder.path().join("many.rdb"));
        let db = runtime.db();
        let mut costs = Vec::new();
        for table in 0..60 {
            let before = work(&db);
            runtime
                .execute_query(&format!(
                    "CREATE TABLE t{table} (id INT PRIMARY KEY, v TEXT)"
                ))
                .expect("table");
            costs.push(work(&db) - before);
        }
        assert!(costs[10..].iter().all(|cost| *cost <= 6), "{costs:?}");
        agrees(&db);
    }

    #[test]
    fn a_definition_that_was_taken_back_or_not_stored_is_not_in_the_copy() {
        let folder = tempfile::tempdir().expect("folder");
        let runtime = open(&folder.path().join("back.rdb"));
        let db = runtime.db();
        runtime
            .execute_query("CREATE TABLE kept (id INT)")
            .expect("table");
        let names = || -> Vec<String> {
            let metadata = db.physical_metadata().expect("metadata");
            let names = metadata.collection_contracts.into_iter();
            names.map(|contract| contract.name).collect()
        };
        let before = names();

        // Encoded, but the store refused it.
        let mut metadata = db.physical_metadata().expect("metadata");
        metadata.collection_contracts.clear();
        let refused = db.catalog_copy.encode(&metadata).expect("encode");
        assert_eq!(names(), before);
        // The store took it, and something else afterwards.
        db.catalog_copy.written(&metadata, refused);
        assert_eq!(names(), before);
        agrees(&db);

        runtime.execute_query("BEGIN").expect("begin");
        runtime
            .execute_query("CREATE TABLE gone (id INT)")
            .expect("table");
        agrees(&db);
        assert!(names().iter().any(|name| name == "gone"));
        runtime.execute_query("ROLLBACK").expect("rollback");
        agrees(&db);
    }

    #[test]
    fn a_write_that_fails_leaves_the_copy_with_the_store() {
        let folder = tempfile::tempdir().expect("folder");
        let path = folder.path().join("fails.rdb");
        {
            let runtime = open(&path);
            runtime
                .execute_query("CREATE TABLE before_it (id INT)")
                .expect("table");
            runtime.checkpoint().expect("checkpoint");
            let faults = runtime.db().store().pager().expect("pager").faults.clone();
            faults.fail_next_write(None, 0);
            let mut failed = false;
            for table in 0..5 {
                let create = format!("CREATE TABLE t{table} (id INT)");
                failed |= runtime.execute_query(&create).is_err();
                agrees(&runtime.db());
                failed |= runtime.checkpoint().is_err();
                agrees(&runtime.db());
            }
            assert!(failed, "this test needs a write that fails");
        }
        let runtime = open(&path);
        agrees(&runtime.db());
        runtime
            .execute_query("SELECT id FROM before_it")
            .expect("the table before the failed write");
    }

    /// Counts a writer as done also when it panics, so that the others end.
    struct Done<'a>(&'a std::sync::atomic::AtomicUsize);

    impl Drop for Done<'_> {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::Release);
        }
    }

    #[test]
    fn sixteen_connections_create_tables_beside_readers_and_checkpoints() {
        const WRITERS: usize = 16;
        const TABLES: usize = 5;
        let folder = tempfile::tempdir().expect("folder");
        let path = folder.path().join("beside.rdb");
        let name = |writer: usize, table: usize| format!("w{writer}_t{table}");
        // On a slow machine the last of sixteen can wait too long for its turn.
        let run = |runtime: &RedDBRuntime, sql: &str| loop {
            match runtime.execute_query(sql) {
                Ok(_) => break,
                Err(error) if error.to_string().contains("retry the statement") => {}
                Err(error) => panic!("{sql}: {error}"),
            }
        };
        {
            let runtime = open(&path);
            let done = std::sync::atomic::AtomicUsize::new(0);
            std::thread::scope(|scope| {
                for writer in 0..WRITERS {
                    let (runtime, done) = (&runtime, &done);
                    scope.spawn(move || {
                        let _done = Done(done);
                        for table in 0..TABLES {
                            let name = name(writer, table);
                            run(runtime, &format!("CREATE TABLE {name} (id INT, v TEXT)"));
                            // What the caller has just written.
                            let contract = runtime.db().collection_contract(&name);
                            assert_eq!(contract.expect(&name).declared_columns.len(), 2);
                            run(runtime, &format!("ALTER TABLE {name} ADD COLUMN w INT"));
                            let contract = runtime.db().collection_contract(&name);
                            assert_eq!(contract.expect(&name).declared_columns.len(), 3);
                        }
                    });
                }
                scope.spawn(|| {
                    while done.load(Ordering::Acquire) < WRITERS {
                        agrees(&runtime.db());
                        std::thread::sleep(std::time::Duration::from_millis(5));
                    }
                });
                scope.spawn(|| {
                    while done.load(Ordering::Acquire) < WRITERS {
                        runtime.checkpoint().expect("checkpoint");
                        std::thread::sleep(std::time::Duration::from_millis(20));
                    }
                });
            });
            agrees(&runtime.db());
        }
        let runtime = open(&path);
        agrees(&runtime.db());
        for writer in 0..WRITERS {
            for table in 0..TABLES {
                let name = name(writer, table);
                let contract = runtime.db().collection_contract(&name).expect(&name);
                assert_eq!(contract.declared_columns.len(), 3, "{name}");
            }
        }
    }
}
