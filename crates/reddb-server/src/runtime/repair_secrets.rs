//! Repair a database in which an older version stored `SECRET()` or
//! `PASSWORD()` values as readable text.
//!
//! The source is only read. The repair works on a private copy, writes the
//! records of that copy into a new folder and then deletes the copy. Freed
//! pages and old logs stay behind with the source, so the new folder has
//! neither.
//!
//! Nothing else changes the copy meanwhile: expired rows and old row versions
//! are copied too, and the server removes them later as usual. The new folder
//! gets its name only after its rows were counted.

use std::collections::BTreeMap;
use std::fs::File;
use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};

use reddb_file::{self as layout, EmbeddedRdbArtifact, EmbeddedRdbWriterLock};
use reddb_types::encoding::json_escape;
use reddb_types::{DataType, Value};

use super::*;
use crate::storage::cache::blob::INTERNAL_L2_COLLECTION;
use crate::storage::unified::store::secret_guard::{
    has_plaintext_marker, is_password_hash, unprotected_value, PLAINTEXT_SENTINEL,
};
use crate::storage::unified::store::RowPublication;
use crate::storage::{EntityData, EntityId, UnifiedEntity};

const BATCH_ROWS: usize = 256;
const ZSTD_MAGIC: [u8; 4] = [0x28, 0xb5, 0x2f, 0xfd];

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

/// Opens a database file without background work, read-only if the flag is set.
/// A writable database also gets access to its vault.
pub type OpenDatabase<'a> = &'a dyn Fn(&Path, bool) -> std::result::Result<RedDBRuntime, String>;

/// Stored rows and current rows. The first number includes old row versions.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
struct RowCount {
    stored: u64,
    current: u64,
}

#[derive(Debug, Default)]
pub struct SecretRepairReport {
    /// Stored rows with readable secrets for each collection, including old
    /// versions of a row.
    pub rows: BTreeMap<String, u64>,
    /// Rows whose value is neither protected nor known to be plain text.
    /// Somebody has to look at them, so the repair leaves them alone.
    pub unknown: BTreeMap<String, u64>,
    /// Files of the new folder that still contain a marked value.
    pub files: Vec<PathBuf>,
}

impl SecretRepairReport {
    pub fn is_clean(&self) -> bool {
        self.unknown.is_empty() && self.files.is_empty()
    }

    pub fn machine_json(&self) -> String {
        let counts = |counts: &BTreeMap<String, u64>| {
            let counts: Vec<_> = counts
                .iter()
                .map(|(name, rows)| format!("\"{}\":{rows}", json_escape(name)))
                .collect();
            counts.join(",")
        };
        let files: Vec<_> = self
            .files
            .iter()
            .map(|file| format!("\"{}\"", json_escape(&file.display().to_string())))
            .collect();
        format!(
            r#"{{"rows":{{{}}},"unknown":{{{}}},"files":[{}]}}"#,
            counts(&self.rows),
            counts(&self.unknown),
            files.join(",")
        )
    }
}

/// What a stored entity holds. A row can hold both kinds.
#[derive(Clone, Copy, Default)]
struct Found {
    readable: bool,
    unknown: bool,
}

impl Found {
    fn inspect(&mut self, value: &Value, declared: Option<DataType>) {
        match (value, declared) {
            (Value::Text(text), Some(DataType::Password)) => {
                if looks_like_foreign_hash(text) {
                    self.unknown = true;
                } else {
                    self.readable = true;
                }
            }
            (Value::Text(_), Some(DataType::Secret)) => self.readable = true,
            (Value::Array(items), _) => items.iter().for_each(|item| self.inspect(item, None)),
            _ if has_plaintext_marker(value) => self.readable = true,
            _ if unprotected_value(value).is_some() => self.unknown = true,
            _ => {}
        }
    }
}

/// A hash from another product, such as `$2b$12$...`. Hashing it again would
/// destroy it.
fn looks_like_foreign_hash(text: &str) -> bool {
    text.starts_with('$') && text.matches('$').count() >= 3 && !is_password_hash(text)
}

/// Protected columns of a table, by name and by position.
struct Columns(Vec<(String, Option<DataType>)>);

impl Columns {
    fn declared(&self, name: Option<&str>, index: usize) -> Option<DataType> {
        match name {
            Some(name) => self.0.iter().find(|(column, _)| column == name),
            None => self.0.get(index),
        }
        .and_then(|(_, data_type)| *data_type)
    }

    /// Visit every value that can hold a secret.
    fn visit<E>(
        &self,
        entity: &mut UnifiedEntity,
        mut visit: impl FnMut(&mut Value, Option<DataType>) -> std::result::Result<(), E>,
    ) -> std::result::Result<(), E> {
        match &mut entity.data {
            EntityData::Row(row) => {
                let schema = row.schema.clone();
                for (index, value) in row.columns.iter_mut().enumerate() {
                    let name = schema
                        .as_ref()
                        .and_then(|schema| schema.get(index))
                        .map(String::as_str);
                    visit(value, self.declared(name, index))?;
                }
                for (name, value) in row.named.iter_mut().flat_map(|fields| fields.iter_mut()) {
                    visit(value, self.declared(Some(name), 0))?;
                }
            }
            EntityData::Node(node) => {
                for value in node.properties.values_mut() {
                    visit(value, None)?;
                }
            }
            EntityData::Edge(edge) => {
                for value in edge.properties.values_mut() {
                    visit(value, None)?;
                }
            }
            EntityData::TimeSeries(point) => {
                for value in point.fields.values_mut() {
                    visit(value, None)?;
                }
            }
            EntityData::QueueMessage(message) => visit(&mut message.payload, None)?,
            EntityData::Vector(_) => {}
        }
        Ok(())
    }

    fn inspect(&self, entity: &UnifiedEntity) -> Found {
        let mut found = Found::default();
        let _ = self.visit(&mut entity.clone(), |value, declared| {
            found.inspect(value, declared);
            Ok::<(), ()>(())
        });
        found
    }
}

impl RedDBRuntime {
    fn protected_columns(&self, collection: &str) -> Columns {
        Columns(
            self.db()
                .collection_contract_arc(collection)
                .map(|contract| {
                    contract
                        .declared_columns
                        .iter()
                        .map(|column| {
                            (
                                column.name.clone(),
                                DataType::from_sql_name(&column.data_type),
                            )
                        })
                        .collect()
                })
                .unwrap_or_default(),
        )
    }

    /// Count the rows of one collection and return the ones the repair changes.
    fn scan_plaintext_secrets(
        &self,
        collection: &str,
        report: &mut SecretRepairReport,
    ) -> RedDBResult<Vec<EntityId>> {
        let mut ids = Vec::new();
        let mut unknown = 0;
        let Some(manager) = self.db().store().get_collection(collection) else {
            return Ok(ids);
        };
        // Changing a ledger row would break the hash chain.
        let ledger = self
            .db()
            .collection_contract_arc(collection)
            .is_some_and(|contract| contract.is_ledger());
        let columns = self.protected_columns(collection);
        manager.rows(crate::storage::Versions::All).each(|entity| {
            let found = columns.inspect(entity);
            if found.readable && !ledger {
                ids.push(entity.id);
            }
            if found.unknown || (found.readable && ledger) {
                unknown += 1;
            }
            true
        })?;
        if !ids.is_empty() {
            report.rows.insert(collection.to_string(), ids.len() as u64);
        }
        if unknown != 0 {
            report.unknown.insert(collection.to_string(), unknown);
        }
        Ok(ids)
    }

    /// Count the rows of every collection. The repair empties the query cache,
    /// and a checkpoint rewrites the storage's own notes, so both are left out.
    fn count_stored_rows(&self) -> RedDBResult<BTreeMap<String, RowCount>> {
        let store = self.db().store();
        let mut counts = BTreeMap::new();
        for collection in store.list_collections() {
            if [INTERNAL_L2_COLLECTION, "red.storage.metadata"].contains(&collection.as_str()) {
                continue;
            }
            let mut count = RowCount::default();
            if let Some(manager) = store.get_collection(&collection) {
                manager.rows(crate::storage::Versions::All).each(|entity| {
                    count.stored += 1;
                    count.current += u64::from(entity.xmax == 0);
                    true
                })?;
            }
            counts.insert(collection, count);
        }
        Ok(counts)
    }

    /// Count the rows with readable secrets. Never returns a value.
    pub fn plaintext_secret_report(&self) -> RedDBResult<SecretRepairReport> {
        let mut report = SecretRepairReport::default();
        for collection in self.db().store().list_collections() {
            self.scan_plaintext_secrets(&collection, &mut report)?;
        }
        Ok(report)
    }

    fn protect_stored_value(
        &self,
        value: &mut Value,
        declared: Option<DataType>,
    ) -> RedDBResult<()> {
        let encrypt = |plain: &[u8]| {
            let plain = std::str::from_utf8(plain)
                .map_err(|_| RedDBError::Internal("a stored secret is not UTF-8 text".into()))?;
            self.resolve_secret_column_value(Value::text(plain), true)
        };
        if let Value::Array(items) = value {
            return items
                .iter_mut()
                .try_for_each(|item| self.protect_stored_value(item, None));
        }
        let marker = PLAINTEXT_SENTINEL.as_bytes();
        let protected = match &*value {
            Value::Password(text) => text
                .strip_prefix(PLAINTEXT_SENTINEL)
                .map(|plain| Value::Password(crate::auth::store::hash_password(plain))),
            Value::Secret(bytes) if bytes.starts_with(marker) => {
                Some(encrypt(&bytes[marker.len()..])?)
            }
            Value::Text(text)
                if declared == Some(DataType::Password) && !looks_like_foreign_hash(text) =>
            {
                let text = text.strip_prefix(PLAINTEXT_SENTINEL).unwrap_or(text);
                Some(Value::Password(if is_password_hash(text) {
                    text.to_string()
                } else {
                    crate::auth::store::hash_password(text)
                }))
            }
            Value::Text(text) if declared == Some(DataType::Secret) => {
                let text = text.strip_prefix(PLAINTEXT_SENTINEL).unwrap_or(text);
                Some(encrypt(text.as_bytes())?)
            }
            _ => None,
        };
        if let Some(protected) = protected {
            *value = protected;
        }
        Ok(())
    }

    /// Encrypt or hash the readable secrets of every collection in place.
    /// Old row versions change too, because they are stored in the same file.
    fn repair_plaintext_secrets(&self) -> RedDBResult<SecretRepairReport> {
        let store = self.db().store();
        let mut report = SecretRepairReport::default();
        for collection in store.list_collections() {
            let ids = self.scan_plaintext_secrets(&collection, &mut report)?;
            if ids.is_empty() {
                continue;
            }
            let columns = self.protected_columns(&collection);
            for batch in ids.chunks(BATCH_ROWS) {
                let mut rows = RowPublication::default();
                for &id in batch {
                    let mut entity =
                        store.try_get(&collection, id, usize::MAX)?.ok_or_else(|| {
                            RedDBError::Internal(format!(
                                "row {} of '{collection}' is gone",
                                id.raw()
                            ))
                        })?;
                    columns.visit(&mut entity, |value, declared| {
                        self.protect_stored_value(value, declared)
                    })?;
                    let metadata = store.try_get_metadata(&collection, id, usize::MAX)?;
                    rows.replacements
                        .push((collection.clone(), entity, metadata));
                }
                store.publish_rows(rows)?;
            }
            self.rebuild_runtime_indexes_for_table(&collection)?;
        }
        Ok(report)
    }
}

/// The private copy holds readable secrets. Delete it on every way out.
struct Stage(PathBuf);

impl Drop for Stage {
    fn drop(&mut self) {
        if let Err(error) = std::fs::remove_dir_all(&self.0) {
            eprintln!(
                "delete {}: it holds readable secrets and could not be removed: {error}",
                self.0.display()
            );
        }
    }
}

fn copy_if_present(from: &Path, to: &Path) -> std::io::Result<()> {
    match std::fs::copy(from, to) {
        Ok(_) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error),
    }
}

/// Read `input` to its end or to the first marked value, plain or as hex.
/// `packed` looks into the compressed data that starts at the given position.
fn holds_marker(
    mut input: impl Read,
    mut packed: impl FnMut(u64) -> std::io::Result<bool>,
) -> std::io::Result<bool> {
    let plain = PLAINTEXT_SENTINEL.as_bytes();
    let hex = reddb_types::encoding::hex::encode(plain);
    let has = |bytes: &[u8], part: &[u8]| bytes.windows(part.len()).any(|bytes| bytes == part);
    let mut buffer = vec![0; 1024 * 1024];
    let (mut kept, mut start) = (0, 0);
    loop {
        let read = input.read(&mut buffer[kept..])?;
        if read == 0 {
            return Ok(false);
        }
        let filled = kept + read;
        if has(&buffer[..filled], plain) || has(&buffer[..filled], hex.as_bytes()) {
            return Ok(true);
        }
        for (at, bytes) in buffer[..filled].windows(ZSTD_MAGIC.len()).enumerate() {
            // The kept bytes were searched before, except for their end.
            if bytes == ZSTD_MAGIC && at + ZSTD_MAGIC.len() > kept && packed(start + at as u64)? {
                return Ok(true);
            }
        }
        let keep = filled.min(hex.len() - 1);
        buffer.copy_within(filled - keep..filled, 0);
        start += (filled - keep) as u64;
        kept = keep;
    }
}

/// Also finds a marked value in compressed data, which a text search misses.
fn file_holds_marker(path: &Path) -> std::io::Result<bool> {
    let mut file = File::open(path)?;
    holds_marker(File::open(path)?, |at| {
        file.seek(SeekFrom::Start(at))?;
        let packed = zstd::stream::read::Decoder::new(&mut file)?.single_frame();
        // Other bytes can look like the start of compressed data.
        Ok(holds_marker(packed, |_| Ok(false)).unwrap_or(false))
    })
}

fn files_with_marker(folder: &Path, found: &mut Vec<PathBuf>) -> std::io::Result<()> {
    for entry in std::fs::read_dir(folder)? {
        let entry = entry?;
        let path = entry.path();
        if entry.file_type()?.is_dir() {
            files_with_marker(&path, found)?;
            continue;
        }
        if file_holds_marker(&path)? {
            found.push(path);
        }
    }
    Ok(())
}

/// Write a repaired copy of the closed database `source` into the new folder
/// `destination`. The source does not change.
pub fn repair_plaintext_secrets(
    source: &Path,
    destination: &Path,
    open: OpenDatabase<'_>,
) -> Result<SecretRepairReport> {
    let source = source.canonicalize()?;
    let name = source.file_name().ok_or("the source has no file name")?;
    if destination.exists() {
        return Err("the destination folder exists already; choose a new one".into());
    }
    for unsupported in [
        layout::primary_replica_root(&source),
        layout::layout::serverless_root(&source),
    ] {
        if unsupported.exists() {
            return Err(format!(
                "this storage layout is not supported: {} exists",
                unsupported.display()
            )
            .into());
        }
    }
    // The caches and scratch files in here are rebuilt. A log or a store that
    // this command does not know could hold rows, so it does not go on.
    let support = layout::support_dir_for(&source);
    if support.exists() {
        for entry in std::fs::read_dir(&support)? {
            let entry = entry?;
            let known = ["credentials.v1", "logs", "snapshots", "tmp"]
                .iter()
                .any(|known| entry.file_name() == *known);
            // Some layouts create folders that nothing uses, such as `indexes`.
            let empty =
                || -> std::io::Result<bool> {
                    Ok(entry.file_type()?.is_dir()
                        && std::fs::read_dir(entry.path())?.next().is_none())
                };
            if !known && !empty()? {
                return Err(format!(
                    "this storage layout is not supported: {} is not empty",
                    entry.path().display()
                )
                .into());
            }
        }
    }
    // Nobody may write while the copy is made. The two file formats have their
    // own locks.
    let _locks = if EmbeddedRdbArtifact::try_open_strict_manifest(&source).is_ok() {
        (Some(EmbeddedRdbWriterLock::acquire(&source)?), None)
    } else {
        let file = File::open(&source)?;
        file.try_lock_shared()
            .map_err(|_| "the database is in use; stop the server first")?;
        (None, Some(file))
    };

    let mut stage_name = destination
        .file_name()
        .ok_or("the destination has no folder name")?
        .to_os_string();
    stage_name.push(".repairing");
    let stage_dir = destination.with_file_name(stage_name);
    if stage_dir.exists() {
        return Err(format!(
            "{} is left over from an interrupted repair and holds readable secrets; \
             delete it and try again",
            stage_dir.display()
        )
        .into());
    }
    reddb_file::host::create_private_dir(&stage_dir)?;
    let stage = Stage(stage_dir);
    let copy = stage.0.join(name);
    std::fs::copy(&source, &copy)?;
    // These logs can hold committed rows that are not in the pages yet.
    let (old_wal, new_wal) = (
        layout::unified_wal_path(&source),
        layout::unified_wal_path(&copy),
    );
    copy_if_present(&old_wal, &new_wal)?;
    for lane in 1..layout::MAX_WAL_LANES {
        copy_if_present(
            &layout::unified_wal_lane_path(&old_wal, lane),
            &layout::unified_wal_lane_path(&new_wal, lane),
        )?;
    }
    copy_if_present(
        &layout::engine_wal_path(&source),
        &layout::engine_wal_path(&copy),
    )?;
    copy_if_present(
        &layout::pager_legacy_wal_path(&source),
        &layout::pager_legacy_wal_path(&copy),
    )?;

    crate::storage::compact::copy_operational_directory(&source, &copy)?;

    let runtime = open(&copy, false)?;
    if runtime.db().options().background_work {
        return Err("the working copy must be opened without background work".into());
    }
    // The result cache holds the text of queries. The new folder starts
    // without it, and the server fills it again.
    runtime
        .db()
        .store()
        .drop_result_cache()
        .map_err(|error| format!("the result cache can't be removed: {error:?}"))?;
    let expected = runtime.count_stored_rows()?;
    let mut report = runtime.repair_plaintext_secrets()?;
    runtime.checkpoint()?;
    let left = runtime.plaintext_secret_report()?;
    if !left.rows.is_empty() {
        return Err(format!(
            "rows in {:?} are still readable; nothing was written",
            left.rows.keys().collect::<Vec<_>>()
        )
        .into());
    }
    drop(runtime);

    // This writes no freed page. The folder stays in the stage, which is
    // deleted on an error, until its rows are counted.
    let finished = stage.0.join("finished");
    crate::storage::compact::compact_server_copy(&copy, &source, &finished)?;
    let written = open(&finished.join(name), true)?.count_stored_rows()?;
    for (collection, expected) in &expected {
        let found = written.get(collection).copied().unwrap_or_default();
        if found != *expected {
            return Err(format!(
                "'{collection}' has {} of {} current rows and {} of {} stored rows; \
                 nothing was written",
                found.current, expected.current, found.stored, expected.stored
            )
            .into());
        }
    }
    std::fs::rename(&finished, destination)?;
    crate::storage::compact::sync_parent_directory(destination)?;
    files_with_marker(destination, &mut report.files)?;
    Ok(report)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn marked_values_are_found_in_every_form() {
        let row = b"{\"id\":1,\"pw\":\"@@plain@@old\"}".repeat(20);
        let hex = reddb_types::encoding::hex::encode(&row);
        let pack = |bytes: &[u8]| zstd::bulk::compress(bytes, 3).expect("compress");
        let harmless = pack(&b"nothing to see here".repeat(20));
        let block = 1024 * 1024;
        let dir = tempfile::tempdir().expect("temp dir");
        let marked = |name: &str, before: usize, bytes: &[u8]| {
            let folder = dir.path().join(name);
            std::fs::create_dir_all(folder.join("inner")).expect("folder");
            let mut file = vec![b'.'; before];
            file.extend_from_slice(bytes);
            file.extend_from_slice(b"the end");
            std::fs::write(folder.join("inner").join("file"), file).expect("file");
            let mut found = Vec::new();
            files_with_marker(&folder, &mut found).expect("search");
            found.len()
        };
        for (name, bytes) in [
            ("plain", row.clone()),
            ("hex", hex.clone().into_bytes()),
            ("packed", pack(&row)),
            ("packed-hex", pack(hex.as_bytes())),
            // Not the start of compressed data, but it looks like it.
            ("after-false-start", [&ZSTD_MAGIC[..], &pack(&row)].concat()),
        ] {
            for before in [0, 5, block - 2, block + 7, 2 * block - 9] {
                assert_eq!(marked(name, before, &bytes), 1, "{name} at {before}");
            }
        }
        for (name, bytes) in [("clean", harmless), ("false-start", ZSTD_MAGIC.to_vec())] {
            assert_eq!(marked(name, block - 2, &bytes), 0, "{name}");
        }
    }
}
