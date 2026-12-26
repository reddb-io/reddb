//! Disposable SQL projections. Only the paged primary and its WAL own the rows.
//! Every frame is an independent RDCC extent. The catalog seal binds the
//! schema, immutable primary image, writer range, statistics and frame hashes.
use super::*;
use crate::physical::CollectionContract;
use crate::storage::engine::{page::CONTENT_SIZE, PageLocation};
use crate::storage::query::batch::{column_batch_from_block, ColumnVector, BATCH_SIZE};
use crate::storage::unified::column_block::{write_column_block, ColumnInput};
use crate::storage::unified::segment_codec::ColumnSemantics;
use crate::storage::unified::store::{block_page_range, BlockPages};
use crate::storage::unified::SegmentManager;
use reddb_engine::storage::collection_read::EncodedRecord;
use reddb_types::types::DataType;
use serde::{Deserialize, Serialize};

const GROUP_BUFFER: usize = 2 << 20;
const MAX_FRAMES: usize = 32768;
const MAX_FRAME_BYTES: usize = BATCH_SIZE * 20;
const MAX_MANIFEST_BYTES: usize = 8 << 20;
// Blocks written together. The pager's lock is held for one such group.
const WRITE_GROUP: usize = 64;
const WRITE_GROUP_BYTES: usize = 1 << 20;
const VALID: u32 = u32::MAX;
const EXACT: u64 = 1 << 53;

#[derive(Clone, Serialize, Deserialize)]
pub(super) struct ProjectionFrame {
    page: u32,
    len: u32,
    hash: String,
    pub min: i64,
    pub max: i64,
    pub nulls: usize,
    #[serde(default)]
    absolute: u64,
    // Owned by the old directory until publication.
    #[serde(skip)]
    reused: bool,
}

#[derive(Serialize, Deserialize)]
pub(super) struct Column {
    pub name: String,
    id: u32,
    pub exact: bool,
    pub frames: Vec<ProjectionFrame>,
}

#[derive(Serialize, Deserialize)]
pub(super) struct Manifest {
    source: String,
    // Legacy directories remain readable but cannot lend frames.
    #[serde(default)]
    groups: Vec<String>,
    // Inclusive upper physical ID of each group. Old directories lack
    // boundaries and acquire them on the next fingerprint pass.
    #[serde(default)]
    ends: Vec<u64>,
    #[serde(default)]
    format: u32,
    #[serde(skip)]
    seal: String,
    pub rows: usize,
    pub writers: Option<(u64, u64)>,
    pub columns: Vec<Column>,
}

pub(crate) const KEY_PREFIX: &str = "table.rdcc.v1.";

pub(crate) fn key(name: &str) -> String {
    format!("{KEY_PREFIX}{}", blake3::hash(name.as_bytes()).to_hex())
}

/// The pages that a stored manifest names.
pub(crate) fn pages(record: &str) -> Vec<u32> {
    let Some(manifest) = Manifest::decode(record) else {
        return Vec::new();
    };
    let frames = manifest.columns.iter().flat_map(|column| &column.frames);
    frames
        .filter_map(ProjectionFrame::location)
        .flat_map(block_page_range)
        .collect()
}

fn source(db: &RedDB, contract: &CollectionContract, manager: &SegmentManager) -> Option<String> {
    let image = if manager.has_backing() {
        manager.clean_backing_cut()?.sealed_primary_image()?
    } else {
        db.store()
            .projection_tree(&contract.name, manager)?
            .sealed_primary_image()?
    };
    Some(image_source(contract, image))
}

fn image_source(contract: &CollectionContract, (root, image): (u32, [u8; 32])) -> String {
    let mut hash = blake3::Hasher::new_derive_key("RedDB SQL table RDCC v1");
    hash.update(&root.to_le_bytes());
    hash.update(&image);
    bind_schema(&mut hash, contract);
    hash.finalize().to_hex().to_string()
}

fn bind_schema(hash: &mut blake3::Hasher, contract: &CollectionContract) {
    hash.update(&contract.version.to_le_bytes());
    hash.update(&contract.created_at_unix_ms.to_le_bytes());
    for name in std::iter::once(&contract.name).chain(
        contract
            .declared_columns
            .iter()
            .flat_map(|c| [&c.name, &c.data_type]),
    ) {
        hash.update(&(name.len() as u64).to_le_bytes());
        hash.update(name.as_bytes());
    }
}

pub(super) fn eligible(rt: &RedDBRuntime, c: &CollectionContract, rows: usize) -> bool {
    #[cfg(not(target_family = "wasm"))]
    if rt.cluster_coordinator().is_some() {
        return false;
    }
    let db = rt.db();
    let options = db.options();
    rows >= options.columnar_projection_size_floor_rows.max(4096)
        && options.checkpoint_columnar_emission_budget_chunks > 0
        && db.is_paged()
        && options.supports_sql_projection()
        && matches!(
            (rt.replication_role(), &options.replication.role),
            (
                crate::replication::ReplicationRole::Standalone,
                crate::replication::ReplicationRole::Standalone
            ) | (
                crate::replication::ReplicationRole::Replica { .. },
                crate::replication::ReplicationRole::Replica { .. }
            )
        )
        && c.declared_model == crate::catalog::CollectionModel::TABLE
        && !c.declared_columns.is_empty()
        && c.analytical_storage.is_none()
        && !super::is_system_schema_name(&c.name)
        && !c.timestamps_enabled
        && c.default_ttl_ms.is_none()
        && !c.declared_columns.iter().any(|col| {
            col.data_type.eq_ignore_ascii_case("secret")
                || col.generated.as_ref().is_some_and(|expr| expr.is_virtual())
        })
        && !db.collection_has_timed_visibility(&c.name)
        && !rt.is_rls_enabled(&c.name)
        && rt.tenant_column(&c.name).is_none()
        && matches!(rt.vcs_is_versioned(&c.name), Ok(false))
}

/// `false` when the table has changed since its columns were saved. Needs no
/// publication lock: a change can only turn the answer from `true` to `false`,
/// and [`Manifest::load`] checks again under the lock.
pub(super) fn may_be_current(
    store: &crate::storage::unified::UnifiedStore,
    name: &str,
    manager: &SegmentManager,
) -> bool {
    if manager.has_backing() {
        manager.clean_backing_cut().is_some()
    } else {
        store.published_segments(name).as_ref() == Some(&manager.checkpoint_revisions())
    }
}

impl Manifest {
    pub fn load(db: &RedDB, c: &CollectionContract, manager: &SegmentManager) -> Option<Self> {
        let identity = source(db, c, manager)?;
        let manifest = Self::stored(db, &c.name)?;
        (manifest.source == identity && manifest.rows == manager.count()).then_some(manifest)
    }

    fn stored(db: &RedDB, name: &str) -> Option<Self> {
        let Value::Text(record) = db.store().try_get_storage_metadata(&key(name)).ok()?? else {
            return None;
        };
        Self::decode(&record)
    }

    fn decode(record: &str) -> Option<Self> {
        if record.len() > MAX_MANIFEST_BYTES {
            return None;
        }
        let (seal, json) = record.split_once(':')?;
        if blake3::hash(json.as_bytes()).to_hex().as_str() != seal {
            return None;
        }
        let mut manifest: Self = ::serde_json::from_str(json).ok()?;
        manifest.seal = seal.to_owned();
        let groups = manifest.rows.div_ceil(BATCH_SIZE);
        (groups.saturating_mul(manifest.columns.len()) <= MAX_FRAMES
            && (manifest.groups.is_empty() || manifest.groups.len() == groups)
            && manifest.columns.iter().all(|c| c.frames.len() == groups))
        .then_some(manifest)
    }
}

impl ProjectionFrame {
    fn location(&self) -> Option<PageLocation> {
        (self.page != 0 && self.len as usize <= MAX_FRAME_BYTES)
            .then(|| PageLocation::new(self.page, 0, self.len))
    }

    pub fn pages(&self) -> usize {
        (self.len as usize).div_ceil(CONTENT_SIZE)
    }
    pub fn bytes(&self) -> usize {
        self.len as usize
    }

    pub fn read(&self, db: &RedDB, col: &Column, rows: usize) -> Option<(Vec<i64>, Vec<i64>)> {
        let bytes = db.read_column_block_page(self.location()?).ok()??;
        self.decode(&bytes, col, rows)
    }

    fn decode(&self, bytes: &[u8], col: &Column, rows: usize) -> Option<(Vec<i64>, Vec<i64>)> {
        if blake3::hash(bytes).to_hex().as_str() != self.hash {
            return None;
        }
        let mut batch = column_batch_from_block(bytes, &[col.id, VALID]).ok()?;
        let ColumnVector::Int64 { data: valid, .. } = batch.columns.pop()? else {
            return None;
        };
        let ColumnVector::Int64 { data, .. } = batch.columns.pop()? else {
            return None;
        };
        (valid.len() == rows && data.len() == rows).then_some((data, valid))
    }
}

/// An older image can still own its frames until the next publication. Verify
/// their physical integrity without treating the projection as current for SQL.
pub(crate) fn verify_table_projection(
    record: &str,
    mut read: impl FnMut(PageLocation) -> Result<Vec<u8>, Box<dyn std::error::Error>>,
) -> Result<(), Box<dyn std::error::Error>> {
    let manifest = Manifest::decode(record).ok_or("invalid SQL projection manifest")?;
    for column in &manifest.columns {
        for (group, frame) in column.frames.iter().enumerate() {
            let location = frame.location().ok_or("invalid SQL projection extent")?;
            let bytes = read(location)?;
            let rows = (manifest.rows - group * BATCH_SIZE).min(BATCH_SIZE);
            frame
                .decode(&bytes, column, rows)
                .ok_or("invalid SQL projection frame")?;
        }
    }
    Ok(())
}

/// Blocks of new frames that have no page yet: their frame says page 0.
#[derive(Default)]
struct Unwritten {
    // Column and position in that column, in the order of `blocks`.
    frames: Vec<(usize, usize)>,
    blocks: Vec<Vec<u8>>,
    bytes: usize,
}

impl Unwritten {
    fn push(&mut self, column: usize, frame: usize, block: Vec<u8>) {
        self.bytes += block.len();
        self.frames.push((column, frame));
        self.blocks.push(block);
    }

    fn is_full(&self) -> bool {
        self.blocks.len() >= WRITE_GROUP || self.bytes >= WRITE_GROUP_BYTES
    }

    /// `replaced`: pages that only the old directory names.
    fn write(
        &mut self,
        pages: &mut BlockPages<'_>,
        columns: &mut [Column],
        replaced: &[u32],
    ) -> Option<()> {
        if self.blocks.is_empty() && replaced.is_empty() {
            return Some(());
        }
        let locations = pages.write(&self.blocks, replaced).ok()?;
        for ((column, frame), location) in self.frames.drain(..).zip(locations) {
            columns[column].frames[frame].page = location.page_id;
        }
        self.blocks.clear();
        self.bytes = 0;
        Some(())
    }
}

#[derive(Default)]
struct Buffer {
    values: Vec<u8>,
    valid: Vec<u8>,
    range: Option<(i64, i64)>,
    nulls: usize,
    absolute: u64,
}

impl Buffer {
    fn push(&mut self, value: Option<&Value>) -> Option<()> {
        let (v, valid) = match value {
            Some(Value::Integer(v) | Value::BigInt(v)) => {
                let (lo, hi) = self.range.get_or_insert((*v, *v));
                *lo = (*lo).min(*v);
                *hi = (*hi).max(*v);
                self.absolute = self.absolute.saturating_add(v.unsigned_abs());
                (*v, 1i64)
            }
            Some(Value::Null) => {
                self.nulls += 1;
                (0, 0i64)
            }
            _ => return None,
        };
        self.values.extend_from_slice(&v.to_le_bytes());
        self.valid.extend_from_slice(&valid.to_le_bytes());
        Some(())
    }

    fn emit(&mut self, col: &mut Column) -> Option<Vec<u8>> {
        let (min, max) = self.range.take().unwrap_or_default();
        let bytes = write_column_block(
            col.frames.len() as u64,
            1,
            (self.values.len() / 8) as u64,
            0,
            0,
            0,
            &[
                ColumnInput {
                    column_id: col.id,
                    logical_type: DataType::Integer.to_byte(),
                    semantics: ColumnSemantics::Generic,
                    data: &self.values,
                },
                ColumnInput {
                    column_id: VALID,
                    logical_type: DataType::Integer.to_byte(),
                    semantics: ColumnSemantics::Generic,
                    data: &self.valid,
                },
            ],
        )
        .ok()?;
        if bytes.len() > MAX_FRAME_BYTES {
            return None;
        }
        col.frames.push(ProjectionFrame {
            page: 0,
            len: u32::try_from(bytes.len()).ok()?,
            hash: blake3::hash(&bytes).to_hex().to_string(),
            min,
            max,
            nulls: self.nulls,
            absolute: std::mem::take(&mut self.absolute),
            reused: false,
        });
        self.values.clear();
        self.valid.clear();
        self.nulls = 0;
        Some(bytes)
    }
}

impl RedDBRuntime {
    /// Save the integer columns of the tables a second time, for analytic
    /// queries. Until then, and for a table that changes meanwhile, they read
    /// the rows. `give_up` is asked before each group of rows.
    pub(super) fn project_sql_tables(&self, give_up: &dyn Fn() -> bool) {
        let db = self.db();
        if !db.is_paged() || !db.options().supports_sql_projection() || db.options().read_only {
            return;
        }
        let store = db.store();
        let mut budget = db
            .options()
            .checkpoint_columnar_emission_budget_chunks
            .min(MAX_FRAMES);
        for c in db.collection_contracts() {
            if budget == 0 {
                break;
            }
            let Some(manager) = store.get_collection(&c.name) else {
                continue;
            };
            let rows = manager.count();
            if !eligible(self, &c, rows) {
                continue;
            }
            let columns: Vec<_> = c
                .declared_columns
                .iter()
                .enumerate()
                .filter(|(_, field)| {
                    matches!(
                        field.data_type.to_ascii_lowercase().as_str(),
                        "bigint" | "integer" | "int" | "int64" | "int32" | "smallint"
                    )
                })
                .map(|(i, field)| Column {
                    name: field.name.clone(),
                    id: i as u32,
                    exact: true,
                    frames: Vec::new(),
                })
                .collect();
            let frames = rows.div_ceil(BATCH_SIZE).saturating_mul(columns.len());
            if frames == 0 || frames > MAX_FRAMES {
                continue;
            }
            let identity = {
                let _publication = store.vault_publication_lock.lock();
                source(&db, &c, &manager)
            };
            let Some(identity) = identity else {
                continue;
            };
            let Some(_scratch) = self.try_reserve_query_buffer(
                GROUP_BUFFER
                    + WRITE_GROUP_BYTES
                    + (columns.len() + 1) * MAX_FRAME_BYTES
                    + frames * 1024,
            ) else {
                continue;
            };
            let old = Manifest::stored(&db, &c.name);
            if old
                .as_ref()
                .is_some_and(|m| m.source == identity && m.rows == rows)
            {
                continue;
            }
            let reusable = old.as_ref().filter(|m| {
                !m.groups.is_empty()
                    && m.columns.len() == columns.len()
                    && m.columns
                        .iter()
                        .zip(&columns)
                        .all(|(left, right)| left.id == right.id && left.name == right.name)
            });
            if frames > budget && reusable.is_none() {
                continue;
            }
            let mut manifest = Manifest {
                source: identity,
                groups: Vec::new(),
                ends: Vec::new(),
                format: store.format_version(),
                seal: String::new(),
                rows,
                writers: None,
                columns,
            };
            // Whatever ends this pass early gives the new pages back.
            let Some(mut pages) = store.block_pages() else {
                return;
            };
            let Some(mut unwritten) = manifest.build(
                &db,
                &manager,
                &c,
                reusable,
                &mut budget,
                &mut pages,
                give_up,
            ) else {
                continue;
            };
            let _publication = store.vault_publication_lock.lock();
            // Recheck after the scan. A racing DDL or writer wins.
            if !store
                .get_collection(&c.name)
                .is_some_and(|m| Arc::ptr_eq(&manager, &m))
                || db
                    .collection_contract(&c.name)
                    .and_then(|current| source(&db, &current, &manager))
                    .as_ref()
                    != Some(&manifest.source)
                // A competing publisher may have retired our borrowed pages.
                || Manifest::stored(&db, &c.name).as_ref().map(|m| &m.seal)
                    != old.as_ref().map(|m| &m.seal)
                || manager.count() != rows
                || !eligible(self, &c, rows)
            {
                continue;
            }
            let replaced = replaced_pages(db.as_ref(), &c.name, Some(&manifest));
            if unwritten
                .write(&mut pages, &mut manifest.columns, &replaced)
                .is_none()
            {
                continue;
            }
            let Ok(json) = ::serde_json::to_string(&manifest) else {
                continue;
            };
            if json.len() + 65 > MAX_MANIFEST_BYTES {
                continue;
            }
            let record = format!("{}:{json}", blake3::hash(json.as_bytes()).to_hex());
            // Control metadata follows the same WAL as the catalog.
            match pages.publish(|| store_manifest(db.as_ref(), &c.name, record)) {
                // These columns contain the changes. The next ones start here.
                Ok(()) => drop(store.take_primary_changes(&c.name)),
                Err(error) => {
                    tracing::warn!(table = %c.name, %error, "could not store the column copy");
                }
            }
        }
    }
}

fn store_manifest(
    db: &RedDB,
    name: &str,
    record: String,
) -> Result<(), crate::storage::StoreError> {
    let value = crate::serde_json::Value::String(record);
    db.store().try_set_storage_metadata(&key(name), &value)?;
    Ok(())
}

// The caller holds the publication lock. A reader that pinned an old
// directory verifies the full frame digest before decoding, even if its
// pages have since been recycled. Never free locations based on an
// unverified catalog entry (for instance after importing a logical backup).
fn replaced_pages(db: &RedDB, name: &str, next: Option<&Manifest>) -> Vec<u32> {
    let Some(previous) = Manifest::stored(db, name) else {
        return Vec::new();
    };
    let retained: std::collections::HashSet<_> = next
        .iter()
        .flat_map(|m| &m.columns)
        .flat_map(|c| &c.frames)
        .filter(|f| f.reused)
        .map(|f| f.page)
        .collect();
    let mut pages = std::collections::BTreeSet::new();
    for frame in previous.columns.iter().flat_map(|c| &c.frames) {
        if retained.contains(&frame.page) {
            continue;
        }
        let Some(loc) = frame.location() else {
            return Vec::new();
        };
        let Ok(Some(bytes)) = db.read_column_block_page(loc) else {
            return Vec::new();
        };
        if blake3::hash(&bytes).to_hex().as_str() != frame.hash
            || !block_page_range(loc).all(|page| pages.insert(page))
        {
            return Vec::new();
        }
    }
    pages.into_iter().collect()
}

impl RedDB {
    pub(crate) fn remove_table_projection(&self, name: &str) {
        if !self.options().supports_sql_projection() || Manifest::stored(self, name).is_none() {
            return;
        }
        let store = self.store();
        let pages = replaced_pages(self, name, None);
        let removed = store.forget_blocks(&pages, || store_manifest(self, name, String::new()));
        if let Err(error) = removed {
            tracing::warn!(table = name, %error, "could not remove the column copy");
        }
    }
}

impl Manifest {
    // Fingerprint ordered physical records before decoding. The key, record
    // boundary and MVCC bytes all matter, even for equal-sized replacements.
    #[allow(clippy::too_many_arguments)]
    fn build(
        &mut self,
        db: &RedDB,
        manager: &SegmentManager,
        contract: &CollectionContract,
        previous: Option<&Manifest>,
        budget: &mut usize,
        pages: &mut BlockPages<'_>,
        give_up: &dyn Fn() -> bool,
    ) -> Option<Unwritten> {
        let store = db.store();
        let (base, limit, revision) = {
            let _publication = store.vault_publication_lock.lock();
            if source(db, contract, manager)? != self.source {
                return None;
            }
            let (base, limit) = if manager.has_backing() {
                (manager.backing_source()?, manager.backing_read_bytes_max()?)
            } else {
                (
                    store.projection_tree(&contract.name, manager)?,
                    GROUP_BUFFER,
                )
            };
            (base, limit, manager.backing_revision())
        };
        // Bind both sides of the delta to their authenticated primary images
        // and the current schema. Missing history falls back to fingerprinting.
        // They stay with the store until the new columns are published: a pass
        // that ends early would otherwise make the next one read every row.
        let changes = store.primary_changes(&contract.name).and_then(|delta| {
            let old = previous?;
            (old.format == self.format
                && old.ends.len() == old.groups.len()
                && old.ends.windows(2).all(|pair| pair[0] < pair[1])
                && image_source(contract, delta.before) == old.source
                && image_source(contract, delta.after?) == self.source)
                .then_some(delta)
        });
        let mut cursor = None;
        let version = self.format;
        let mut seed = blake3::Hasher::new_derive_key("RedDB SQL ordered row group v1");
        seed.update(&version.to_le_bytes());
        bind_schema(&mut seed, contract);
        let mut buffers: Vec<Buffer> = self.columns.iter().map(|_| Buffer::default()).collect();
        let mut pending = Vec::with_capacity(BATCH_SIZE);
        let mut unwritten = Unwritten::default();
        let mut reused = false;
        for group in 0..self.rows.div_ceil(BATCH_SIZE) {
            // A table that has changed can't publish these columns any more.
            // Going on would only keep the next checkpoint waiting for the scan.
            if give_up()
                || !may_be_current(&store, &contract.name, manager)
                || !store
                    .get_collection(&contract.name)
                    .is_some_and(|current| std::ptr::eq(Arc::as_ptr(&current), manager))
            {
                return None;
            }
            let rows = (self.rows - group * BATCH_SIZE).min(BATCH_SIZE);
            let mut candidate = previous.filter(|old| old.groups.get(group).is_some());
            if let (Some(delta), Some(old)) = (&changes, candidate) {
                let end = old.ends[group];
                let start = self.ends.last().copied();
                if old.rows.saturating_sub(group * BATCH_SIZE).min(BATCH_SIZE) == rows
                    && delta.unchanged(start, end)
                {
                    self.ends.push(end);
                    self.groups.push(old.groups[group].clone());
                    self.borrow_frames(old, group);
                    reused = true;
                    cursor = None;
                    continue;
                }
            }
            if cursor.is_none() {
                cursor = Some(match self.ends.last() {
                    Some(end) => base.cursor_from_id(end.checked_add(1)?)?,
                    None => base.cursor().ok()?,
                });
            }
            let scan = cursor.as_mut()?;
            let mut digest = seed.clone();
            digest.update(&(group as u64).to_le_bytes());
            let mut bytes = 0usize;
            for i in 0..rows {
                let record = scan.next_record(limit).ok()??;
                if i + 1 == rows {
                    self.ends.push(record.id.raw());
                }
                digest.update(&record.id.raw().to_le_bytes());
                digest.update(&(record.bytes.len() as u64).to_le_bytes());
                digest.update(&record.bytes);
                // Wide rows can exceed the scratch allowance. Stream the
                // remainder through the ordinary builder in that case.
                if bytes.saturating_add(record.bytes.capacity()) > GROUP_BUFFER {
                    candidate = None;
                    self.decode_pending(manager, &mut buffers, &mut pending, version, limit)?;
                    bytes = 0;
                }
                bytes = bytes.saturating_add(record.bytes.capacity());
                pending.push(record);
            }
            reddb_engine::storage::scan_metrics::record_projection_scan(rows as u64);
            self.groups.push(digest.finalize().to_hex().to_string());
            if let Some(old) = candidate.filter(|old| old.groups[group] == self.groups[group]) {
                pending.clear();
                self.borrow_frames(old, group);
                reused = true;
                continue;
            }
            *budget = budget.checked_sub(self.columns.len())?;
            self.decode_pending(manager, &mut buffers, &mut pending, version, limit)?;
            for (column, buffer) in buffers.iter_mut().enumerate() {
                let block = buffer.emit(&mut self.columns[column])?;
                unwritten.push(column, group, block);
                if unwritten.is_full() {
                    unwritten.write(pages, &mut self.columns, &[])?;
                }
            }
        }
        if let Some(mut scan) = cursor {
            if scan.peek_id().ok()?.is_some() {
                return None;
            }
        }
        if revision != manager.backing_revision() {
            return None;
        }
        if reused {
            // A superset can only reject additional snapshots.
            if let Some((lo, hi)) = previous?.writers {
                self.include_writer(lo);
                self.include_writer(hi);
            }
        }
        for column in &mut self.columns {
            column.exact = column
                .frames
                .iter()
                .fold(0u64, |total, f| total.saturating_add(f.absolute))
                <= EXACT;
        }
        Some(unwritten)
    }

    fn borrow_frames(&mut self, old: &Manifest, group: usize) {
        for (column, prior) in self.columns.iter_mut().zip(&old.columns) {
            let mut frame = prior.frames[group].clone();
            frame.reused = true;
            column.frames.push(frame);
        }
    }

    fn include_writer(&mut self, xid: u64) {
        if xid != 0 {
            let (lo, hi) = self.writers.get_or_insert((xid, xid));
            *lo = (*lo).min(xid);
            *hi = (*hi).max(xid);
        }
    }

    fn decode_pending(
        &mut self,
        manager: &SegmentManager,
        buffers: &mut [Buffer],
        pending: &mut Vec<EncodedRecord>,
        version: u32,
        limit: usize,
    ) -> Option<()> {
        reddb_engine::storage::scan_metrics::record_projection_rows(pending.len() as u64);
        for record in pending.drain(..) {
            let (mut entity, _) = record.decode_with_budget(version, limit).ok()?;
            manager.restore_owned_row_schemas(std::iter::once(&mut entity));
            let EntityData::Row(row) = &entity.data else {
                return None;
            };
            if !matches!(entity.kind, EntityKind::TableRow { .. })
                || entity.branch_version().is_some()
                || !SegmentManager::scan_entity_visible(None, &entity)
                || matches!(row.get_field("body"), Some(Value::Json(_)))
            {
                return None;
            }
            self.include_writer(entity.xmin);
            for (buffer, column) in buffers.iter_mut().zip(&self.columns) {
                buffer.push(row.get_field(&column.name))?;
            }
        }
        Some(())
    }
}
