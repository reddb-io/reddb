//! Disposable SQL projections. Only the paged primary and its WAL own the rows.
//! Every frame is an independent RDCC extent. The catalog seal binds the
//! schema, immutable primary image, writer range, statistics and frame hashes.
use super::*;
use crate::physical::CollectionContract;
use crate::storage::engine::{page::CONTENT_SIZE, PageLocation};
use crate::storage::query::batch::{column_batch_from_block, ColumnVector, BATCH_SIZE};
use crate::storage::unified::column_block::{write_column_block, ColumnInput};
use crate::storage::unified::segment_codec::ColumnSemantics;
use crate::storage::unified::SegmentManager;
use reddb_types::types::DataType;
use serde::{Deserialize, Serialize};

const MAX_FRAMES: usize = 32768;
const MAX_FRAME_BYTES: usize = BATCH_SIZE * 20;
const MAX_MANIFEST_BYTES: usize = 8 << 20;
const VALID: u32 = u32::MAX;
const EXACT: u64 = 1 << 53;

#[derive(Serialize, Deserialize)]
pub(super) struct Frame {
    page: u32,
    len: u32,
    hash: String,
    pub min: i64,
    pub max: i64,
    pub nulls: usize,
}

#[derive(Serialize, Deserialize)]
pub(super) struct Column {
    pub name: String,
    id: u32,
    pub exact: bool,
    pub frames: Vec<Frame>,
}

#[derive(Serialize, Deserialize)]
pub(super) struct Manifest {
    source: String,
    pub rows: usize,
    pub writers: Option<(u64, u64)>,
    pub columns: Vec<Column>,
}

fn key(name: &str) -> String {
    format!("table.rdcc.v1.{}", blake3::hash(name.as_bytes()).to_hex())
}

fn source(contract: &CollectionContract, manager: &SegmentManager) -> Option<String> {
    let (root, image) = manager.clean_backing_cut()?.sealed_primary_image()?;
    let mut hash = blake3::Hasher::new_derive_key("RedDB SQL table RDCC v1");
    hash.update(&root.to_le_bytes());
    hash.update(&image);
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
    Some(hash.finalize().to_hex().to_string())
}

pub(super) fn eligible(rt: &RedDBRuntime, c: &CollectionContract, rows: usize) -> bool {
    let db = rt.db();
    let options = db.options();
    rows >= options.columnar_projection_size_floor_rows.max(4096)
        && options.checkpoint_columnar_emission_budget_chunks > 0
        && db.is_paged()
        && options.supports_disk_residency()
        && matches!(
            rt.replication_role(),
            crate::replication::ReplicationRole::Standalone
        )
        && rt.cluster_coordinator().is_none()
        && c.declared_model == crate::catalog::CollectionModel::Table
        && !c.declared_columns.is_empty()
        && c.analytical_storage.is_none()
        && !super::is_system_schema_name(&c.name)
        && !c.timestamps_enabled
        && c.default_ttl_ms.is_none()
        && !c
            .declared_columns
            .iter()
            .any(|col| col.data_type.eq_ignore_ascii_case("secret"))
        && !db.collection_has_timed_visibility(&c.name)
        && !rt.is_rls_enabled(&c.name)
        && rt.tenant_column(&c.name).is_none()
        && matches!(rt.vcs_is_versioned(&c.name), Ok(false))
}

impl Manifest {
    pub fn load(db: &RedDB, c: &CollectionContract, manager: &SegmentManager) -> Option<Self> {
        let identity = source(c, manager)?;
        let manifest = Self::stored(db, &c.name)?;
        (manifest.source == identity && manifest.rows == manager.count()).then_some(manifest)
    }

    fn stored(db: &RedDB, name: &str) -> Option<Self> {
        let Value::Text(record) = db.store().try_get_storage_metadata(&key(name)).ok()?? else {
            return None;
        };
        if record.len() > MAX_MANIFEST_BYTES {
            return None;
        }
        let (seal, json) = record.split_once(':')?;
        if blake3::hash(json.as_bytes()).to_hex().as_str() != seal {
            return None;
        }
        let manifest: Self = ::serde_json::from_str(json).ok()?;
        let groups = manifest.rows.div_ceil(BATCH_SIZE);
        (groups.saturating_mul(manifest.columns.len()) <= MAX_FRAMES
            && manifest.columns.iter().all(|c| c.frames.len() == groups))
        .then_some(manifest)
    }
}

impl Frame {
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
        if blake3::hash(&bytes).to_hex().as_str() != self.hash {
            return None;
        }
        let mut batch = column_batch_from_block(&bytes, &[col.id, VALID]).ok()?;
        let ColumnVector::Int64 { data: valid, .. } = batch.columns.pop()? else {
            return None;
        };
        let ColumnVector::Int64 { data, .. } = batch.columns.pop()? else {
            return None;
        };
        (valid.len() == rows && data.len() == rows).then_some((data, valid))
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

    fn emit(&mut self, db: &RedDB, col: &mut Column) -> Option<()> {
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
        let loc = db.write_column_block_page(&bytes).ok()?;
        col.frames.push(Frame {
            page: loc.page_id,
            len: loc.length,
            hash: blake3::hash(&bytes).to_hex().to_string(),
            min,
            max,
            nulls: self.nulls,
        });
        col.exact = self.absolute <= EXACT;
        self.values.clear();
        self.valid.clear();
        self.nulls = 0;
        Some(())
    }
}

impl RedDBRuntime {
    pub(super) fn project_sql_tables(&self) {
        let db = self.db();
        if !db.is_paged() || !db.options().supports_disk_residency() || db.options().read_only {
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
            if frames == 0 || frames > budget {
                continue;
            }
            let Some(identity) = source(&c, &manager) else {
                continue;
            };
            if Manifest::load(&db, &c, &manager).is_some() {
                continue;
            }
            let Some(_scratch) =
                self.try_reserve_query_buffer(columns.len() * MAX_FRAME_BYTES + frames * 512)
            else {
                continue;
            };
            budget -= frames;
            let mut manifest = Manifest {
                source: identity,
                rows,
                writers: None,
                columns,
            };
            if manifest.build(&db, &manager).is_none() {
                manifest.discard(&db);
                continue;
            }
            let _publication = store.vault_publication_lock.lock();
            // Recheck after the scan. A racing DDL or writer wins.
            if !store
                .get_collection(&c.name)
                .is_some_and(|m| Arc::ptr_eq(&manager, &m))
                || db
                    .collection_contract(&c.name)
                    .and_then(|current| source(&current, &manager))
                    .as_ref()
                    != Some(&manifest.source)
                || manager.count() != rows
                || !eligible(self, &c, rows)
            {
                manifest.discard(&db);
                continue;
            }
            let Ok(json) = ::serde_json::to_string(&manifest) else {
                manifest.discard(&db);
                continue;
            };
            if json.len() + 65 > MAX_MANIFEST_BYTES {
                manifest.discard(&db);
                continue;
            }
            let Some(pager) = store.pager() else { continue };
            if pager.sync().is_err() {
                continue;
            }
            let record = format!("{}:{json}", blake3::hash(json.as_bytes()).to_hex());
            // Control metadata follows the same WAL as the catalog. Never
            // reclaim on an uncertain publication outcome.
            replace(db.as_ref(), &c.name, record);
        }
    }
}

// The caller holds the publication lock. A reader that pinned an old
// directory verifies the full frame digest before decoding, even if its
// pages have since been recycled. Never free locations based on an
// unverified catalog entry (for instance after importing a logical backup).
fn replace(db: &RedDB, name: &str, record: String) {
    let store = db.store();
    let previous = Manifest::stored(db, name);
    if previous.is_none() && record.is_empty() {
        return;
    }
    if store
        .try_set_storage_metadata(&key(name), &crate::serde_json::Value::String(record))
        .is_err()
    {
        return;
    }
    let Some(previous) = previous else { return };
    let Some(pager) = store.pager() else { return };
    let mut pages = Vec::new();
    for frame in previous.columns.iter().flat_map(|c| &c.frames) {
        let Some(loc) = frame.location() else { return };
        let Ok(Some(bytes)) = db.read_column_block_page(loc) else {
            return;
        };
        if blake3::hash(&bytes).to_hex().as_str() != frame.hash {
            return;
        }
        pages.extend(frame.page..frame.page.saturating_add(frame.pages() as u32));
    }
    if !pages.is_empty() {
        let _ = pager.free_retired_pages(&pages);
    }
}

impl RedDB {
    pub(crate) fn remove_table_projection(&self, name: &str) {
        if self.options().supports_disk_residency() {
            replace(self, name, String::new());
        }
    }
}

impl Manifest {
    fn build(&mut self, db: &RedDB, manager: &SegmentManager) -> Option<()> {
        let mut buffers: Vec<Buffer> = self.columns.iter().map(|_| Buffer::default()).collect();
        let mut covered = 0;
        let revisions = manager.checkpoint_revisions();
        let backing = manager.backing_revision();
        manager
            .try_for_each_entity(usize::MAX, |entity| {
                let EntityData::Row(row) = &entity.data else {
                    return false;
                };
                if covered >= self.rows
                    || !matches!(entity.kind, EntityKind::TableRow { .. })
                    || entity.branch_version().is_some()
                    || !SegmentManager::scan_entity_visible(None, entity)
                    || matches!(row.get_field("body"), Some(Value::Json(_)))
                {
                    return false;
                }
                if entity.xmin != 0 {
                    let (lo, hi) = self.writers.get_or_insert((entity.xmin, entity.xmin));
                    *lo = (*lo).min(entity.xmin);
                    *hi = (*hi).max(entity.xmin);
                }
                for (buffer, col) in buffers.iter_mut().zip(&mut self.columns) {
                    if buffer.push(row.get_field(&col.name)).is_none() {
                        return false;
                    }
                    if ((covered + 1) % BATCH_SIZE == 0 || covered + 1 == self.rows)
                        && buffer.emit(db, col).is_none()
                    {
                        return false;
                    }
                }
                covered += 1;
                true
            })
            .ok()?;
        (covered == self.rows
            && revisions == manager.checkpoint_revisions()
            && backing == manager.backing_revision())
        .then_some(())
    }

    // Only newly allocated extents that were never offered for publication.
    fn discard(&self, db: &RedDB) {
        let store = db.store();
        let Some(pager) = store.pager() else { return };
        for frame in self.columns.iter().flat_map(|c| &c.frames) {
            for page in frame.page..frame.page + frame.pages() as u32 {
                let _ = pager.free_page(page);
            }
        }
    }
}
