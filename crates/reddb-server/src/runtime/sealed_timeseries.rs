//! Seal a bounded projection of a scalar collection while the row store stays authoritative.

use std::sync::{Arc, Weak};

use reddb_engine::transaction::read::{visibility_check, SnapshotContext};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::RedDBRuntime;
use crate::catalog::CollectionModel;
use crate::storage::engine::{page::CONTENT_SIZE, PageLocation};
use crate::storage::timeseries::sealed::{
    SealedSample, SealedSeriesArchive, MAX_SEALED_ARCHIVE_BYTES, MAX_SEALED_SAMPLES,
};
use crate::storage::unified::UnifiedStore;
use crate::storage::{EntityData, EntityId, SegmentManager, TimeSeriesData};
use crate::{RedDBError, RedDBResult};

const SEAL_SCRATCH_BYTES: usize = 4 * 1024 * 1024;
const MAX_SEALED_ARCHIVES: usize = 4;
const MAX_HYBRID_ROWS: usize = (MAX_SEALED_ARCHIVES + 1) * MAX_SEALED_SAMPLES;
pub(crate) const ARCHIVE_KEY_PREFIX: &str = "timeseries.sealed.";
// Use one fragment width for both encrypted and unencrypted databases.
const ARCHIVE_PAGE_BYTES: usize =
    CONTENT_SIZE - crate::storage::encryption::page_encryptor::OVERHEAD;

fn archive_key(collection: &str) -> String {
    format!("{ARCHIVE_KEY_PREFIX}{collection}")
}

/// A logical snapshot carries rows and metadata, so its original pager's
/// block addresses cannot name artifacts in the newly materialized file.
pub(super) fn discard_snapshot_archive_addresses(store: &UnifiedStore) -> RedDBResult<()> {
    let Some(metadata) = store.get_collection("red.storage.metadata") else {
        return Ok(());
    };
    let mut ids = Vec::new();
    metadata.try_for_each_entity(usize::MAX, |entity| {
        if entity.data.as_row().is_some_and(|row| {
            matches!(row.get_field("key"), Some(reddb_types::Value::Text(key)) if key.starts_with(ARCHIVE_KEY_PREFIX))
        }) {
            ids.push(entity.id);
        }
        true
    })?;
    if !ids.is_empty() {
        store.delete_batch("red.storage.metadata", &ids)?;
    }
    Ok(())
}

fn seal_crash_point(point: &str) {
    #[cfg(debug_assertions)]
    if std::env::var("REDDB_SEALED_TIMESERIES_CRASH_AT")
        .ok()
        .as_deref()
        == Some(point)
    {
        std::process::exit(173);
    }
    let _ = point;
}

/// The control catalog carries only addresses and a checksum. The labels
/// and samples use the normal column-page encryption and checksums.
#[derive(Clone, PartialEq, Eq, Deserialize, Serialize)]
struct ArchiveLocation {
    pages: Vec<u32>,
    size: usize,
    checksum: [u8; 32],
}

#[derive(Deserialize)]
#[serde(untagged)]
enum ArchiveCatalog {
    Batches(Vec<ArchiveLocation>),
    Single(ArchiveLocation),
}

impl ArchiveCatalog {
    fn locations(self) -> Vec<ArchiveLocation> {
        match self {
            ArchiveCatalog::Batches(locations) => locations,
            ArchiveCatalog::Single(location) => vec![location],
        }
    }
}

/// The pages that a stored list of archives names.
pub(crate) fn pages(record: &str) -> Vec<u32> {
    let Ok(catalog) = ::serde_json::from_str::<ArchiveCatalog>(record) else {
        return Vec::new();
    };
    let locations = catalog.locations().into_iter();
    locations.flat_map(|location| location.pages).collect()
}

/// Match both resident payload revisions and the checkpoint's base generation.
/// The proof does not pin storage or prevent an in-place checkpoint.
struct SealedSource {
    manager: Weak<SegmentManager>,
    backing_revision: u64,
    revisions: Vec<(u64, u64)>,
}

impl SealedSource {
    fn capture(manager: &Arc<SegmentManager>) -> Self {
        Self {
            manager: Arc::downgrade(manager),
            backing_revision: manager.backing_revision(),
            revisions: manager.checkpoint_revisions(),
        }
    }

    fn covers(&self, manager: &Arc<SegmentManager>, samples: &[SealedSample]) -> bool {
        if !self.manager.ptr_eq(&Arc::downgrade(manager))
            || self.backing_revision != manager.backing_revision()
            || manager
                .backing_removed_rows()
                .into_iter()
                .any(|id| find_sample(samples, id).is_some())
        {
            return false;
        }
        self.revisions == manager.checkpoint_revisions()
            || manager
                .checkpoint_mutations_since(&self.revisions)
                .is_some_and(|changed| {
                    changed
                        .into_iter()
                        .all(|id| find_sample(samples, id).is_none())
                })
    }
}

pub(super) struct CachedSealedSeries {
    source: SealedSource,
    locations: Vec<ArchiveLocation>,
}

impl RedDBRuntime {
    /// Rewrite the checkpoint for a paged time-series collection using native
    /// sealed blocks, with the usual checkpoint and reader retirement fences.
    pub fn compact_timeseries_history(&self, collection: &str) -> RedDBResult<()> {
        let _write = self.enter_write(super::write_gate::WriteKind::Maintenance)?;
        let contract = self
            .inner
            .db
            .snapshot()
            .collection_contract_arc(collection)
            .ok_or_else(|| RedDBError::NotFound(format!("collection '{collection}'")))?;
        if !matches!(
            contract.declared_model,
            CollectionModel::METRICS | CollectionModel::TIME_SERIES
        ) || self.db().store().pager().is_none()
        {
            return Err(RedDBError::InvalidOperation(
                "time-series compaction requires a paged metrics or time-series collection".into(),
            ));
        }
        // Legacy descriptors are optional projections. Removing one before
        // checkpoint leaves the last durable tree available on failure.
        self.clear_sealed_timeseries(&contract.name)?;
        self.checkpoint_and_publish(Some(&contract.name))
    }

    /// Persist a derived projection for a bounded scalar time-series collection.
    /// Returns the number of newly sealed per-series blocks.
    pub fn seal_timeseries_blocks(&self, collection: &str) -> RedDBResult<usize> {
        if self.inner.db.snapshot().options().mode != crate::StorageMode::Persistent
            || self.inner.db.snapshot().options().read_only
            || self.vcs_is_versioned(collection)?
        {
            return Ok(0);
        }
        let Some(contract) = self.inner.db.snapshot().collection_contract_arc(collection) else {
            return Ok(0);
        };
        if !matches!(
            contract.declared_model,
            CollectionModel::METRICS | CollectionModel::TIME_SERIES
        ) || contract
            .analytical_storage
            .as_ref()
            .is_some_and(|config| !config.columnar)
        {
            return Ok(0);
        }
        let Some(_scratch) = self.try_reserve_query_buffer(SEAL_SCRATCH_BYTES) else {
            return Ok(0);
        };
        let store = self.db().store();
        let Some(mut blocks) = store.block_pages() else {
            return Ok(0);
        };
        if UnifiedStore::deferred_store_wal_capture_active() {
            return Ok(0);
        }
        let _publication = store.vault_publication_lock.lock();
        let Some(manager) = store.get_collection(collection) else {
            return Ok(0);
        };
        if manager.count() > MAX_HYBRID_ROWS {
            return Ok(0);
        }
        let previous = self
            .sealed_archive_locations(collection)
            .unwrap_or_default();
        let verified = self.verified_samples(collection, &manager, &previous);
        let mut locations = if verified.is_some() {
            previous.clone()
        } else {
            Vec::new()
        };
        let covered = verified.unwrap_or_default();
        if locations.len() == MAX_SEALED_ARCHIVES {
            return Ok(0);
        }
        let source = SealedSource::capture(&manager);
        let samples = collect_new_samples(&manager, &covered, MAX_SEALED_SAMPLES)?;
        if samples.is_empty() {
            return Ok(0);
        }
        let archive = SealedSeriesArchive::seal(collection, &samples)
            .map_err(|error| RedDBError::Internal(format!("seal time-series blocks: {error:?}")))?;
        let sealed = archive.block_count();
        let document = archive.to_json();
        let mut expected = samples;
        expected.sort_unstable_by_key(|sample| sample.entity_id);
        if document.len() > MAX_SEALED_ARCHIVE_BYTES
            || archive.decode().as_deref() != Some(expected.as_slice())
        {
            return Ok(0);
        }
        let replaced = if locations.is_empty() {
            self.archive_pages(collection, &previous)
        } else {
            Vec::new()
        };
        let parts: Vec<_> = document.as_bytes().chunks(ARCHIVE_PAGE_BYTES).collect();
        let pages = blocks.write(&parts, &replaced)?;
        let pages = pages.into_iter().map(|page| page.page_id).collect();
        let location = ArchiveLocation {
            pages,
            size: document.len(),
            checksum: Sha256::digest(document.as_bytes()).into(),
        };
        locations.push(location);
        blocks.publish(|| {
            seal_crash_point("after_pages_before_publish");
            self.publish_sealed_archive_locations(collection, &locations)?;
            seal_crash_point("after_publish");
            Ok::<_, RedDBError>(())
        })?;
        self.inner.sealed_series.write().insert(
            collection.to_owned(),
            CachedSealedSeries { source, locations },
        );
        Ok(sealed)
    }

    fn publish_sealed_archive_locations(
        &self,
        collection: &str,
        locations: &[ArchiveLocation],
    ) -> RedDBResult<()> {
        let descriptor = if locations.is_empty() {
            crate::serde_json::Value::Null
        } else {
            let document =
                ::serde_json::to_string(locations).expect("sealed archive catalog serializes");
            crate::serde_json::Value::String(document)
        };
        self.db()
            .store()
            .try_set_storage_metadata(&archive_key(collection), &descriptor)?;
        Ok(())
    }

    fn sealed_archive_locations(&self, collection: &str) -> Option<Vec<ArchiveLocation>> {
        let store = self.db().store();
        let reddb_types::Value::Text(descriptor) = store
            .try_get_storage_metadata(&archive_key(collection))
            .ok()??
        else {
            return None;
        };
        if descriptor.len() > 4096 {
            return None;
        }
        let locations = ::serde_json::from_str::<ArchiveCatalog>(&descriptor)
            .ok()?
            .locations();
        (locations.len() <= MAX_SEALED_ARCHIVES).then_some(locations)
    }

    fn read_sealed_archive(
        &self,
        collection: &str,
        location: &ArchiveLocation,
    ) -> Option<SealedSeriesArchive> {
        if location.size == 0
            || location.size > MAX_SEALED_ARCHIVE_BYTES
            || location.pages.len() != location.size.div_ceil(ARCHIVE_PAGE_BYTES)
        {
            return None;
        }
        let mut bytes = Vec::with_capacity(location.size);
        let mut seen = std::collections::HashSet::new();
        for &page in &location.pages {
            if page == 0 || !seen.insert(page) {
                return None;
            }
            let length = (location.size - bytes.len()).min(ARCHIVE_PAGE_BYTES) as u32;
            bytes.extend(
                self.inner
                    .db
                    .snapshot()
                    .read_column_block_page(PageLocation::new(page, 0, length))
                    .ok()??,
            );
        }
        if Sha256::digest(&bytes)[..] != location.checksum {
            return None;
        }
        let archive = SealedSeriesArchive::from_json(std::str::from_utf8(&bytes).ok()?)?;
        (archive.collection == collection).then_some(archive)
    }

    /// The pages of the archives that can be read. A page of another owner must
    /// not be freed because of a damaged list.
    fn archive_pages(&self, collection: &str, locations: &[ArchiveLocation]) -> Vec<u32> {
        let mut pages = std::collections::BTreeSet::new();
        for location in locations {
            if self.read_sealed_archive(collection, location).is_some() {
                pages.extend(&location.pages);
            }
        }
        pages.into_iter().collect()
    }

    pub(super) fn clear_sealed_timeseries(&self, collection: &str) -> RedDBResult<()> {
        let store = self.db().store();
        let _publication = store.vault_publication_lock.lock();
        self.inner.sealed_series.write().remove(collection);
        if let Some(locations) = self.sealed_archive_locations(collection) {
            let pages = self.archive_pages(collection, &locations);
            store.forget_blocks(&pages, || {
                self.publish_sealed_archive_locations(collection, &[])
            })?;
        }
        Ok(())
    }

    pub(super) fn prune_expired_sealed_timeseries(
        &self,
        collection: &str,
        cutoff_ns: u64,
    ) -> RedDBResult<()> {
        let store = self.db().store();
        if store.pager().is_none() {
            return Ok(());
        }
        let _publication = store.vault_publication_lock.lock();
        let Some(locations) = self.sealed_archive_locations(collection) else {
            return Ok(());
        };
        let Some(_scratch) = self.try_reserve_query_buffer(SEAL_SCRATCH_BYTES) else {
            return Ok(());
        };
        let (expired, retained): (Vec<_>, Vec<_>) = locations.into_iter().partition(|location| {
            self.read_sealed_archive(collection, location)
                .and_then(|archive| archive.decode())
                .is_some_and(|samples| samples.iter().any(|sample| sample.timestamp_ns < cutoff_ns))
        });
        if !expired.is_empty() {
            // Any surviving samples in a retired batch still have authoritative rows.
            let pages = self.archive_pages(collection, &expired);
            store.forget_blocks(&pages, || {
                self.publish_sealed_archive_locations(collection, &retained)
            })?;
            self.inner.sealed_series.write().remove(collection);
        }
        Ok(())
    }

    /// Use the projection only with a proof for the current raw source. A
    /// covered ID substitutes its block value. Other records, including late
    /// appends with older event times, are read from the same source scan.
    pub(crate) fn visit_sealed_timeseries_points(
        &self,
        collection: &str,
        manager: &Arc<SegmentManager>,
        snapshot: &SnapshotContext,
        visit: &mut impl FnMut(&TimeSeriesData),
    ) -> RedDBResult<bool> {
        if manager.count() > MAX_HYBRID_ROWS
            || self.inner.db.snapshot().options().mode != crate::StorageMode::Persistent
            || self.vcs_is_versioned(collection)?
        {
            return Ok(false);
        }
        let store = self.db().store();
        if store.pager().is_none() {
            return Ok(false);
        }
        let Some(_scratch) = self.try_reserve_query_buffer(SEAL_SCRATCH_BYTES) else {
            return Ok(false);
        };
        let _publication = store.vault_publication_lock.lock();
        if manager.count() > MAX_HYBRID_ROWS {
            return Ok(false);
        }
        let Some(locations) = self.sealed_archive_locations(collection) else {
            return Ok(false);
        };
        let Some(samples) = self.verified_samples(collection, manager, &locations) else {
            return Ok(false);
        };
        manager.try_for_each_entity_with_projection(
            usize::MAX,
            |id| find_sample(&samples, id).is_some(),
            |id, raw| {
                if let Some(entity) = raw {
                    if let EntityData::TimeSeries(point) = &entity.data {
                        if super::execution_context::entity_visible_with_context(
                            Some(snapshot),
                            entity,
                        ) {
                            visit(point);
                        }
                    }
                } else {
                    let sample =
                        find_sample(&samples, id).expect("scan selected a verified sample");
                    if visibility_check(snapshot, sample.xmin, 0) {
                        visit(&sample.to_point());
                    }
                }
                true
            },
        )?;
        Ok(true)
    }

    fn verified_samples(
        &self,
        collection: &str,
        manager: &Arc<SegmentManager>,
        locations: &[ArchiveLocation],
    ) -> Option<Vec<SealedSample>> {
        if locations.is_empty() {
            return None;
        }
        let mut samples = Vec::new();
        for location in locations {
            samples.extend(self.read_sealed_archive(collection, location)?.decode()?);
        }
        samples.sort_unstable_by_key(|sample| sample.entity_id);
        if samples.is_empty()
            || samples
                .windows(2)
                .any(|pair| pair[0].entity_id == pair[1].entity_id)
        {
            return None;
        }
        let cached = self
            .inner
            .sealed_series
            .read()
            .get(collection)
            .is_some_and(|cached| {
                cached.locations == locations && cached.source.covers(manager, &samples)
            });
        let source = SealedSource::capture(manager);
        if !cached {
            let ids: Vec<_> = samples
                .iter()
                .map(|sample| EntityId::new(sample.entity_id))
                .collect();
            let mut matched = 0;
            manager
                .try_for_each_sorted_id(&ids, usize::MAX, |index, entity| {
                    if !samples[index].matches_entity(entity) {
                        return false;
                    }
                    matched += 1;
                    true
                })
                .ok()?;
            if matched != samples.len() || !source.covers(manager, &samples) {
                return None;
            }
        }
        self.inner.sealed_series.write().insert(
            collection.to_owned(),
            CachedSealedSeries {
                source,
                locations: locations.to_vec(),
            },
        );
        Some(samples)
    }
}

fn find_sample(samples: &[SealedSample], id: EntityId) -> Option<&SealedSample> {
    samples
        .binary_search_by_key(&id.raw(), |sample| sample.entity_id)
        .ok()
        .map(|index| &samples[index])
}

fn collect_new_samples(
    manager: &SegmentManager,
    covered: &[SealedSample],
    max_samples: usize,
) -> RedDBResult<Vec<SealedSample>> {
    let mut samples = Vec::new();
    let mut bytes = 0_usize;
    if max_samples == 0 {
        return Ok(samples);
    }
    manager.try_for_each_entity_with_projection(
        usize::MAX,
        |id| find_sample(covered, id).is_some(),
        |_, raw| {
            let Some(entity) = raw else { return true };
            let size = crate::storage::unified::memory_size::entity_bytes(entity);
            if bytes.saturating_add(size) > SEAL_SCRATCH_BYTES / 4 {
                // Keep the bounded batch already collected. Other rows remain in the tail.
                return false;
            }
            if let Some(sample) = SealedSample::from_entity(entity) {
                bytes += size;
                samples.push(sample);
            }
            samples.len() < max_samples
        },
    )?;
    Ok(samples)
}
