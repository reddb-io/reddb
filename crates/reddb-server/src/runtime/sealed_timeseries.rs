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
use crate::storage::{EntityData, SegmentManager, TimeSeriesData};
use crate::{RedDBError, RedDBResult};

const SEAL_SCRATCH_BYTES: usize = 4 * 1024 * 1024;
// Use one fragment width for both encrypted and unencrypted databases.
const ARCHIVE_PAGE_BYTES: usize =
    CONTENT_SIZE - crate::storage::encryption::page_encryptor::OVERHEAD;

fn archive_key(collection: &str) -> String {
    format!("timeseries.sealed.{collection}")
}

/// The control catalog carries only addresses and a checksum. The labels
/// and samples use the normal column-page encryption and checksums.
#[derive(Deserialize, Serialize)]
struct ArchiveLocation {
    pages: Vec<u32>,
    size: usize,
    checksum: [u8; 32],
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

    fn matches(&self, manager: &Arc<SegmentManager>) -> bool {
        self.manager.ptr_eq(&Arc::downgrade(manager))
            && self.backing_revision == manager.backing_revision()
            && manager.backing_removed_rows().is_empty()
            && self.revisions == manager.checkpoint_revisions()
    }
}

pub(super) struct CachedSealedSeries {
    source: SealedSource,
    verified: Option<Arc<VerifiedArchive>>,
}

struct VerifiedArchive {
    location: ArchiveLocation,
    /// Preserve the current source's scan order for equal-time samples.
    order: Vec<u16>,
}

impl RedDBRuntime {
    /// Persist a derived projection for a bounded scalar time-series collection.
    /// Returns the number of newly sealed per-series blocks.
    pub fn seal_timeseries_blocks(&self, collection: &str) -> RedDBResult<usize> {
        self.seal_timeseries_blocks_with_budget(collection, usize::MAX)
    }

    fn seal_timeseries_blocks_with_budget(
        &self,
        collection: &str,
        max_blocks: usize,
    ) -> RedDBResult<usize> {
        if self.inner.db.options().mode != crate::StorageMode::Persistent
            || self.inner.db.options().read_only
            || self.vcs_is_versioned(collection)?
        {
            return Ok(0);
        }
        let Some(contract) = self.inner.db.collection_contract_arc(collection) else {
            return Ok(0);
        };
        if !matches!(
            contract.declared_model,
            CollectionModel::Metrics | CollectionModel::TimeSeries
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
        let Some(pager) = store.pager() else {
            return Ok(0);
        };
        if crate::storage::unified::UnifiedStore::deferred_store_wal_capture_active() {
            return Ok(0);
        }
        let _publication = store.vault_publication_lock.lock();
        let Some(manager) = store.get_collection(collection) else {
            return Ok(0);
        };
        if self
            .inner
            .sealed_series
            .read()
            .get(collection)
            .is_some_and(|cached| cached.verified.is_some() && cached.source.matches(&manager))
        {
            return Ok(0);
        }
        let source = SealedSource::capture(&manager);
        let Some(samples) = collect_scalar_samples(&manager)? else {
            return Ok(0);
        };
        let archive = SealedSeriesArchive::seal(collection, &samples)
            .map_err(|error| RedDBError::Internal(format!("seal time-series blocks: {error:?}")))?;
        let blocks = archive.block_count();
        let document = archive.to_json();
        if blocks == 0
            || blocks > max_blocks
            || document.len() > MAX_SEALED_ARCHIVE_BYTES
            || !source.matches(&manager)
        {
            return Ok(0);
        }
        let Some(order) = archive
            .decode()
            .and_then(|decoded| sample_order(&decoded, &samples))
        else {
            return Ok(0);
        };
        let previous = self
            .load_sealed_archive(collection)
            .map(|(location, _)| location);
        let mut pages = Vec::new();
        for bytes in document.as_bytes().chunks(ARCHIVE_PAGE_BYTES) {
            let page = self
                .inner
                .db
                .write_column_block_page(bytes)
                .map_err(|error| {
                    RedDBError::Internal(format!("write sealed time-series page: {error}"))
                })?;
            pages.push(page.page_id);
        }
        pager.flush().map_err(|error| {
            RedDBError::Internal(format!("flush sealed time-series pages: {error}"))
        })?;
        let location = ArchiveLocation {
            pages,
            size: document.len(),
            checksum: Sha256::digest(document.as_bytes()).into(),
        };
        let descriptor =
            ::serde_json::to_string(&location).expect("sealed archive descriptor serializes");
        store.try_set_storage_metadata(
            &archive_key(collection),
            &crate::serde_json::Value::String(descriptor),
        )?;
        self.inner.sealed_series.write().insert(
            collection.to_owned(),
            CachedSealedSeries {
                source,
                verified: Some(Arc::new(VerifiedArchive { location, order })),
            },
        );
        if let Some(previous) = previous {
            self.retire_sealed_archive(previous);
        }
        Ok(blocks)
    }

    fn load_sealed_archive(
        &self,
        collection: &str,
    ) -> Option<(ArchiveLocation, SealedSeriesArchive)> {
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
        let location: ArchiveLocation = ::serde_json::from_str(&descriptor).ok()?;
        let archive = self.read_sealed_archive(collection, &location)?;
        Some((location, archive))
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

    fn retire_sealed_archive(&self, location: ArchiveLocation) {
        let store = self.db().store();
        let Some(pager) = store.pager() else { return };
        for page in location.pages {
            if let Err(error) = pager.free_page(page) {
                tracing::warn!(page, %error, "could not retire a sealed time-series page");
            }
        }
    }

    pub(super) fn clear_sealed_timeseries(&self, collection: &str) -> RedDBResult<()> {
        let store = self.db().store();
        let _publication = store.vault_publication_lock.lock();
        self.inner.sealed_series.write().remove(collection);
        if let Some((location, _)) = self.load_sealed_archive(collection) {
            store.try_set_storage_metadata(
                &archive_key(collection),
                &crate::serde_json::Value::Null,
            )?;
            self.retire_sealed_archive(location);
        }
        Ok(())
    }

    pub(super) fn seal_metrics_blocks_for_checkpoint(
        &self,
        mut remaining: usize,
    ) -> RedDBResult<()> {
        if remaining == 0 || self.inner.db.options().mode != crate::StorageMode::Persistent {
            return Ok(());
        }
        let store = self.inner.db.store();
        for contract in self.inner.db.collection_contracts() {
            if contract.declared_model != CollectionModel::Metrics
                || !store.get_collection(&contract.name).is_some_and(|manager| {
                    (self.inner.columnar_projection_size_floor_rows..=MAX_SEALED_SAMPLES)
                        .contains(&manager.count())
                })
            {
                continue;
            }
            remaining -= self.seal_timeseries_blocks_with_budget(&contract.name, remaining)?;
            if remaining == 0 {
                break;
            }
        }
        Ok(())
    }

    /// Use the projection only with a proof for the current raw source. A
    /// restart or checkpoint can change the source identity, so compare the
    /// bounded physical samples before authorizing the archive again.
    pub(crate) fn visit_sealed_timeseries_points(
        &self,
        collection: &str,
        manager: &Arc<SegmentManager>,
        snapshot: &SnapshotContext,
        visit: &mut impl FnMut(&TimeSeriesData),
    ) -> RedDBResult<bool> {
        if manager.count() > MAX_SEALED_SAMPLES
            || self.inner.db.options().mode != crate::StorageMode::Persistent
            || self.vcs_is_versioned(collection)?
        {
            return Ok(false);
        }
        let store = self.db().store();
        if store.pager().is_none() {
            return Ok(false);
        }
        let _publication = store.vault_publication_lock.lock();
        let Some(_scratch) = self.try_reserve_query_buffer(SEAL_SCRATCH_BYTES) else {
            return Ok(false);
        };
        let cached = self
            .inner
            .sealed_series
            .read()
            .get(collection)
            .filter(|cached| cached.source.matches(manager))
            .map(|cached| cached.verified.clone());
        let samples = if let Some(location) = cached {
            location.and_then(|verified| {
                let samples = self
                    .read_sealed_archive(collection, &verified.location)?
                    .decode()?;
                Some((verified, samples))
            })
        } else {
            let source = SealedSource::capture(manager);
            let archive = self
                .load_sealed_archive(collection)
                .filter(|(_, archive)| archive.sample_count == manager.count());
            let verified = archive.and_then(|(location, archive)| {
                let decoded = archive.decode()?;
                let raw = collect_scalar_samples(manager).ok()??;
                let order = sample_order(&decoded, &raw)?;
                source
                    .matches(manager)
                    .then_some((Arc::new(VerifiedArchive { location, order }), decoded))
            });
            self.inner.sealed_series.write().insert(
                collection.to_owned(),
                CachedSealedSeries {
                    source,
                    verified: verified.as_ref().map(|(archive, _)| Arc::clone(archive)),
                },
            );
            verified
        };
        drop(_publication);
        let Some((verified, samples)) = samples else {
            return Ok(false);
        };
        for &position in &verified.order {
            let sample = &samples[usize::from(position)];
            if visibility_check(snapshot, sample.xmin, 0) {
                visit(&sample.to_point());
            }
        }
        Ok(true)
    }
}

fn sample_order(decoded: &[SealedSample], source: &[SealedSample]) -> Option<Vec<u16>> {
    if decoded.len() != source.len() {
        return None;
    }
    source
        .iter()
        .map(|sample| {
            let position = decoded
                .binary_search_by_key(&sample.entity_id, |candidate| candidate.entity_id)
                .ok()?;
            (&decoded[position] == sample)
                .then(|| u16::try_from(position).expect("bounded sample position"))
        })
        .collect()
}

fn collect_scalar_samples(manager: &SegmentManager) -> RedDBResult<Option<Vec<SealedSample>>> {
    if manager.count() > MAX_SEALED_SAMPLES {
        return Ok(None);
    }
    let mut samples = Vec::new();
    let mut bytes = 0_usize;
    let mut complete = true;
    manager.try_for_each_entity(usize::MAX, |entity| {
        let EntityData::TimeSeries(point) = &entity.data else {
            complete = false;
            return false;
        };
        bytes = bytes.saturating_add(crate::storage::unified::memory_size::entity_bytes(entity));
        if samples.len() == MAX_SEALED_SAMPLES
            || bytes > SEAL_SCRATCH_BYTES / 4
            || entity.xmax != 0
            || entity.branch_version().is_some()
            || !point.fields.is_empty()
        {
            complete = false;
            return false;
        }
        samples.push(SealedSample::from_point(
            point,
            entity.id.raw(),
            entity.xmin,
        ));
        true
    })?;
    Ok(complete.then_some(samples))
}
