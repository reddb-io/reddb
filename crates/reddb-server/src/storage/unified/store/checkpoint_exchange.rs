//! Take a part of a delta into its base while the writers run.
//!
//! The pages of the base and of its indexes are changed in memory, beside
//! their readers ([`StagedTree`]). With the writers stopped, the finished pages
//! only take the place of the old ones.
//!
//! What a piece writes was read from memory after the delta was listed. A row
//! that has changed since the list is left out, and belongs to the next delta:
//! the journal is asked after the row was read. A row that changes later than
//! that goes into the base as it was listed. It is resident, and a resident row
//! wins over the base.
//!
//! The pages belong to the ownership epoch of the delta's pieces. While they
//! are built the epoch is `Streaming`: a checkpoint that wants it asks for it,
//! and gets it after the rows at hand. New pages are on the list of the epoch
//! until they are part of a tree. Whoever takes the epoch over gives them back.

use std::collections::HashSet;
use std::time::{Duration, Instant};

use reddb_engine::storage::btree::staged::{StagedTree, TreeExchange};
use reddb_engine::storage::btree::BTreeError;
use reddb_engine::storage::collection_read::{CollectionRead, EncodedRecord, PagedCollection};
use reddb_engine::storage::metadata_codec::serialize_paged_entity_record_with_compression;

#[cfg(test)]
use super::checkpoint_cold_append::BEFORE_THE_TREES_CHANGE;
use super::checkpoint_cold_append::{classified_row, key_posting, posting};
use super::checkpoint_delta::{readers_leave, without_excluded_deletions};
use super::checkpoint_slices::{ChangedSince, ListedDelta, SliceOutcome, READER_WAIT};
use super::checkpoint_wal::{CheckpointWalReader, WalRowReference};
use super::commit::StoreCommitCoordinator;
use super::secondary_index::{SecondaryIndexIdentity, SecondaryIndexProjector};
use super::*;
use crate::storage::unified::segment::CHECKPOINT_MUTATIONS_MAX;

/// Rows read and staged between two looks at who wants the epoch.
const CHUNK_ROWS: usize = 128;
const PIECE_BYTES: usize = 32 * 1024 * 1024;
#[cfg(not(test))]
const PIECE_ROWS: usize = 16_384;
/// A test runs statements between many pieces of a short delta.
#[cfg(test)]
const PIECE_ROWS: usize = 256;
/// A published row above this is left to the checkpoint.
const OLD_ROW_BYTES_MAX: usize = 1024 * 1024;

#[cfg(test)]
thread_local! {
    /// Run after some rows of a piece, with nothing held but the epoch.
    pub(super) static WHILE_A_PIECE_IS_BUILT: std::cell::RefCell<Option<Box<dyn FnMut()>>> =
        const { std::cell::RefCell::new(None) };
}

/// Why a piece was not built.
enum Halt {
    /// Another checkpoint wants the epoch: build it again.
    Lost,
    /// The checkpoint has to do the rest its own way.
    Stopped(&'static str),
    Failed(StoreError),
}

impl From<StoreError> for Halt {
    fn from(error: StoreError) -> Self {
        Self::Failed(error)
    }
}

impl From<BTreeError> for Halt {
    fn from(error: BTreeError) -> Self {
        Self::Failed(tree_error(error))
    }
}

impl From<std::io::Error> for Halt {
    fn from(error: std::io::Error) -> Self {
        Self::Failed(StoreError::Io(error))
    }
}

fn tree_error(error: BTreeError) -> StoreError {
    StoreError::Io(std::io::Error::other(error.to_string()))
}

struct BaseIndex {
    name: String,
    identity: SecondaryIndexIdentity,
    projector: Arc<dyn SecondaryIndexProjector>,
    tree: Arc<BTree>,
}

/// The published trees of a collection.
struct BaseTrees {
    data: Arc<BTree>,
    keys: Arc<BTree>,
    keys_cover_all: bool,
    indexes: Vec<BaseIndex>,
}

/// Entries that leave an index and that come into it.
#[derive(Default)]
struct EntryChanges {
    removed: Vec<Vec<u8>>,
    added: Vec<(Vec<u8>, Vec<u8>)>,
}

impl EntryChanges {
    fn replace(&mut self, before: Option<Vec<u8>>, after: Option<Vec<u8>>) {
        if before != after {
            self.removed.extend(before);
            self.added.extend(after.map(|key| (key, Vec::new())));
        }
    }

    fn apply(mut self, tree: &StagedTree<Pager>) -> Result<(), Halt> {
        const MISMATCH: Halt = Halt::Stopped("an index entry does not match its row");
        if self.removed.is_empty() && self.added.is_empty() {
            return Ok(());
        }
        self.removed.sort_unstable();
        self.added.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        let mut probe = tree.sorted_probe();
        for (key, _) in &self.added {
            if probe.contains(key)? {
                return Err(MISMATCH);
            }
        }
        drop(probe);
        let removed: Vec<&[u8]> = self.removed.iter().map(Vec::as_slice).collect();
        if tree.change_sorted(&removed, &self.added)? {
            Ok(())
        } else {
            Err(MISMATCH)
        }
    }
}

/// A row as the base gets it.
struct RowImage {
    value: Vec<u8>,
    key: Option<Vec<u8>>,
    entries: Vec<Option<Vec<u8>>>,
    /// The bytes of which one is in the WAL.
    proofs: Vec<Vec<u8>>,
    /// An open transaction deleted it: it comes again.
    comes_again: bool,
}

enum RowRead {
    Image(RowImage),
    /// Inserted by a transaction that is still open.
    Pending,
    Missing,
}

/// The trees of a base with the changes of one piece over them.
struct StagedTrees {
    data: StagedTree<Pager>,
    keys: StagedTree<Pager>,
    indexes: Vec<StagedTree<Pager>>,
}

impl StagedTrees {
    fn over(base: &BaseTrees) -> Result<Self, BTreeError> {
        Ok(Self {
            data: base.data.stage()?,
            keys: base.keys.stage()?,
            indexes: base
                .indexes
                .iter()
                .map(|index| index.tree.stage())
                .collect::<Result<_, _>>()?,
        })
    }

    fn all(&self) -> impl Iterator<Item = &StagedTree<Pager>> {
        [&self.data, &self.keys].into_iter().chain(&self.indexes)
    }

    fn into_all(self) -> impl Iterator<Item = StagedTree<Pager>> {
        [self.data, self.keys].into_iter().chain(self.indexes)
    }
}

/// Finished pages for a part of a delta.
pub(super) struct Piece {
    epoch: u64,
    /// The data tree, the key index and the other indexes, in this order.
    /// Taken by the exchange.
    trees: Vec<TreeExchange>,
    indexes: Vec<(String, SecondaryIndexIdentity)>,
    new_pages: HashSet<u32>,
    /// Rows whose removal from the base is in this piece.
    removed: Vec<EntityId>,
    comes_again: Vec<EntityId>,
    base_rows_added: u64,
    base_rows_removed: u64,
    xid_high_water_mark: u64,
    /// The first row of the delta behind this piece.
    pub(super) end: usize,
    /// Pages the exchange puts in place.
    pub(super) pages: usize,
}

pub(super) enum Build {
    Finished(Piece),
    /// Another checkpoint took the epoch.
    Lost,
    Stopped(&'static str),
}

/// The pages under construction, and their epoch until they are finished.
struct Streaming<'a> {
    store: &'a UnifiedStore,
    pager: &'a Pager,
    epoch: u64,
    pages: Vec<u32>,
    /// Nobody knows which pages were taken.
    interrupted: bool,
}

impl Drop for Streaming<'_> {
    fn drop(&mut self) {
        let deltas = &self.store.volume_deltas;
        if self.interrupted {
            self.pager.fence_interrupted_ownership();
            deltas.fail_prewrite_streaming(self.epoch);
        } else {
            deltas.finish_prewrite_streaming(self.epoch, std::mem::take(&mut self.pages));
        }
    }
}

struct InterruptedOwnership<'a> {
    pager: &'a Pager,
    active: bool,
}

impl Drop for InterruptedOwnership<'_> {
    fn drop(&mut self) {
        if self.active {
            self.pager.fence_interrupted_ownership();
        }
    }
}

impl UnifiedStore {
    /// The epoch of this delta's pieces, `Streaming` for this thread. A new one
    /// if a checkpoint took the last one.
    fn stream_pages<'a>(
        &'a self,
        pager: &'a Pager,
        commit: &StoreCommitCoordinator,
    ) -> Result<Result<Streaming<'a>, &'static str>, StoreError> {
        let streaming = |epoch, pages| Streaming {
            store: self,
            pager,
            epoch,
            pages,
            interrupted: false,
        };
        if let Some((epoch, pages)) = self.volume_deltas.resume_prewrite_streaming() {
            return Ok(Ok(streaming(epoch, pages)));
        }
        commit.sync_pending().map_err(StoreError::Io)?;
        commit.force_sync().map_err(StoreError::Io)?;
        let _publication = self.lock_publication_for_pages();
        if !self.count_builds.read().is_empty() {
            return Ok(Err("a projection is being built"));
        }
        let ready = self.volume_deltas.take_ready_prewrite_waiting()?;
        let _ownership = pager.lock_ownership_mutations();
        let mut interrupted = InterruptedOwnership {
            pager,
            active: ready.is_some(),
        };
        let active = self.ownership_active_epoch.load(Ordering::Acquire);
        let (epoch, pages) = match ready {
            Some((epoch, pages)) if epoch == active => (epoch, pages),
            Some(_) => {
                return Err(StoreError::Io(std::io::Error::other(
                    "the ownership epoch of a delta's pieces is no longer active",
                )))
            }
            None if active == 0 => {
                commit.sync_pending().map_err(StoreError::Io)?;
                commit.force_sync().map_err(StoreError::Io)?;
                let epoch = commit
                    .next_page_ownership_epoch(self)
                    .map_err(StoreError::Io)?;
                commit
                    .begin_page_ownership_epoch(self, epoch)
                    .map_err(StoreError::Io)?;
                (epoch, Vec::new())
            }
            None => return Ok(Err("another ownership epoch is active")),
        };
        let begun = self.volume_deltas.begin_prewrite_streaming(epoch);
        debug_assert!(begun, "the publication lock keeps other epochs out");
        interrupted.active = false;
        Ok(Ok(streaming(epoch, pages)))
    }

    /// Build the pages of the next rows of `delta`, from `begin` on, with
    /// nothing stopped. About `pages_max` published pages change.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn build_piece(
        &self,
        pager: &Pager,
        commit: &StoreCommitCoordinator,
        name: &str,
        manager: &Arc<SegmentManager>,
        delta: &ListedDelta,
        begin: usize,
        pages_max: usize,
        changed: &mut ChangedSince,
    ) -> Result<Build, StoreError> {
        let mut streaming = match self.stream_pages(pager, commit)? {
            Ok(streaming) => streaming,
            Err(reason) => return Ok(Build::Stopped(reason)),
        };
        let base = match self.base_trees(name) {
            Ok(base) => base,
            Err(reason) => return Ok(Build::Stopped(reason)),
        };
        let staged = StagedTrees::over(&base).map_err(tree_error)?;
        // From here on an error can leave pages that no list names.
        streaming.interrupted = true;
        let mut piece = Piece {
            epoch: streaming.epoch,
            trees: Vec::new(),
            indexes: base
                .indexes
                .iter()
                .map(|index| (index.name.clone(), index.identity.clone()))
                .collect(),
            new_pages: HashSet::new(),
            removed: Vec::new(),
            comes_again: Vec::new(),
            base_rows_added: 0,
            base_rows_removed: 0,
            xid_high_water_mark: 0,
            end: begin,
            pages: 0,
        };
        let filled = self.fill_piece(
            name, manager, delta, pages_max, &base, &staged, &mut piece, changed,
        );
        // An exchange counts the owners of the trees.
        drop(base);
        if let Err(halt) = filled {
            for tree in staged.into_all() {
                tree.discard().map_err(tree_error)?;
            }
            streaming.interrupted = false;
            return match halt {
                Halt::Lost => Ok(Build::Lost),
                Halt::Stopped(reason) => Ok(Build::Stopped(reason)),
                Halt::Failed(error) => Err(error),
            };
        }
        for tree in staged.into_all() {
            let change = tree.finish().map_err(tree_error)?;
            piece.pages += change.changed_pages() + change.added_pages();
            piece.new_pages.extend(change.new_pages());
            piece.trees.push(change);
        }
        streaming.pages.extend(piece.new_pages.iter().copied());
        streaming.interrupted = false;
        Ok(Build::Finished(piece))
    }

    fn base_trees(&self, name: &str) -> Result<BaseTrees, &'static str> {
        let trees = self.btree_indices.read();
        let Some(data) = trees
            .get(name)
            .filter(|tree| tree.has_page_proofs() && tree.root_page_id() != 0)
        else {
            return Err("the collection has no tree");
        };
        let generations = self.key_indices.read();
        let Some(keys) = generations.get(name).filter(|keys| {
            keys.source.ptr_eq(&Arc::downgrade(data)) && keys.tree.has_page_proofs()
        }) else {
            return Err("the key index was built from another data tree");
        };
        let declared = self.secondary_index_specs.read();
        let specs = declared.get(name);
        if keys.secondary.len() != specs.map_or(0, |specs| specs.len()) {
            return Err("the published indexes are not the declared ones");
        }
        let mut indexes = Vec::with_capacity(keys.secondary.len());
        for (index, published) in &keys.secondary {
            let Some(spec) = specs
                .and_then(|specs| specs.get(index))
                .filter(|spec| spec.identity == published.identity)
            else {
                return Err("an index gets a new identity");
            };
            if !published.tree.has_page_proofs() {
                return Err("an index has no page proofs");
            }
            indexes.push(BaseIndex {
                name: index.clone(),
                identity: published.identity.clone(),
                projector: Arc::clone(&spec.projector),
                tree: Arc::clone(&published.tree),
            });
        }
        Ok(BaseTrees {
            data: Arc::clone(data),
            keys: Arc::clone(&keys.tree),
            keys_cover_all: keys.indexed,
            indexes,
        })
    }

    #[allow(clippy::too_many_arguments)]
    fn fill_piece(
        &self,
        name: &str,
        manager: &Arc<SegmentManager>,
        delta: &ListedDelta,
        pages_max: usize,
        base: &BaseTrees,
        staged: &StagedTrees,
        piece: &mut Piece,
        changed: &mut ChangedSince,
    ) -> Result<(), Halt> {
        let dense_rows = self.dense_checkpoint_rows(name);
        // Nothing keeps the WAL from being cut meanwhile.
        let mut wal = CheckpointWalReader::new(self, true);
        let mut published = base.data.sorted_probe();
        let begin = piece.end;
        while piece.end < delta.rows.len() && piece.end - begin < PIECE_ROWS {
            if self.volume_deltas.is_prewrite_cancel_requested(piece.epoch) {
                return Err(Halt::Lost);
            }
            let end = delta.rows.len().min(piece.end + CHUNK_ROWS);
            let ids: Vec<EntityId> = delta.rows[piece.end..end]
                .iter()
                .filter(|id| !changed.rows.contains(id))
                .copied()
                .collect();
            piece.end = end;

            // First the open transactions, then what is in the WAL, then the
            // rows, and the journal last. A row that changes meanwhile is in
            // the journal, also one that a later transaction changes.
            let excluded = self
                .snapshot_manager
                .get()
                .map_or_else(Default::default, |snapshots| {
                    snapshots.checkpoint_projection_state().1
                });
            let pending_vault: Vec<bool> = {
                let pending = self.pending_vault_versions.read();
                ids.iter().map(|id| pending.contains(id)).collect()
            };
            let records: Vec<(Option<Vec<u8>>, Option<WalRowReference>)> = {
                let retained = self.checkpoint_durable_rows.read();
                let cached = retained.has_cached_rows();
                ids.iter()
                    .map(|&id| {
                        let row = cached.then(|| retained.get_cached_row(name, id)).flatten();
                        (row.cloned(), retained.get_reference(name, id))
                    })
                    .collect()
            };
            let mut rows = Vec::with_capacity(ids.len());
            for (&id, (cached, reference)) in ids.iter().zip(records) {
                // RER1 omits the reference vocabulary. Both plain and paged
                // writers can produce it, with different encodings of the body.
                let plain = reference.map_or_else(
                    || {
                        cached.as_ref().is_some_and(|bytes| {
                            reddb_file::NativeEntityRecordFrame::has_plain_header(bytes)
                        })
                    },
                    |reference| reference.plain_record,
                );
                let row = self.read_row(
                    manager,
                    id,
                    base,
                    &excluded,
                    dense_rows.as_ref(),
                    plain,
                    &mut piece.xid_high_water_mark,
                );
                let taken_out = manager.backing_row_is_removed(id);
                rows.push((id, row, taken_out, cached, reference));
            }
            let revisions = manager.checkpoint_revisions();
            let Some(newer) = manager.checkpoint_mutations_since(&changed.revisions) else {
                return Err(Halt::Stopped("the mutation journal starts anew"));
            };
            changed.rows.extend(newer);
            changed.revisions = revisions;

            let mut upserts = Vec::with_capacity(rows.len());
            let mut inserts_only = true;
            let mut deletes = Vec::new();
            let mut keys = EntryChanges::default();
            let mut entries: Vec<EntryChanges> = Vec::new();
            entries.resize_with(base.indexes.len(), EntryChanges::default);
            for ((id, row, taken_out, cached, reference), pending) in
                rows.into_iter().zip(pending_vault)
            {
                if changed.rows.contains(&id) {
                    continue;
                }
                if pending {
                    return Err(Halt::Stopped("a vault version of a row is pending"));
                }
                let bytes = match published.get(&id.raw().to_be_bytes(), OLD_ROW_BYTES_MAX) {
                    Ok(bytes) => bytes,
                    Err(BTreeError::ReadLimitExceeded { .. }) => {
                        return Err(Halt::Stopped("a published row is over 1 MiB"))
                    }
                    Err(error) => return Err(error.into()),
                };
                let old = match &bytes {
                    Some(bytes) => Some(self.published_row(id, bytes)?),
                    None => None,
                };
                let image = match row? {
                    // The base answers for the row again once its mark is gone,
                    // and the exchange takes only the marks of removed rows.
                    RowRead::Image(_) if taken_out => {
                        return Err(Halt::Stopped("a row was removed and is there again"))
                    }
                    RowRead::Image(image) => Some(image),
                    RowRead::Pending if old.is_none() => {
                        piece.comes_again.push(id);
                        continue;
                    }
                    RowRead::Pending => {
                        return Err(Halt::Stopped("a row of an open transaction is published"))
                    }
                    RowRead::Missing if taken_out => None,
                    // Removed, and taken out of the base before.
                    RowRead::Missing if old.is_none() => continue,
                    RowRead::Missing => {
                        return Err(Halt::Stopped("a removed row is still published"))
                    }
                };
                let (after_key, after_entries) = match image {
                    None => {
                        if old.is_some() {
                            deletes.push(id.raw().to_be_bytes());
                            piece.base_rows_removed += 1;
                        }
                        piece.removed.push(id);
                        (None, vec![None; base.indexes.len()])
                    }
                    Some(image) => {
                        if bytes.as_ref() != Some(&image.value) {
                            match in_the_wal(&image.proofs, cached.as_ref(), reference, &mut wal)? {
                                Some(true) => {}
                                Some(false) => {
                                    return Err(Halt::Stopped(
                                        "a changed row differs from its WAL record",
                                    ))
                                }
                                None => {
                                    return Err(Halt::Stopped(
                                        "a changed row has no retained WAL record",
                                    ))
                                }
                            }
                            inserts_only &= bytes.is_none();
                            piece.base_rows_added += u64::from(bytes.is_none());
                            upserts.push((id.raw().to_be_bytes().to_vec(), image.value));
                        }
                        if image.comes_again {
                            piece.comes_again.push(id);
                        }
                        (image.key, image.entries)
                    }
                };
                let before_key = old.as_ref().and_then(key_posting);
                if before_key != after_key && !base.keys_cover_all {
                    return Err(Halt::Stopped(
                        "the collection has rows its key index does not cover",
                    ));
                }
                keys.replace(before_key, after_key);
                for ((index, changes), after) in
                    base.indexes.iter().zip(&mut entries).zip(after_entries)
                {
                    let before = match &old {
                        Some(row) => posting(index.projector.as_ref(), row)?,
                        None => None,
                    };
                    changes.replace(before, after);
                }
            }

            // As in the checkpoint: the probe proved these keys absent, and a
            // bulk insertion takes one descent for a leaf.
            if inserts_only && upserts.len() > 1 {
                staged.data.bulk_insert_sorted(&upserts)?;
            } else {
                staged.data.upsert_batch_sorted(&upserts)?;
            }
            let deletes: Vec<&[u8]> = deletes.iter().map(|key| key.as_slice()).collect();
            if !staged.data.change_sorted(&deletes, &[])? {
                return Err(Halt::Stopped("a published row disappeared"));
            }
            keys.apply(&staged.keys)?;
            for (changes, tree) in entries.into_iter().zip(&staged.indexes) {
                changes.apply(tree)?;
            }
            let (pages, bytes) = staged.all().fold((0, 0), |(pages, bytes), tree| {
                (pages + tree.changed_pages(), bytes + tree.bytes())
            });
            #[cfg(test)]
            WHILE_A_PIECE_IS_BUILT.with(|hook| {
                if let Some(hook) = hook.borrow_mut().as_mut() {
                    hook();
                }
            });
            if pages >= pages_max || bytes >= PIECE_BYTES {
                break;
            }
        }
        Ok(())
    }

    fn published_row(&self, id: EntityId, bytes: &[u8]) -> Result<UnifiedEntity, Halt> {
        let record = EncodedRecord {
            id,
            bytes: bytes.to_vec(),
        };
        match record.decode_with_budget(self.format_version(), OLD_ROW_BYTES_MAX) {
            Ok((row, _)) if classified_row(&row) => Ok(row),
            Ok(_) => Err(Halt::Stopped("a published row is not classified")),
            Err(StoreError::ReadLimitExceeded { .. }) => {
                Err(Halt::Stopped("a published row is over 1 MiB"))
            }
            Err(error) => Err(error.into()),
        }
    }

    /// The row as the base gets it, from one look at it.
    #[allow(clippy::too_many_arguments)]
    fn read_row(
        &self,
        manager: &SegmentManager,
        id: EntityId,
        base: &BaseTrees,
        excluded: &HashSet<u64>,
        dense_rows: Option<&DenseCheckpointRows>,
        plain: bool,
        xid_high_water_mark: &mut u64,
    ) -> Result<RowRead, Halt> {
        let version = self.format_version();
        let metadata = manager.get_metadata(id);
        let read = manager.get_with(id, |row| -> Result<RowRead, Halt> {
            *xid_high_water_mark = (*xid_high_water_mark).max(row.max_transaction_id());
            if !classified_row(row) {
                return Err(Halt::Stopped("a changed row is not classified"));
            }
            if excluded.contains(&row.xmin) {
                return Ok(RowRead::Pending);
            }
            let record = |row: &UnifiedEntity| {
                if plain {
                    reddb_engine::storage::metadata_codec::serialize_entity_record(
                        row,
                        metadata.as_ref(),
                        version,
                    )
                } else {
                    Self::serialize_entity_record(row, metadata.as_ref(), version)
                }
            };
            let raw = record(row);
            let normalized = without_excluded_deletions(row, excluded);
            // WAL proofs compare the canonical bytes. Only the base may use
            // the replica's denser encoding.
            let compression = dense_rows.and_then(|select| select(row));
            let paged = |row: &UnifiedEntity| {
                serialize_paged_entity_record_with_compression(
                    row,
                    metadata.as_ref(),
                    version,
                    compression,
                )
            };
            let value = match &normalized {
                Some(row) => paged(row),
                None if plain || compression.is_some() => paged(row),
                None => raw.clone(),
            };
            // An open transaction writes its deletions to the WAL when it
            // commits: until then the last record is the row without them.
            let mut proofs: Vec<Vec<u8>> = normalized.iter().map(&record).collect();
            if plain && compression.is_none() {
                proofs.push(value.clone());
            }
            proofs.push(raw);
            let image = normalized.as_ref().unwrap_or(row);
            Ok(RowRead::Image(RowImage {
                value,
                key: key_posting(image),
                entries: base
                    .indexes
                    .iter()
                    .map(|index| posting(index.projector.as_ref(), image))
                    .collect::<Result<_, _>>()?,
                proofs,
                comes_again: normalized.is_some(),
            }))
        });
        read.unwrap_or(Ok(RowRead::Missing))
    }

    /// Put the pages of a piece in the place of the old ones, with the writers
    /// stopped. A piece that a reader keeps out can come again.
    pub(super) fn exchange_piece(
        &self,
        pager: &Pager,
        name: &str,
        manager: &Arc<SegmentManager>,
        delta: &ListedDelta,
        piece: &mut Piece,
        held: &mut Duration,
    ) -> Result<SliceOutcome, StoreError> {
        // The locks in the checkpoint's order.
        let _publication = self.lock_publication_for_pages();
        let started = Instant::now();
        let pending_vault = self.pending_vault_versions.read();
        if !self.count_builds.read().is_empty() {
            return Ok(SliceOutcome::Stopped("a projection is being built"));
        }
        let Some((epoch, mut pages)) = self.volume_deltas.take_ready_prewrite_waiting()? else {
            return Ok(SliceOutcome::Lost);
        };
        let _ownership = pager.lock_ownership_mutations();
        let mut interrupted = InterruptedOwnership {
            pager,
            active: true,
        };
        if self.ownership_active_epoch.load(Ordering::Acquire) != epoch {
            return Err(StoreError::Io(std::io::Error::other(
                "the ownership epoch of a delta's pieces is no longer active",
            )));
        }
        let outcome = if epoch == piece.epoch {
            self.exchange_trees(name, manager, delta, piece, &pending_vault)?
        } else {
            SliceOutcome::Lost
        };
        if matches!(outcome, SliceOutcome::Written(_)) {
            pages.retain(|page| !piece.new_pages.contains(page));
        }
        #[cfg(test)]
        if super::impl_pages::checkpoint_kill_is_armed("exchange") {
            pager.flush_some_dirty(3).expect("a part of the pages");
            super::impl_pages::checkpoint_kill_point("exchange");
        }
        let resumed = self.volume_deltas.begin_prewrite_streaming(epoch);
        debug_assert!(resumed, "the publication lock keeps other epochs out");
        self.volume_deltas.finish_prewrite_streaming(epoch, pages);
        interrupted.active = false;
        *held = started.elapsed();
        Ok(outcome)
    }

    fn exchange_trees(
        &self,
        name: &str,
        manager: &Arc<SegmentManager>,
        delta: &ListedDelta,
        piece: &mut Piece,
        pending_vault: &HashSet<EntityId>,
    ) -> Result<SliceOutcome, StoreError> {
        let (_, excluded, untracked_visibility_revision) = self.snapshot_manager.get().map_or_else(
            || (0, Default::default(), 0),
            |snapshots| snapshots.checkpoint_projection_state(),
        );
        // Only a whole copy leaves out references to a hidden record.
        if !self
            .resident
            .snapshot_excluded_graph_ids(pending_vault, &excluded)
            .is_empty()
        {
            return Ok(SliceOutcome::Stopped("a graph record is hidden"));
        }
        // For writing, as in a checkpoint: a lookup of an index takes no other
        // lock, and must not walk a tree whose pages move.
        let trees = self.btree_indices.write();
        let Some(tree) = trees.get(name) else {
            return Ok(SliceOutcome::Stopped("the collection has no tree"));
        };
        let versions = self.checkpoint_versions.read();
        let Some(previous) = versions
            .get(name)
            .filter(|version| delta.starts_from(version, manager))
        else {
            return Ok(SliceOutcome::Stopped("another checkpoint took the delta"));
        };
        if *previous.pending_vault != *pending_vault {
            return Ok(SliceOutcome::Stopped("the vault rows changed"));
        }
        if previous.untracked_visibility_revision != untracked_visibility_revision
            || previous.format_version != self.format_version()
        {
            return Ok(SliceOutcome::Stopped("untracked visibility changed"));
        }
        let generations = self.key_indices.read();
        let Some(keys) = generations.get(name) else {
            return Ok(SliceOutcome::Stopped(
                "the collection has no published key index",
            ));
        };
        let declared = self.secondary_index_specs.read();
        if keys.secondary.len() != piece.indexes.len()
            || declared.get(name).map_or(0, |specs| specs.len()) != piece.indexes.len()
            || !keys
                .secondary
                .iter()
                .zip(&piece.indexes)
                .all(|((name, index), built)| *name == built.0 && index.identity == built.1)
        {
            return Ok(SliceOutcome::Stopped("the indexes changed"));
        }
        let root = tree.root_page_id();
        let Some(base_rows) = manager.backing_count_at_root(root) else {
            return Ok(SliceOutcome::Stopped("the base has another root"));
        };
        let Some(rows) = (base_rows + piece.base_rows_added).checked_sub(piece.base_rows_removed)
        else {
            return Ok(SliceOutcome::Stopped(
                "a piece removes more rows than the base has",
            ));
        };
        let removed_rows = std::mem::take(&mut piece.removed);
        let outcome = manager.try_with_unshared_backing_slice_within(
            root,
            CHECKPOINT_MUTATIONS_MAX,
            READER_WAIT,
            // Only the marks of the rows this piece takes out of the base. One
            // of a row that it writes came after the row was read, and stays.
            &removed_rows,
            |source, removed| {
                let exchanged = self.exchange_with_base(
                    name,
                    tree,
                    keys,
                    piece,
                    source,
                    &removed_rows,
                    removed,
                );
                let published = matches!(exchanged, Ok(SliceOutcome::Written(_))).then(|| {
                    let now = tree.root_page_id();
                    if let Some(summary) = self.recovery_xid_summary.write().as_mut() {
                        if summary.roots.get(name) == Some(&root) {
                            summary.high_water_mark =
                                summary.high_water_mark.max(piece.xid_high_water_mark);
                            summary.roots.insert(name.to_owned(), now);
                        }
                    }
                    (now, rows)
                });
                (exchanged, published)
            },
        );
        piece.removed = removed_rows;
        outcome.unwrap_or_else(|| {
            let refusal = manager.backing_delta_refusal(root, CHECKPOINT_MUTATIONS_MAX);
            Ok(if refusal.is_reader() {
                SliceOutcome::Refused
            } else {
                SliceOutcome::Stopped(refusal.reason())
            })
        })
    }

    #[allow(clippy::too_many_arguments)]
    #[cfg_attr(not(test), allow(unused_variables))]
    fn exchange_with_base(
        &self,
        name: &str,
        tree: &Arc<BTree>,
        keys: &PublishedKeyIndex,
        piece: &mut Piece,
        source: &dyn CollectionRead,
        removed_rows: &[EntityId],
        removed: &HashSet<EntityId>,
    ) -> Result<SliceOutcome, StoreError> {
        // The store and the base each own the data tree and the key index.
        let read = |tree: &Arc<BTree>, owners: usize| {
            Arc::strong_count(tree) != owners || tree.has_retirement_readers()
        };
        if read(tree, 2) || read(&keys.tree, 2) {
            return Ok(SliceOutcome::Refused);
        }
        if !PagedCollection::with_key_index(Arc::clone(tree), Arc::clone(&keys.tree))
            .shares_trees_with(source)
        {
            return Ok(SliceOutcome::Stopped(
                "the base was not built from the published key index",
            ));
        }
        if removed_rows.iter().any(|id| !removed.contains(id)) {
            return Ok(SliceOutcome::Stopped("a removed row is there again"));
        }
        #[cfg(test)]
        if let Some((table, hook)) = BEFORE_THE_TREES_CHANGE.take() {
            if table == name {
                hook();
            } else {
                BEFORE_THE_TREES_CHANGE.set(Some((table, hook)));
            }
        }
        // A lookup that began before may still come for an index tree. No other
        // one can: the base has a new revision, and the map of the trees is
        // locked.
        // Pairs with the fence between `upgrade` and the second look at the
        // revision in `RuntimeHashIndex`.
        std::sync::atomic::fence(Ordering::SeqCst);
        if !readers_leave(READER_WAIT, || {
            keys.secondary.values().any(|index| read(&index.tree, 1))
        }) {
            return Ok(SliceOutcome::Refused);
        }
        let trees = [tree, &keys.tree]
            .into_iter()
            .chain(keys.secondary.values().map(|index| &index.tree));
        for (tree, change) in trees.zip(std::mem::take(&mut piece.trees)) {
            if !change.is_empty() && !tree.exchange(change).map_err(tree_error)? {
                return Err(StoreError::Serialization(
                    "a published tree changed while its pages were built".into(),
                ));
            }
        }
        Ok(SliceOutcome::Written(std::mem::take(
            &mut piece.comes_again,
        )))
    }
}

/// Whether one of `proofs` is the record of the row in the WAL. `None` if no
/// record of the row is known.
fn in_the_wal(
    proofs: &[Vec<u8>],
    cached: Option<&Vec<u8>>,
    reference: Option<WalRowReference>,
    wal: &mut CheckpointWalReader<'_>,
) -> Result<Option<bool>, Halt> {
    if cached.is_some_and(|cached| proofs.contains(cached)) {
        return Ok(Some(true));
    }
    let Some(reference) = reference else {
        return Ok(None);
    };
    for bytes in proofs {
        if wal.checkpoint_row_matches(reference, bytes)? {
            return Ok(Some(true));
        }
    }
    Ok(Some(false))
}
