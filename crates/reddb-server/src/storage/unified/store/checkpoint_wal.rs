//! Exact checkpoint proofs backed by the existing durable WAL, without retaining payloads.
use super::*;

pub(super) const ROW_REFERENCES_MAX: usize = 8192;
const REFERENCE_BATCH_BYTES_MAX: usize = 8 * 1024 * 1024;

/// Both inline (0) and vocabulary-backed (6) table names encode a table row.
/// Only the ID and kind are needed here. Publication compares the full image.
pub(super) fn table_row_id(entity: &[u8]) -> std::io::Result<Option<EntityId>> {
    let mut position = 0;
    let id = read_varu64(entity, &mut position).map_err(|_| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "invalid checkpoint WAL entity ID",
        )
    })?;
    Ok(matches!(entity.get(position), Some(0 | 6)).then(|| EntityId::new(id)))
}

#[derive(Clone, Copy)]
pub(super) struct WalRowReference {
    pub(super) generation: u64,
    pub(super) offset: u64,
    pub(super) length: u32,
    pub(super) checksum: u32,
}

pub(super) struct CheckpointWalRow {
    collection: String,
    id: EntityId,
    reference: WalRowReference,
}

#[derive(Default)]
pub(super) struct CheckpointWalBatch {
    rows: Vec<CheckpointWalRow>,
    bytes: usize,
    incomplete: bool,
}

impl CheckpointWalBatch {
    pub(super) fn encode(
        tx_id: u64,
        actions: &[Vec<u8>],
        generation: u64,
    ) -> std::io::Result<(Vec<u8>, Self)> {
        let mut batch = Self::default();
        if actions.len() > ROW_REFERENCES_MAX {
            batch.incomplete = true;
        }
        let bytes = reddb_file::encode_main_wal_commit_batch_with_visitor(
            tx_id,
            actions,
            crate::storage::wal::record::WAL_DEFAULT_TERM,
            |action_offset, action| batch.visit_action(action_offset, action, generation),
        )?;
        Ok((bytes, batch))
    }

    /// Recover exact row references from the span and unmodified action bytes of
    /// a CRC-validated commit frame. The framing code derives each action's
    /// position from the length-prefixed suffix shared by both WAL versions.
    pub(super) fn replayed(
        span: std::ops::Range<u64>,
        actions: &[Vec<u8>],
        generation: u64,
    ) -> Self {
        const FRAME_BYTES_MAX: u64 = 64 * 1024 * 1024;
        let length = span.end.saturating_sub(span.start);
        if length == 0 || length > FRAME_BYTES_MAX {
            return Self::unknown();
        }
        let mut batch = Self::default();
        let visited = reddb_file::visit_main_wal_commit_batch_actions(
            length as usize,
            actions,
            |offset, action| batch.visit_action(offset, action, generation),
        );
        if visited.is_err() || batch.relocate(span.start).is_err() {
            return Self::unknown();
        }
        batch
    }

    /// A frame whose rows cannot be proven: forget what was known.
    pub(super) fn unknown() -> Self {
        Self {
            incomplete: true,
            ..Self::default()
        }
    }

    fn visit_action(
        &mut self,
        action_offset: u64,
        action: &[u8],
        generation: u64,
    ) -> std::io::Result<()> {
        if self.incomplete {
            return Ok(());
        }
        if let Some(record_count) = reddb_file::store_wal_entity_record_count(action) {
            if record_count == 0 {
                return Ok(());
            }
            if self.rows.len().saturating_add(record_count) > ROW_REFERENCES_MAX {
                self.rows.clear();
                self.incomplete = true;
                return Ok(());
            }
        }
        let batch = self;
        reddb_file::visit_store_wal_entity_records(action, |collection, offset, record| {
            if batch.incomplete {
                return Ok(());
            }
            let frame = reddb_file::decode_native_entity_record_frame(record).map_err(|error| {
                std::io::Error::new(std::io::ErrorKind::InvalidData, error.to_string())
            })?;
            let entity = frame.map_or(record, |frame| frame.entity);
            let Some(id) = table_row_id(entity)? else {
                return Ok(());
            };
            let bytes = collection.len().saturating_add(192);
            if batch.rows.len() == ROW_REFERENCES_MAX
                || batch.bytes.saturating_add(bytes) > REFERENCE_BATCH_BYTES_MAX
            {
                batch.rows.clear();
                batch.incomplete = true;
                return Ok(());
            }
            batch.rows.push(CheckpointWalRow {
                collection: collection.to_owned(),
                id,
                reference: WalRowReference {
                    generation,
                    offset: action_offset + offset as u64,
                    length: u32::try_from(record.len()).map_err(|_| {
                        std::io::Error::new(
                            std::io::ErrorKind::InvalidInput,
                            "WAL row length exceeds u32",
                        )
                    })?,
                    checksum: crc32fast::hash(record),
                },
            });
            batch.bytes += bytes;
            Ok(())
        })
    }

    pub(super) fn relocate(&mut self, start_lsn: u64) -> std::io::Result<()> {
        for row in &mut self.rows {
            row.reference.offset =
                row.reference.offset.checked_add(start_lsn).ok_or_else(|| {
                    std::io::Error::new(std::io::ErrorKind::InvalidInput, "WAL row offset overflow")
                })?;
        }
        Ok(())
    }
}

#[derive(Default)]
pub(super) struct WalRowReferences {
    rows: HashMap<(String, EntityId), WalRowReference>,
    bytes: usize,
}

impl WalRowReferences {
    /// Checked by cluster maintenance, never on the commit path. Count the
    /// latest physical record per row without reading the WAL. A quarter page per
    /// budgeted row gives an 8 MiB trigger at 2,048 rows and preserves the
    /// staggered first checkpoint across replicas.
    pub(super) fn reaches_cluster_delta(&self, row_limit: usize) -> bool {
        if self.rows.len() >= row_limit {
            return true;
        }
        let mut remaining = row_limit.saturating_mul(reddb_file::PAGED_PAGE_SIZE / 4);
        self.rows.values().any(|reference| {
            remaining = remaining.saturating_sub(reference.length as usize);
            remaining == 0
        })
    }

    pub(super) fn memory_bytes(&self) -> usize {
        self.bytes
    }

    pub(super) fn get(&self, collection: &str, id: EntityId) -> Option<WalRowReference> {
        self.rows.get(&(collection.to_owned(), id)).copied()
    }

    pub(super) fn remember(&mut self, batch: CheckpointWalBatch, limit: usize) {
        if batch.incomplete || self.bytes > limit {
            *self = Self::default();
            return;
        }
        for row in batch.rows {
            let key = (row.collection, row.id);
            let cost = key.0.len().saturating_add(192);
            if cost > limit {
                self.rows.remove(&key);
                self.recount();
                continue;
            }
            if !self.rows.contains_key(&key) && self.bytes.saturating_add(cost) > limit {
                self.rows.retain(|(name, _), _| name != &key.0);
                self.rows.shrink_to_fit();
                self.recount();
                if self.bytes.saturating_add(cost) > limit {
                    *self = Self::default();
                }
            }
            if self.rows.insert(key, row.reference).is_none() {
                self.bytes += cost;
            }
        }
    }

    /// Recovery cut an incomplete frame off the end of the WAL, which starts
    /// a new generation. Every row remembered so far was read from a complete
    /// frame before the cut, and none of them moved.
    pub(super) fn carry_past_tail_cut(&mut self, generation: u64) {
        for reference in self.rows.values_mut() {
            reference.generation = generation;
        }
    }

    /// Keep the references of `kept` collections only.
    pub(super) fn retain_collections(&mut self, kept: &std::collections::HashSet<&str>) {
        self.rows
            .retain(|(name, _), _| kept.contains(name.as_str()));
        self.rows.shrink_to_fit();
        self.recount();
    }

    fn recount(&mut self) {
        self.bytes = self
            .rows
            .keys()
            .map(|(name, _)| name.len().saturating_add(192))
            .sum();
    }
}

#[cfg(test)]
mod tests {
    use super::super::commit::{StoreCommitCoordinator, StoreWalAction};
    use super::*;

    fn action() -> (StoreWalAction, Vec<u8>) {
        let mut entity = UnifiedEntity::table_row(EntityId::new(7), "rows", 0, vec![]);
        entity.data = EntityData::Row(RowData::with_names(
            vec![Value::Integer(19)],
            vec!["n".into()],
        ));
        let record = UnifiedStore::serialize_entity_record(&entity, None, STORE_VERSION_V11);
        (
            StoreWalAction::UpsertEntityRecord {
                collection: "rows".into(),
                record: record.clone(),
            },
            record,
        )
    }

    #[test]
    fn cluster_delta_counts_distinct_rows_or_their_latest_record_bytes() {
        let batch = |id, length| CheckpointWalBatch {
            rows: vec![CheckpointWalRow {
                collection: "rows".into(),
                id: EntityId::new(id),
                reference: WalRowReference {
                    generation: 1,
                    offset: 0,
                    length,
                    checksum: 0,
                },
            }],
            ..Default::default()
        };
        let mut refs = WalRowReferences::default();
        let limit = 4096;
        refs.remember(batch(1, 100), limit);
        refs.remember(batch(2, 100), limit);
        assert!(!refs.reaches_cluster_delta(3));
        assert!(refs.reaches_cluster_delta(2));

        // Replacing a row changes the byte trigger without adding a row.
        let budget = 3 * 4096;
        refs.remember(batch(1, budget - 101), limit);
        assert!(!refs.reaches_cluster_delta(3));
        refs.remember(batch(1, budget - 100), limit);
        assert!(refs.reaches_cluster_delta(3));
        refs.remember(batch(1, 100), limit);
        assert!(!refs.reaches_cluster_delta(3));
    }

    #[test]
    fn replayed_references_cover_the_exact_bytes_in_current_and_legacy_commit_frames() {
        use crate::storage::wal::WalRecord;
        use reddb_file::{WAL_FILE_VERSION, WAL_FILE_VERSION_V2};
        use std::io::Cursor;

        let (action, record) = action();
        let actions = vec![
            StoreWalAction::CreateCollection {
                name: "rows".into(),
            }
            .encode(),
            action.encode(),
        ];
        let frame = reddb_file::MainWalRecordFrame::TxCommitBatch { tx_id: 1, actions };
        let current = reddb_file::encode_main_wal_record_frame(&frame, 1).expect("encode commit");
        for version in [WAL_FILE_VERSION, WAL_FILE_VERSION_V2] {
            let mut encoded = current.clone();
            if version == WAL_FILE_VERSION_V2 {
                encoded.truncate(encoded.len() - size_of::<u32>());
                // Version 2 has no term or ownership epoch after the type tag.
                encoded.drain(1..1 + 2 * size_of::<u64>());
                encoded.extend_from_slice(&crc32fast::hash(&encoded).to_le_bytes());
            }
            let start = 4096;
            let mut reader = Cursor::new(&encoded);
            let (_, WalRecord::TxCommitBatch { actions, .. }) =
                WalRecord::read_with_format_version(&mut reader, version)
                    .expect("validate commit CRC")
                    .expect("decode commit frame")
            else {
                panic!("expected a commit batch");
            };
            let batch = CheckpointWalBatch::replayed(start..start + reader.position(), &actions, 7);
            assert!(!batch.incomplete);
            assert_eq!(batch.rows.len(), 1);
            let reference = batch.rows[0].reference;
            assert_eq!(reference.generation, 7);
            let offset = usize::try_from(reference.offset - start).expect("offset in frame");
            assert_eq!(&encoded[offset..offset + reference.length as usize], record);
            assert_eq!(reference.checksum, crc32fast::hash(&record));
        }
    }

    #[test]
    fn reference_matches_committed_bytes_in_strict_and_grouped_modes() {
        for mode in [DurabilityMode::Strict, DurabilityMode::WalDurableGrouped] {
            let directory = tempfile::tempdir().unwrap();
            let coordinator = StoreCommitCoordinator::open(
                directory.path().join("rows.wal"),
                mode,
                crate::api::GroupCommitOptions::default(),
            )
            .unwrap();
            let (action, record) = action();
            let batch = coordinator.append_checkpoint_actions(&[action]).unwrap();
            assert_eq!(batch.rows.len(), 1);
            let reference = batch.rows[0].reference;
            assert!(coordinator
                .checkpoint_row_matches(reference, &record)
                .unwrap());
            let mut changed = record.clone();
            *changed.last_mut().unwrap() ^= 1;
            assert!(!coordinator
                .checkpoint_row_matches(reference, &changed)
                .unwrap());
        }
    }

    #[test]
    fn truncation_invalidates_proofs_even_when_identical_bytes_reuse_the_lsn() {
        let directory = tempfile::tempdir().unwrap();
        let coordinator = StoreCommitCoordinator::open(
            directory.path().join("rows.wal"),
            DurabilityMode::Strict,
            crate::api::GroupCommitOptions::default(),
        )
        .unwrap();
        let (action, record) = action();
        let old = coordinator
            .append_checkpoint_actions(std::slice::from_ref(&action))
            .unwrap();
        coordinator.truncate().unwrap();
        let new = coordinator.append_checkpoint_actions(&[action]).unwrap();
        let old = old.rows[0].reference;
        let new = new.rows[0].reference;
        assert_eq!(old.offset, new.offset);
        assert!(!coordinator.checkpoint_row_matches(old, &record).unwrap());
        assert!(coordinator.checkpoint_row_matches(new, &record).unwrap());
    }

    #[test]
    fn corrupt_proof_bytes_fail_closed() {
        use std::io::{Seek, SeekFrom, Write};
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("rows.wal");
        let coordinator = StoreCommitCoordinator::open(
            &path,
            DurabilityMode::Strict,
            crate::api::GroupCommitOptions::default(),
        )
        .unwrap();
        let (action, record) = action();
        let batch = coordinator.append_checkpoint_actions(&[action]).unwrap();
        let reference = batch.rows[0].reference;
        let mut file = std::fs::OpenOptions::new().write(true).open(path).unwrap();
        file.seek(SeekFrom::Start(reference.offset)).unwrap();
        file.write_all(&[record[0] ^ 1]).unwrap();
        file.sync_all().unwrap();
        let error = coordinator
            .checkpoint_row_matches(reference, &record)
            .unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::InvalidData);
    }
}
