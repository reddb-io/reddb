//! The rows of one `UPDATE`, from their preparation until they are announced.
//!
//! All rows are prepared before the first one is stored. An `UPDATE` of many
//! rows stores them block by block. A stored block is freed: only what the
//! indexes and the change log get after the commit stays in memory.

use super::impl_dml_batch::IndexChange;
use super::impl_dml_update_analysis::update_cdc_item_kind;
use super::transactional_replication::StatementRecords;
use super::*;
use crate::application::entity::AppliedEntityMutation;
use reddb_rql::ast::UpdateQuery;

#[cfg(test)]
thread_local! {
    /// How many rows the updates of this thread freed before their commit.
    pub(super) static FREED_ROWS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

pub(super) struct PreparedRows {
    blocks: Vec<Vec<AppliedEntityMutation>>,
    rows: usize,
    table: Option<Arc<crate::storage::SegmentManager>>,
    /// The number of the statement, if its rows keep versions.
    number: Option<u64>,
    versioned: bool,
    /// Full blocks that [`Self::row_bytes`] has counted, and their bytes.
    counted: std::cell::Cell<(usize, u64)>,
    /// The rows of the blocks that were freed.
    stored: Vec<StoredRow>,
    collection: String,
    kind: &'static str,
}

struct StoredRow {
    logical_id: u64,
    index_change: Option<IndexChange>,
}

/// What [`RedDBRuntime::store_update_as_one`] has to know of the rows.
#[derive(Clone, Copy)]
pub(super) struct RowsToStore {
    pub(super) rows: usize,
    pub(super) number: Option<u64>,
    pub(super) versioned: bool,
}

impl PreparedRows {
    pub(super) fn new(table: Option<Arc<crate::storage::SegmentManager>>) -> Self {
        Self {
            blocks: Vec::new(),
            rows: 0,
            table,
            number: None,
            versioned: true,
            counted: std::cell::Cell::new((0, 0)),
            stored: Vec::new(),
            collection: String::new(),
            kind: "row",
        }
    }

    pub(super) fn push(&mut self, mut row: AppliedEntityMutation) {
        self.rows += 1;
        // Not in a small statement: it has the memory, and would pay in time.
        if self.rows > super::impl_dml::UPDATE_APPLY_CHUNK_SIZE {
            if let Some(table) = &self.table {
                row.give_up_copies(table);
            }
        }
        match &row.autocommit_update {
            Some(update) => self.number = self.number.or(Some(update.xid)),
            None => self.versioned = false,
        }
        match self.blocks.last_mut() {
            Some(block) if block.len() < super::impl_dml::UPDATE_APPLY_CHUNK_SIZE => {
                block.push(row);
            }
            _ => self.blocks.push(vec![row]),
        }
    }

    /// How many rows the statement has, also after some were freed.
    pub(super) fn len(&self) -> usize {
        self.rows
    }

    /// The memory of the new versions, one copy of each. Ask before a block is
    /// freed. A statement of one block should not ask at all.
    pub(super) fn row_bytes(&self) -> u64 {
        let bytes = |block: &Vec<AppliedEntityMutation>| -> u64 {
            let sizes = block
                .iter()
                .map(|row| crate::storage::unified::memory_size::entity_bytes(&row.entity) as u64);
            sizes.sum()
        };
        let (mut blocks, mut sum) = self.counted.get();
        let full = self.rows / super::impl_dml::UPDATE_APPLY_CHUNK_SIZE;
        while blocks < full {
            sum += bytes(&self.blocks[blocks]);
            blocks += 1;
        }
        self.counted.set((blocks, sum));
        sum + self.blocks.get(full).map_or(0, bytes)
    }

    /// Whether every row keeps its old version.
    pub(super) fn versioned(&self) -> bool {
        self.versioned
    }

    /// The rows that were not freed.
    pub(super) fn iter(&self) -> impl Iterator<Item = &AppliedEntityMutation> {
        self.blocks.iter().flatten()
    }

    pub(super) fn first_block(&self) -> &[AppliedEntityMutation] {
        self.blocks.first().map_or(&[], Vec::as_slice)
    }

    pub(super) fn blocks(&self) -> usize {
        self.blocks.len()
    }

    pub(super) fn block(&self, place: usize) -> &[AppliedEntityMutation] {
        &self.blocks[place]
    }

    pub(super) fn to_store(&self) -> RowsToStore {
        RowsToStore {
            rows: self.rows,
            number: self.number,
            versioned: self.versioned,
        }
    }
}

impl RedDBRuntime {
    /// Whether nothing reads a whole row of this statement once it is stored.
    /// Events and the context index do. A single block isn't worth it.
    pub(super) fn may_free_stored_rows(
        &self,
        query: &UpdateQuery,
        prepared: &PreparedRows,
        has_records: bool,
    ) -> bool {
        use crate::catalog::SubscriptionOperation;
        prepared.blocks.len() > 1
            && prepared.versioned
            && (has_records || self.primary_replication().is_none())
            && (query.suppress_events
                || self
                    .event_subscriptions(&query.table, SubscriptionOperation::Update)
                    .is_empty())
            && !self
                .db()
                .store()
                .context_index()
                .is_collection_enabled(&prepared.first_block()[0].collection)
    }

    /// Frees a block whose rows are stored.
    pub(super) fn free_stored_rows(&self, prepared: &mut PreparedRows, place: usize) {
        let block = std::mem::take(&mut prepared.blocks[place]);
        if prepared.stored.is_empty() {
            let first = &block[0];
            prepared.collection.clone_from(&first.collection);
            prepared.kind = update_cdc_item_kind(self, &first.collection, &first.entity);
        }
        #[cfg(test)]
        FREED_ROWS.set(FREED_ROWS.get() + block.len());
        prepared.stored.extend(block.iter().map(|row| StoredRow {
            logical_id: row.entity.logical_id().raw(),
            index_change: self.index_change_of(row),
        }));
    }

    /// The index entries, the change log and the events of the first
    /// `published` rows. They are stored and committed.
    pub(super) fn announce_update(
        &self,
        query: &UpdateQuery,
        prepared: &PreparedRows,
        published: usize,
        records: Option<StatementRecords<'_>>,
        topology_guard: crate::runtime::lock_order::TopologyRead<'_>,
    ) -> RedDBResult<()> {
        if published > 0 && !prepared.stored.is_empty() {
            return self.announce_freed_rows(prepared, records, topology_guard);
        }
        let rows: Vec<&AppliedEntityMutation> = prepared.iter().take(published).collect();
        let lsns = self.flush_update_chunk(&rows, records, topology_guard)?;
        if !query.suppress_events {
            self.emit_update_events_for_collection(&query.table, &rows, &lsns)?;
        }
        Ok(())
    }

    /// As [`Self::flush_update_chunk`], for rows that were freed.
    fn announce_freed_rows(
        &self,
        prepared: &PreparedRows,
        records: Option<StatementRecords<'_>>,
        topology_guard: crate::runtime::lock_order::TopologyRead<'_>,
    ) -> RedDBResult<()> {
        let collection = &prepared.collection;
        let changes = prepared
            .stored
            .iter()
            .filter_map(|row| row.index_change.as_ref());
        self.refresh_each_index_entry(changes.map(|change| {
            (
                collection.as_str(),
                self.apply_index_change(collection, change),
            )
        }))?;
        drop(topology_guard);
        #[cfg(test)]
        self.index_store_ref().mutation_test_hook(
            collection,
            super::index_store::MutationTestPhase::BeforeEvents,
        );
        let operation = crate::replication::cdc::ChangeOperation::Update;
        for row in &prepared.stored {
            if records.is_some() {
                self.inner
                    .cdc
                    .emit(operation, collection, row.logical_id, prepared.kind);
            } else {
                self.log_change(operation, collection, prepared.kind, row.logical_id, None);
            }
        }
        if let Some(records) = records {
            records.send()?;
        }
        Ok(())
    }
}
