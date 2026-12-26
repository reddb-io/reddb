use super::*;
use crate::storage::entity::EntityData;
use crate::storage::error::StoreError;
use crate::storage::metadata_codec::SealedTimeFilter;
use reddb_types::Value;
use std::borrow::Cow;

#[cfg(test)]
mod tests;

#[derive(Clone, Copy)]
pub enum Versions<'a> {
    VisibleTo(&'a SnapshotContext),
    Latest,
    All,
}

#[must_use]
pub struct Rows<'a> {
    manager: &'a SegmentManager,
    versions: Versions<'a>,
    ordered: bool,
    limit_bytes: usize,
    time: Option<SealedTimeFilter<'a>>,
}

#[must_use]
pub struct ResidentRows {
    growing: Option<Arc<ShardedRwLock<GrowingSegment>>>,
    sealed: Vec<Arc<ShardedRwLock<GrowingSegment>>>,
}

impl SegmentManager {
    pub fn rows<'a>(&'a self, versions: Versions<'a>) -> Rows<'a> {
        Rows {
            manager: self,
            versions,
            ordered: false,
            limit_bytes: usize::MAX,
            time: None,
        }
    }

    pub fn resident_rows(&self) -> ResidentRows {
        let (growing, sealed) = self.segments_at_once();
        ResidentRows { growing, sealed }
    }
}

impl<'a> Rows<'a> {
    /// Order resident rows by ID. A disk-backed walk already merges by ID.
    pub fn in_id_order(mut self) -> Self {
        self.ordered = true;
        self
    }

    pub fn at_most_bytes(mut self, per_row: usize) -> Self {
        self.limit_bytes = per_row;
        self
    }

    pub fn in_time_range(mut self, range: SealedTimeFilter<'a>) -> Self {
        self.time = Some(range);
        self
    }

    /// A resident row borrows its segment under a read lock. Do not re-enter
    /// or mutate this collection from the visitor. Disk rows hold no segment lock.
    pub fn each(self, mut visit: impl FnMut(&UnifiedEntity) -> bool) -> Result<(), StoreError> {
        self.walk::<false>(|row, _| visit(&row))
    }

    /// As in [Self::each], the visitor must not re-enter or mutate the collection
    /// while a resident row is borrowed under its segment's read lock.
    pub fn each_with_metadata(
        self,
        mut visit: impl FnMut(&UnifiedEntity, Option<&Metadata>) -> bool,
    ) -> Result<(), StoreError> {
        self.walk::<true>(|row, metadata| visit(&row, metadata.as_ref()))
    }

    /// The predicate can run under a segment read lock. Do not re-enter or
    /// mutate the collection until this call has returned.
    pub fn collect(
        self,
        mut keep: impl FnMut(&UnifiedEntity) -> bool,
    ) -> Result<Vec<UnifiedEntity>, StoreError> {
        let mut rows = Vec::new();
        self.walk::<false>(|row, _| {
            if keep(&row) {
                rows.push(row.into_owned());
            }
            true
        })?;
        Ok(rows)
    }

    fn walk<const METADATA: bool>(
        self,
        mut visit: impl FnMut(Cow<'_, UnifiedEntity>, Option<Metadata>) -> bool,
    ) -> Result<(), StoreError> {
        let prune = match self.versions {
            Versions::VisibleTo(ctx) if ctx.serializable_reader.is_some() => None,
            _ => self.time,
        };
        let schema = self.manager.column_schema();
        self.manager.walk_collection::<METADATA>(
            self.ordered,
            self.limit_bytes,
            prune,
            |mut row, metadata| {
                if let Some(schema) = &schema {
                    if row
                        .data
                        .as_row()
                        .is_some_and(|r| r.named.is_none() && r.schema.is_none())
                    {
                        if let EntityData::Row(data) = &mut row.to_mut().data {
                            data.schema = Some(Arc::clone(schema));
                        }
                    }
                }
                let visible = match self.versions {
                    Versions::VisibleTo(ctx) => {
                        SegmentManager::scan_entity_visible(Some(ctx), &row)
                    }
                    Versions::Latest => SegmentManager::scan_entity_visible(None, &row),
                    Versions::All => true,
                };
                !visible
                    || self.time.is_some_and(|range| !in_range(&row, range))
                    || visit(row, metadata)
            },
        )
    }
}

fn in_range(row: &UnifiedEntity, range: SealedTimeFilter<'_>) -> bool {
    let timestamp = match (&row.data, range.column) {
        (EntityData::TimeSeries(point), None) => point.timestamp_ns,
        (EntityData::Row(data), Some(column)) => match data.get_field(column) {
            Some(Value::UnsignedInteger(n)) => *n,
            Some(Value::Integer(n) | Value::BigInt(n)) if *n >= 0 => *n as u64,
            _ => return false,
        },
        _ => return false,
    };
    (range.start_ns..=range.end_ns).contains(&timestamp)
}

impl ResidentRows {
    /// The visitor holds its segment's read lock and must not re-enter the collection.
    pub fn each(self, mut visit: impl FnMut(&UnifiedEntity) -> bool) {
        self.visit(|_, row| visit(row));
    }

    pub(super) fn visit_in_id_order(
        self,
        mut visit: impl FnMut(&GrowingSegment, &UnifiedEntity) -> bool,
    ) {
        let (segments, order) = self.rows_in_id_order();
        for (id, source) in order {
            let segment = segments[source].read();
            if let Some(entity) = segment.get(id) {
                if !visit(&segment, entity) {
                    break;
                }
            }
        }
    }

    /// Every row in memory by ID, with the position of its segment. An ID that
    /// is in several segments keeps their order.
    #[allow(clippy::type_complexity)]
    pub(super) fn rows_in_id_order(
        self,
    ) -> (
        Vec<Arc<ShardedRwLock<GrowingSegment>>>,
        Vec<(EntityId, usize)>,
    ) {
        let Self { growing, sealed } = self;
        let segments: Vec<_> = growing.into_iter().chain(sealed).collect();
        let mut order = Vec::new();
        for (source, segment) in segments.iter().enumerate() {
            let segment = segment.read();
            // Growing by doubling would need up to three times the memory.
            order.reserve_exact(segment.stats().entity_count);
            segment.for_each_fast(|entity| {
                order.push((entity.id, source));
                true
            });
        }
        order.sort_by_key(|(id, _)| id.raw());
        (segments, order)
    }

    pub(super) fn visit(self, mut callback: impl FnMut(&GrowingSegment, &UnifiedEntity) -> bool) {
        let Self { growing, sealed } = self;
        if let Some(growing_arc) = growing {
            let growing = growing_arc.read();
            if !growing.for_each_fast(|entity| callback(&growing, entity)) {
                return;
            }
        }
        for segment_arc in sealed.iter() {
            let segment = segment_arc.read();
            if !segment.for_each_fast(|entity| callback(&segment, entity)) {
                return;
            }
        }
    }
}
