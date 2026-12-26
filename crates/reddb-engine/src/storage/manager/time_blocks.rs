//! The lowest and the highest time of every 256 saved rows. A question about a
//! time range, or about the newest rows, reads only the blocks that can matter.
//!
//! The times are learned by the first question that needs them, not by writes.
//! A save changes the saved rows. It only adds rows that are in memory, so the
//! blocks stay usable when each of those widens its block.

use super::backing::BackingRead;
use super::*;
use crate::storage::entity::EntityData;
use crate::storage::error::StoreError;
use reddb_types::Value;

/// Instead of a column: the time of a point of a time series. No row has it.
pub const POINT_TIME: &str = "\0time of a point";
/// Rows in one block.
pub const TIME_BLOCK_ROWS: usize = 256;
/// With fewer blocks, reading everything costs the same.
const TIME_BLOCKS_MIN: usize = 4;

/// Saved rows with near IDs. After a save the bounds can be wider than the
/// rows, never narrower.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TimeBlock {
    pub first_id: EntityId,
    pub last_id: EntityId,
    pub min_ts: i64,
    pub max_ts: i64,
}

impl TimeBlock {
    fn include(&mut self, id: EntityId, ts: i64) {
        self.last_id = self.last_id.max(id);
        self.min_ts = self.min_ts.min(ts);
        self.max_ts = self.max_ts.max(ts);
    }
}

/// Every saved row of a collection is in one of `blocks`, which are in ID order.
#[derive(Debug, Clone)]
pub struct TimeBlocks {
    column: String,
    pub blocks: Vec<TimeBlock>,
    /// How many saved rows have a time.
    pub total_rows: u64,
    /// For the host: how often the blocks were of little use.
    pub poor_runs: Arc<std::sync::atomic::AtomicU32>,
}

impl TimeBlocks {
    /// The ID ranges to read for the times `low..=high`, or `None` if that
    /// leaves out less than a quarter of the blocks.
    pub fn spans(&self, low: i64, high: i64) -> Option<TimeSpans> {
        let total = self.blocks.len();
        if total < TIME_BLOCKS_MIN {
            return None;
        }
        let inside = |block: &TimeBlock| block.max_ts >= low && block.min_ts <= high;
        let read = self.blocks.iter().filter(|block| inside(block)).count();
        if read.saturating_mul(4) > total.saturating_mul(3) {
            return None;
        }
        let mut ids: Vec<(EntityId, EntityId)> = Vec::new();
        let mut before_inside = false;
        for block in &self.blocks {
            let now = inside(block);
            match ids.last_mut() {
                Some(span) if now && before_inside => span.1 = block.last_id,
                _ if now => ids.push((block.first_id, block.last_id)),
                _ => {}
            }
            before_inside = now;
        }
        Some(TimeSpans { ids, total, read })
    }

    /// The blocks of a base that has the rows of this one and any of `rows`.
    fn with_rows(&self, mut rows: Vec<(EntityId, i64)>) -> Self {
        let mut next = self.clone();
        next.poor_runs = Arc::default();
        rows.sort_unstable();
        rows.dedup();
        let old = next.blocks.len();
        let mut in_last = TIME_BLOCK_ROWS;
        for (id, ts) in rows {
            // The last block that starts at or before this row. A row between
            // two blocks belongs to the first of them.
            let after = next.blocks[..old].partition_point(|block| block.first_id <= id);
            if after == 0 {
                if let Some(first) = next.blocks[..old].first_mut() {
                    first.first_id = id;
                    first.include(first.last_id, ts);
                    continue;
                }
            } else if after < old || id <= next.blocks[old - 1].last_id {
                next.blocks[after - 1].include(id, ts);
                continue;
            }
            if in_last == TIME_BLOCK_ROWS {
                in_last = 0;
                next.blocks.push(TimeBlock {
                    first_id: id,
                    last_id: id,
                    min_ts: ts,
                    max_ts: ts,
                });
            }
            in_last += 1;
            if let Some(last) = next.blocks.last_mut() {
                last.include(id, ts);
            }
        }
        next
    }
}

/// See [`TimeBlocks::spans`].
pub struct TimeSpans {
    pub ids: Vec<(EntityId, EntityId)>,
    /// How many blocks there are.
    pub total: usize,
    /// How many of them to read.
    pub read: usize,
}

/// The time in `column` as a whole number. Never through `f64`, which can't
/// hold nanoseconds.
#[inline]
pub fn exact_time(entity: &UnifiedEntity, column: &str) -> Option<i64> {
    let whole = |value: &Value| match value {
        Value::Integer(n) | Value::BigInt(n) | Value::Timestamp(n) | Value::Duration(n) => Some(*n),
        Value::UnsignedInteger(n) => i64::try_from(*n).ok(),
        _ => None,
    };
    match &entity.data {
        EntityData::Row(row) => whole(row.get_field(column)?),
        EntityData::TimeSeries(point) if matches!(column, POINT_TIME | "timestamp" | "ts") => {
            i64::try_from(point.timestamp_ns).ok()
        }
        EntityData::TimeSeries(point) => whole(point.fields.get(column)?),
        _ => None,
    }
}

/// Finds the blocks while somebody reads all saved rows in ID order.
pub struct TimeBlockLearner<'a> {
    column: &'a str,
    blocks: Vec<TimeBlock>,
    in_last: usize,
    total_rows: u64,
    valid: bool,
}

impl<'a> TimeBlockLearner<'a> {
    pub fn new(column: &'a str) -> Self {
        Self {
            column,
            blocks: Vec::new(),
            in_last: TIME_BLOCK_ROWS,
            total_rows: 0,
            valid: true,
        }
    }

    /// `false` after a row without a time, or in another order.
    pub fn is_valid(&self) -> bool {
        self.valid
    }

    #[inline]
    pub fn observe(&mut self, entity: &UnifiedEntity) {
        if !self.valid {
            return;
        }
        let in_order = self
            .blocks
            .last()
            .is_none_or(|last| last.last_id < entity.id);
        let Some(ts) = exact_time(entity, self.column).filter(|_| in_order) else {
            self.valid = false;
            return;
        };
        self.total_rows += 1;
        if self.in_last == TIME_BLOCK_ROWS {
            self.in_last = 0;
            self.blocks.push(TimeBlock {
                first_id: entity.id,
                last_id: entity.id,
                min_ts: ts,
                max_ts: ts,
            });
        }
        self.in_last += 1;
        if let Some(last) = self.blocks.last_mut() {
            last.include(entity.id, ts);
        }
    }

    pub fn finish(self, expected_rows: u64) -> Option<TimeBlocks> {
        self.finish_in_range(expected_rows, expected_rows)
    }

    pub fn finish_in_range(self, min_rows: u64, max_rows: u64) -> Option<TimeBlocks> {
        (self.valid && self.total_rows > 0 && (min_rows..=max_rows).contains(&self.total_rows))
            .then(|| TimeBlocks {
                column: self.column.to_string(),
                blocks: self.blocks,
                total_rows: self.total_rows,
                poor_runs: Arc::default(),
            })
    }
}

/// The blocks of the base with this revision.
pub(super) type KeptTimeBlocks = Option<(u64, Arc<TimeBlocks>)>;

impl SegmentManager {
    /// The blocks for the base that is about to replace `base`. The caller has
    /// the write lock of the base and keeps writers out, so a row of the new
    /// base is either in the old one or in memory now.
    pub(super) fn time_blocks_after_save(&self, base: Option<&BackingRead>) -> Option<TimeBlocks> {
        let revision = self.backing_revision();
        let (_, known) = self
            .time_blocks
            .lock()
            .clone()
            .filter(|(of, _)| *of == revision)?;
        if known.total_rows != base?.total_entities || !self.archived.read().is_empty() {
            return None;
        }
        let mut rows = Vec::new();
        let mut complete = true;
        self.for_each_entity(|entity| {
            match exact_time(entity, &known.column) {
                Some(ts) => rows.push((entity.id, ts)),
                None => complete = false,
            }
            complete
        });
        complete.then(|| known.with_rows(rows))
    }

    /// The new base is there and has `total_rows` rows.
    pub(super) fn keep_time_blocks_after_save(&self, blocks: Option<TimeBlocks>, total_rows: u64) {
        *self.time_blocks.lock() = blocks.map(|blocks| {
            let blocks = TimeBlocks {
                total_rows,
                ..blocks
            };
            (self.backing_revision(), Arc::new(blocks))
        });
    }
}

impl PinnedBackingView<'_> {
    pub fn time_blocks(&self, column: &str) -> Option<Arc<TimeBlocks>> {
        let kept = self.manager().time_blocks.lock();
        let (revision, blocks) = kept.as_ref()?;
        (*revision == self.backing_revision() && blocks.column == column)
            .then(|| Arc::clone(blocks))
    }

    /// Keep `blocks` for later questions. They must be learned from this base.
    pub fn keep_time_blocks(&self, blocks: TimeBlocks) -> Arc<TimeBlocks> {
        let blocks = Arc::new(blocks);
        *self.manager().time_blocks.lock() = Some((self.backing_revision(), Arc::clone(&blocks)));
        blocks
    }

    /// Visit the rows in `spans`, and every row in memory whose time isn't
    /// known to be outside `low..=high`, all in ID order. The visitor checks
    /// visibility and the time. Returns `false` if nothing was visited because
    /// the base can't be searched by ID.
    pub fn visit_time_spans(
        &self,
        blocks: &TimeBlocks,
        spans: &TimeSpans,
        (low, high): (i64, i64),
        limit_bytes: usize,
        mut visit: impl FnMut(&UnifiedEntity) -> bool,
    ) -> Result<bool, StoreError> {
        // A row in memory hides the saved one with the same ID, also when only
        // the saved one is in the range.
        let mut resident: Vec<(EntityId, bool)> = Vec::new();
        self.manager().for_each_entity(|entity| {
            let inside =
                exact_time(entity, &blocks.column).is_none_or(|ts| low <= ts && ts <= high);
            resident.push((entity.id, inside));
            true
        });
        resident.sort_unstable();
        resident.dedup_by_key(|(id, _)| *id);
        let mut resident = resident.into_iter().peekable();
        for (number, &(first, last)) in spans.ids.iter().enumerate() {
            let Some(mut cursor) = self.source().cursor_from_id(first.raw()) else {
                if number == 0 {
                    return Ok(false);
                }
                return Err(StoreError::Io(std::io::Error::other(
                    "the saved rows can't be searched by ID any more",
                )));
            };
            while let Some(id) = cursor.peek_id()? {
                if id > last {
                    break;
                }
                while let Some((id, inside)) = resident.next_if(|(other, _)| *other < id) {
                    if inside && self.visit_resident(id, limit_bytes, &mut visit)? == Some(false) {
                        return Ok(true);
                    }
                }
                if self.is_removed(id) || resident.peek().is_some_and(|(other, _)| *other == id) {
                    cursor.skip_record()?;
                    continue;
                }
                let Some(record) = cursor.next_record(limit_bytes)? else {
                    break;
                };
                if !visit(&self.decode_base_record(&record, limit_bytes)?) {
                    return Ok(true);
                }
            }
        }
        for (id, inside) in resident {
            if inside && self.visit_resident(id, limit_bytes, &mut visit)? == Some(false) {
                break;
            }
        }
        Ok(true)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn blocks(times: &[(u64, i64)]) -> TimeBlocks {
        let mut found: Vec<TimeBlock> = Vec::new();
        for part in times.chunks(TIME_BLOCK_ROWS) {
            let mut block = TimeBlock {
                first_id: EntityId::new(part[0].0),
                last_id: EntityId::new(part[0].0),
                min_ts: part[0].1,
                max_ts: part[0].1,
            };
            for &(id, ts) in part {
                block.include(EntityId::new(id), ts);
            }
            found.push(block);
        }
        TimeBlocks {
            column: "timestamp".into(),
            blocks: found,
            total_rows: times.len() as u64,
            poor_runs: Arc::default(),
        }
    }

    /// Rows with every kind of ID: old ones with another time, ones in gaps,
    /// before the first block and after the last one.
    #[test]
    fn rows_of_a_save_widen_their_blocks_and_never_narrow_them() {
        let mut random = 7_u64;
        let mut next = |below: u64| {
            random ^= random << 13;
            random ^= random >> 7;
            random ^= random << 17;
            random % below
        };
        for round in 0..200 {
            let first = 1_000;
            let saved: Vec<_> = (0..1 + next(2_000))
                .map(|row| (first + row * 3, (row * 10) as i64))
                .collect();
            let old = blocks(&saved);
            let mut rows: Vec<_> = (0..next(1_500))
                .map(|_| (EntityId::new(500 + next(9_000)), next(30_000) as i64))
                .collect();
            rows.push((EntityId::new(first), -5));
            let new = old.with_rows(rows.clone());
            assert!(
                new.blocks
                    .windows(2)
                    .all(|two| two[0].last_id < two[1].first_id),
                "round {round}: {:?}",
                new.blocks
            );
            let all = saved.iter().map(|&(id, ts)| (EntityId::new(id), ts));
            for (id, ts) in all.chain(rows) {
                let holds = |block: &&TimeBlock| block.first_id <= id && id <= block.last_id;
                let block = new.blocks.iter().find(holds).expect("no block");
                assert!(
                    block.min_ts <= ts && ts <= block.max_ts,
                    "round {round}: row {id:?} at {ts} isn't in {block:?}"
                );
            }
        }
    }

    #[test]
    fn spans_join_neighbours_and_leave_out_the_others() {
        let times: Vec<_> = (0..2_560).map(|row| (row + 1, row as i64)).collect();
        let blocks = blocks(&times);
        let spans = blocks.spans(300, 800).expect("three of ten blocks");
        assert_eq!((spans.total, spans.read), (10, 3));
        assert_eq!(spans.ids, [(EntityId::new(257), EntityId::new(1_024))]);
        assert!(blocks.spans(0, 2_400).is_none(), "nearly everything");
        assert!(blocks.spans(5_000, 6_000).expect("none").ids.is_empty());
    }
}
