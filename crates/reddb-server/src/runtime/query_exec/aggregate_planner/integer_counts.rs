use super::{ast::PlanError, planner::admit_group};
use std::collections::HashMap;

// The SQL cardinality sweep measured that result materialization already
// exceeds the partition buffers at this many distinct keys.
const STREAMING_GROUPS: usize = 8192;
const BATCH_ROWS: usize = 262_144;
const PARTITION_BITS: u32 = 8;

#[derive(Default)]
struct Bucket {
    keys: Vec<i64>,
    counts: HashMap<i64, u64>,
}

pub(super) struct IntegerCounts {
    streaming: HashMap<i64, u64>,
    buckets: Vec<Bucket>,
    partition_groups: usize,
    pending: usize,
}

impl IntegerCounts {
    pub(super) fn new() -> Self {
        Self {
            streaming: HashMap::new(),
            buckets: Vec::new(),
            partition_groups: 0,
            pending: 0,
        }
    }

    pub(super) fn len(&self) -> usize {
        self.streaming.len() + self.partition_groups
    }

    pub(super) fn push(&mut self, key: i64, other: usize, limit: usize) -> Result<(), PlanError> {
        if self.buckets.is_empty() {
            let current = (other + self.streaming.len()).saturating_add(1);
            *admit_group(self.streaming.entry(key), current, limit)?.or_default() += 1;
            if self.streaming.len() > STREAMING_GROUPS {
                self.buckets
                    .resize_with(1 << PARTITION_BITS, Bucket::default);
                self.partition_groups = self.streaming.len();
                for (old_key, count) in std::mem::take(&mut self.streaming) {
                    self.buckets[partition(old_key)]
                        .counts
                        .insert(old_key, count);
                }
            }
            return Ok(());
        }

        let available = limit - other - self.partition_groups;
        // Near the ceiling, an exact probe costs less than flushing hundreds
        // of buckets to admit only a handful of rows.
        if available < self.buckets.len() {
            self.flush();
            let current = (other + self.partition_groups).saturating_add(1);
            let counts = &mut self.buckets[partition(key)].counts;
            let before = counts.len();
            *admit_group(counts.entry(key), current, limit)?.or_default() += 1;
            self.partition_groups += counts.len() - before;
        } else {
            self.buckets[partition(key)].keys.push(key);
            self.pending += 1;
            // In the worst case every buffered row creates a group. Resolve
            // them before a later input could cross the admission ceiling.
            if self.pending >= available.min(BATCH_ROWS) {
                self.flush();
            }
        }
        Ok(())
    }

    pub(super) fn reserve_other_group(&mut self, other: usize, limit: usize) {
        if self.pending > 0 && self.pending >= limit - other - self.partition_groups {
            self.flush();
        }
    }

    pub(super) fn flush(&mut self) {
        if self.pending == 0 {
            return;
        }
        for bucket in &mut self.buckets {
            let before = bucket.counts.len();
            for key in bucket.keys.drain(..) {
                *bucket.counts.entry(key).or_default() += 1;
            }
            // A hot partition can change between batches. Keep reusable space
            // for ordinary variation, and release unusually large buffers.
            if bucket.keys.capacity() > 2 * (BATCH_ROWS >> PARTITION_BITS) {
                bucket.keys = Vec::new();
            }
            self.partition_groups += bucket.counts.len() - before;
        }
        self.pending = 0;
    }

    pub(super) fn for_each(self, mut emit: impl FnMut(i64, u64)) {
        for (key, count) in self.streaming {
            emit(key, count);
        }
        for bucket in self.buckets {
            for (key, count) in bucket.counts {
                emit(key, count);
            }
        }
    }
}

fn partition(key: i64) -> usize {
    ((key as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15) >> (u64::BITS - PARTITION_BITS)) as usize
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn skewed_batches_release_their_buffers_and_keep_exact_counts() {
        let mut counts = IntegerCounts::new();
        for key in 0..=STREAMING_GROUPS as i64 {
            counts.push(key, 0, usize::MAX).unwrap();
        }
        for key in [0, 1] {
            for _ in 0..BATCH_ROWS {
                counts.push(key, 0, usize::MAX).unwrap();
            }
            assert_eq!(counts.pending, 0);
            assert_eq!(counts.buckets[partition(key)].keys.capacity(), 0);
        }
        counts.for_each(|key, count| {
            assert_eq!(count, if key < 2 { BATCH_ROWS as u64 + 1 } else { 1 });
        });
    }
}
