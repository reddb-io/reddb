//! Deterministic ranges-touched instrumentation for partitioned queries (ADR 0089 Step 3).
//!
//! Records every physical range touched by a point operation, pruned scan,
//! scatter query, or batch insert in a deduplicated, canonically ordered trace
//! so tests and additive HTTP metadata can verify pruning and catch unexpected
//! scatter or leakage into unrelated ranges.

use std::collections::BTreeSet;
use std::fmt;

use ::serde_json::{json, Value};
use serde::{Deserialize, Serialize};

/// Operation classification for one physical range touch.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RangeTouchKind {
    PointRead,
    PointWrite,
    PrunedScan,
    ScatterRead,
    ScatterWrite,
    BatchInsert,
}

impl RangeTouchKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::PointRead => "point_read",
            Self::PointWrite => "point_write",
            Self::PrunedScan => "pruned_scan",
            Self::ScatterRead => "scatter_read",
            Self::ScatterWrite => "scatter_write",
            Self::BatchInsert => "batch_insert",
        }
    }

    pub fn is_scatter(self) -> bool {
        matches!(self, Self::ScatterRead | Self::ScatterWrite)
    }
}

impl fmt::Display for RangeTouchKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// One physical range touched while planning or executing a query.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct RangeTouch {
    pub collection: String,
    pub logical_partition_id: Option<String>,
    pub range_id: u64,
    pub owner_id: String,
    pub ownership_epoch: u64,
    pub kind: RangeTouchKind,
}

/// Deduplicated, deterministic trace of physical ranges touched by an operation.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct QueryRangeTrace {
    touches: BTreeSet<RangeTouch>,
    recorded_events: usize,
}

impl QueryRangeTrace {
    pub fn new() -> Self {
        Self::default()
    }

    /// Record a single range touch, deduplicating identical entries while
    /// preserving the raw recorded-event counter.
    pub fn record(&mut self, touch: RangeTouch) {
        self.recorded_events = self.recorded_events.saturating_add(1);
        self.touches.insert(touch);
    }

    /// Merge another trace into this trace.
    pub fn merge(&mut self, other: &Self) {
        self.recorded_events = self.recorded_events.saturating_add(other.recorded_events);
        for touch in &other.touches {
            self.touches.insert(touch.clone());
        }
    }

    /// Deterministic snapshot of deduplicated touches in canonical order.
    pub fn touches(&self) -> Vec<RangeTouch> {
        self.touches.iter().cloned().collect()
    }

    pub fn iter(&self) -> impl Iterator<Item = &RangeTouch> {
        self.touches.iter()
    }

    pub fn is_empty(&self) -> bool {
        self.touches.is_empty()
    }

    /// Number of unique [`RangeTouch`] entries recorded.
    pub fn len(&self) -> usize {
        self.touches.len()
    }

    /// Total number of [`record`](Self::record) calls before deduplication.
    pub fn recorded_event_count(&self) -> usize {
        self.recorded_events
    }

    /// Sorted, deduplicated physical range IDs touched.
    pub fn touched_range_ids(&self) -> Vec<u64> {
        let ids: BTreeSet<u64> = self.touches.iter().map(|touch| touch.range_id).collect();
        ids.into_iter().collect()
    }

    /// Sorted, deduplicated logical partition IDs touched (ignoring touches
    /// without a logical partition identity).
    pub fn touched_partition_ids(&self) -> Vec<String> {
        let ids: BTreeSet<&str> = self
            .touches
            .iter()
            .filter_map(|touch| touch.logical_partition_id.as_deref())
            .collect();
        ids.into_iter().map(ToOwned::to_owned).collect()
    }

    /// Sorted, deduplicated owner node IDs touched.
    pub fn touched_owner_ids(&self) -> Vec<String> {
        let ids: BTreeSet<&str> = self
            .touches
            .iter()
            .map(|touch| touch.owner_id.as_str())
            .collect();
        ids.into_iter().map(ToOwned::to_owned).collect()
    }

    /// Returns `true` iff every touched range ID belongs to `allowed_range_ids`.
    pub fn touches_only_ranges(&self, allowed_range_ids: &[u64]) -> bool {
        let allowed: BTreeSet<u64> = allowed_range_ids.iter().copied().collect();
        self.touches
            .iter()
            .all(|touch| allowed.contains(&touch.range_id))
    }

    /// Returns `true` iff the deduplicated set of touched range IDs matches
    /// `expected_range_ids` exactly.
    pub fn touches_exact_ranges(&self, expected_range_ids: &[u64]) -> bool {
        let expected: BTreeSet<u64> = expected_range_ids.iter().copied().collect();
        let actual: BTreeSet<u64> = self.touches.iter().map(|touch| touch.range_id).collect();
        actual == expected
    }

    /// Sorted, deduplicated range IDs touched outside `allowed_range_ids`.
    pub fn unexpected_range_ids(&self, allowed_range_ids: &[u64]) -> Vec<u64> {
        let allowed: BTreeSet<u64> = allowed_range_ids.iter().copied().collect();
        let unexpected: BTreeSet<u64> = self
            .touches
            .iter()
            .map(|touch| touch.range_id)
            .filter(|range_id| !allowed.contains(range_id))
            .collect();
        unexpected.into_iter().collect()
    }

    /// Returns `true` if any recorded touch represents a scatter operation.
    pub fn has_scatter(&self) -> bool {
        self.touches.iter().any(|touch| touch.kind.is_scatter())
    }

    /// Serialize the trace into the additive HTTP/test JSON metadata contract.
    pub fn to_json_value(&self) -> Value {
        let touches: Vec<Value> = self
            .touches
            .iter()
            .map(|touch| {
                json!({
                    "collection": touch.collection,
                    "logical_partition_id": touch.logical_partition_id,
                    "range_id": touch.range_id,
                    "owner_id": touch.owner_id,
                    "ownership_epoch": touch.ownership_epoch,
                    "kind": touch.kind.as_str(),
                })
            })
            .collect();
        json!({
            "touched_range_ids": self.touched_range_ids(),
            "touched_partition_ids": self.touched_partition_ids(),
            "touched_owner_ids": self.touched_owner_ids(),
            "has_scatter": self.has_scatter(),
            "recorded_events": self.recorded_events,
            "touches": touches,
        })
    }
}

impl Extend<RangeTouch> for QueryRangeTrace {
    fn extend<T: IntoIterator<Item = RangeTouch>>(&mut self, iter: T) {
        for touch in iter {
            self.record(touch);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn touch(
        partition: Option<&str>,
        range_id: u64,
        owner: &str,
        epoch: u64,
        kind: RangeTouchKind,
    ) -> RangeTouch {
        RangeTouch {
            collection: "metrics".to_owned(),
            logical_partition_id: partition.map(ToOwned::to_owned),
            range_id,
            owner_id: owner.to_owned(),
            ownership_epoch: epoch,
            kind,
        }
    }

    #[test]
    fn records_deduplicates_and_orders_deterministically() {
        let mut trace = QueryRangeTrace::new();
        assert!(trace.is_empty());

        // Insert out of order and with duplicates.
        trace.record(touch(
            Some("us:3600"),
            20,
            "us-1",
            4,
            RangeTouchKind::PrunedScan,
        ));
        trace.record(touch(
            Some("eu:0"),
            10,
            "eu-1",
            3,
            RangeTouchKind::BatchInsert,
        ));
        trace.record(touch(
            Some("eu:0"),
            10,
            "eu-1",
            3,
            RangeTouchKind::BatchInsert,
        ));
        trace.record(touch(
            Some("eu:0"),
            10,
            "eu-1",
            3,
            RangeTouchKind::PointRead,
        ));
        trace.record(touch(None, 5, "eu-2", 2, RangeTouchKind::PointWrite));

        assert_eq!(trace.recorded_event_count(), 5);
        assert_eq!(trace.len(), 4);
        assert_eq!(trace.touched_range_ids(), vec![5, 10, 20]);
        assert_eq!(
            trace.touched_partition_ids(),
            vec!["eu:0".to_owned(), "us:3600".to_owned()]
        );
        assert_eq!(
            trace.touched_owner_ids(),
            vec!["eu-1".to_owned(), "eu-2".to_owned(), "us-1".to_owned()]
        );
        assert!(!trace.has_scatter());
    }

    #[test]
    fn assertion_helpers_catch_unexpected_scatter_and_leakage() {
        let mut pruned = QueryRangeTrace::new();
        pruned.extend([
            touch(Some("eu:0"), 11, "eu-1", 1, RangeTouchKind::PrunedScan),
            touch(Some("eu:0"), 12, "eu-2", 1, RangeTouchKind::PrunedScan),
        ]);

        assert!(pruned.touches_only_ranges(&[11, 12, 13]));
        assert!(pruned.touches_exact_ranges(&[12, 11]));
        assert!(pruned.unexpected_range_ids(&[11, 12]).is_empty());
        assert!(!pruned.has_scatter());

        // Simulate accidental leakage into an unrelated US range via scatter read.
        let mut leaked = QueryRangeTrace::new();
        leaked.record(touch(
            Some("us:0"),
            99,
            "us-1",
            7,
            RangeTouchKind::ScatterRead,
        ));
        pruned.merge(&leaked);

        assert!(!pruned.touches_only_ranges(&[11, 12]));
        assert!(!pruned.touches_exact_ranges(&[11, 12]));
        assert_eq!(pruned.unexpected_range_ids(&[11, 12]), vec![99]);
        assert!(pruned.has_scatter());
    }

    #[test]
    fn json_value_contract_is_deterministic_and_complete() {
        let mut trace = QueryRangeTrace::new();
        trace.record(touch(
            Some("eu:3600"),
            42,
            "eu-1",
            9,
            RangeTouchKind::PointRead,
        ));
        trace.record(touch(None, 7, "us-1", 2, RangeTouchKind::ScatterWrite));

        let payload = trace.to_json_value();
        assert_eq!(payload["touched_range_ids"], json!([7, 42]));
        assert_eq!(payload["touched_partition_ids"], json!(["eu:3600"]));
        assert_eq!(payload["touched_owner_ids"], json!(["eu-1", "us-1"]));
        assert_eq!(payload["has_scatter"], json!(true));
        assert_eq!(payload["recorded_events"], json!(2));

        let touches = payload["touches"]
            .as_array()
            .expect("invariant: touches is a JSON array");
        assert_eq!(touches.len(), 2);
        assert_eq!(touches[0]["range_id"], json!(7));
        assert_eq!(touches[0]["logical_partition_id"], Value::Null);
        assert_eq!(touches[0]["kind"], json!("scatter_write"));
        assert_eq!(touches[1]["range_id"], json!(42));
        assert_eq!(touches[1]["logical_partition_id"], json!("eu:3600"));
        assert_eq!(touches[1]["kind"], json!("point_read"));
    }
}
