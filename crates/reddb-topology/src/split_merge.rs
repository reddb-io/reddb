#![deny(
    clippy::unwrap_used,
    clippy::too_many_lines,
    clippy::cast_possible_truncation
)]

//! Pure, zero-IO automatic range split and merge planner with hysteresis and cooldown control.
//!
//! Evaluates observed per-range load samples against the current [`ShardOwnershipCatalog`] and
//! emits bounded, deterministic [`SplitMergeAction`] plans:
//! - Prioritizes hot range splits before cold contiguous merges.
//! - Enforces 4x split/merge hysteresis so merged ranges do not immediately re-split.
//! - Never merges declarative/explicit partitions (`has_explicit_partition == true` or catalog
//!   `logical_partition_id().is_some()`).
//! - Skips draining owners and collections currently in cooldown or failure backoff.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};

use crate::ownership::{
    cmp_range_ownership_ref_by_bounds, CollectionId, RangeOwnership, ShardOwnershipCatalog,
};

pub const DEFAULT_SPLIT_BYTES_THRESHOLD: u64 = 256 * 1024 * 1024;
pub const DEFAULT_SPLIT_ROWS_THRESHOLD: u64 = 250_000;
pub const DEFAULT_SPLIT_QPS_THRESHOLD: u64 = 10_000;
pub const DEFAULT_MERGE_BYTES_THRESHOLD: u64 = 32 * 1024 * 1024;
pub const DEFAULT_MERGE_ROWS_THRESHOLD: u64 = 25_000;
pub const DEFAULT_MERGE_QPS_THRESHOLD: u64 = 500;
pub const DEFAULT_MIN_RANGES_PER_COLLECTION: usize = 1;
pub const DEFAULT_MAX_RANGES_PER_COLLECTION: usize = 64;
pub const DEFAULT_COOLDOWN_MS: u64 = 60_000;
pub const DEFAULT_MAX_ACTIONS_PER_CYCLE: usize = 2;

const MAX_FAILURE_BACKOFF_SHIFT: u32 = 4;

const _: () = assert!(DEFAULT_MERGE_BYTES_THRESHOLD * 4 <= DEFAULT_SPLIT_BYTES_THRESHOLD);
const _: () = assert!(DEFAULT_MERGE_ROWS_THRESHOLD * 4 <= DEFAULT_SPLIT_ROWS_THRESHOLD);
const _: () = assert!(DEFAULT_MERGE_QPS_THRESHOLD < DEFAULT_SPLIT_QPS_THRESHOLD);
const _: () = assert!(DEFAULT_MIN_RANGES_PER_COLLECTION >= 1);
const _: () = assert!(DEFAULT_MAX_RANGES_PER_COLLECTION >= DEFAULT_MIN_RANGES_PER_COLLECTION);

/// Thresholds and hysteresis configuration for automatic range splitting and merging.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AutoSplitMergeConfig {
    pub enabled: bool,
    pub split_bytes_threshold: u64,
    pub split_rows_threshold: u64,
    pub split_qps_threshold: u64,
    pub merge_bytes_threshold: u64,
    pub merge_rows_threshold: u64,
    pub merge_qps_threshold: u64,
    pub min_ranges_per_collection: usize,
    pub max_ranges_per_collection: usize,
    pub cooldown_ms: u64,
    pub max_actions_per_cycle: usize,
}

impl Default for AutoSplitMergeConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            split_bytes_threshold: DEFAULT_SPLIT_BYTES_THRESHOLD,
            split_rows_threshold: DEFAULT_SPLIT_ROWS_THRESHOLD,
            split_qps_threshold: DEFAULT_SPLIT_QPS_THRESHOLD,
            merge_bytes_threshold: DEFAULT_MERGE_BYTES_THRESHOLD,
            merge_rows_threshold: DEFAULT_MERGE_ROWS_THRESHOLD,
            merge_qps_threshold: DEFAULT_MERGE_QPS_THRESHOLD,
            min_ranges_per_collection: DEFAULT_MIN_RANGES_PER_COLLECTION,
            max_ranges_per_collection: DEFAULT_MAX_RANGES_PER_COLLECTION,
            cooldown_ms: DEFAULT_COOLDOWN_MS,
            max_actions_per_cycle: DEFAULT_MAX_ACTIONS_PER_CYCLE,
        }
    }
}

impl AutoSplitMergeConfig {
    /// Validates hysteresis and cardinality bounds.
    pub fn validate(&self) -> Result<(), String> {
        if self.split_bytes_threshold == 0 {
            return Err(String::from("split_bytes_threshold must be greater than 0"));
        }
        if self.split_rows_threshold == 0 {
            return Err(String::from("split_rows_threshold must be greater than 0"));
        }
        if self.split_qps_threshold == 0 {
            return Err(String::from("split_qps_threshold must be greater than 0"));
        }
        if self
            .merge_bytes_threshold
            .checked_mul(4)
            .is_none_or(|scaled| scaled > self.split_bytes_threshold)
        {
            return Err(format!(
                "merge_bytes_threshold ({}) * 4 must be <= split_bytes_threshold ({}) for \
                 hysteresis",
                self.merge_bytes_threshold, self.split_bytes_threshold
            ));
        }
        if self
            .merge_rows_threshold
            .checked_mul(4)
            .is_none_or(|scaled| scaled > self.split_rows_threshold)
        {
            return Err(format!(
                "merge_rows_threshold ({}) * 4 must be <= split_rows_threshold ({}) for \
                 hysteresis",
                self.merge_rows_threshold, self.split_rows_threshold
            ));
        }
        if self.merge_qps_threshold >= self.split_qps_threshold {
            return Err(format!(
                "merge_qps_threshold ({}) must be strictly less than split_qps_threshold ({})",
                self.merge_qps_threshold, self.split_qps_threshold
            ));
        }
        if self.min_ranges_per_collection < 1 {
            return Err(String::from("min_ranges_per_collection must be at least 1"));
        }
        if self.max_ranges_per_collection < self.min_ranges_per_collection {
            return Err(format!(
                "max_ranges_per_collection ({}) must be >= min_ranges_per_collection ({})",
                self.max_ranges_per_collection, self.min_ranges_per_collection
            ));
        }
        Ok(())
    }
}

/// Point-in-time load observation for a single shard range.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RangeLoadSample {
    pub collection: String,
    pub range_id: u64,
    pub bytes: u64,
    pub rows: u64,
    pub qps: u64,
    pub owner_draining: bool,
    pub has_explicit_partition: bool,
}

/// Deterministic action emitted by [`AutoSplitMergePlanner`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum SplitMergeAction {
    Split {
        collection: String,
        range_id: u64,
        reason: String,
    },
    Merge {
        collection: String,
        left_range_id: u64,
        right_range_id: u64,
        reason: String,
    },
}

impl SplitMergeAction {
    pub fn collection(&self) -> &str {
        match self {
            Self::Split { collection, .. } | Self::Merge { collection, .. } => collection,
        }
    }
}

struct SplitCandidate {
    collection: String,
    range_id: u64,
    score: (u64, u64, u64),
    reason: String,
}

struct MergeCandidate {
    collection: String,
    left_range_id: u64,
    right_range_id: u64,
    combined_load: (u64, u64, u64),
    reason: String,
}

/// Pure, zero-IO planner tracking per-collection cooldowns and exponential failure backoff.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AutoSplitMergePlanner {
    config: AutoSplitMergeConfig,
    last_action_at_ms: BTreeMap<String, u64>,
    failure_backoff_until_ms: BTreeMap<String, u64>,
    consecutive_failures: BTreeMap<String, u32>,
}

impl AutoSplitMergePlanner {
    /// Creates a new planner after validating `config`.
    pub fn new(config: AutoSplitMergeConfig) -> Result<Self, String> {
        config.validate()?;
        Ok(Self {
            config,
            last_action_at_ms: BTreeMap::new(),
            failure_backoff_until_ms: BTreeMap::new(),
            consecutive_failures: BTreeMap::new(),
        })
    }

    pub fn config(&self) -> &AutoSplitMergeConfig {
        &self.config
    }

    pub fn last_action_at_ms(&self, collection: &str) -> Option<u64> {
        self.last_action_at_ms.get(collection).copied()
    }

    pub fn consecutive_failures(&self, collection: &str) -> u32 {
        self.consecutive_failures
            .get(collection)
            .copied()
            .unwrap_or(0)
    }

    /// Records a failed split/merge execution and engages bounded exponential backoff for the
    /// affected collection.
    pub fn record_failure(&mut self, collection: &str, now_ms: u64) {
        let count = self
            .consecutive_failures
            .entry(collection.to_string())
            .or_insert(0);
        *count = count.saturating_add(1);
        let shift = count.saturating_sub(1).min(MAX_FAILURE_BACKOFF_SHIFT);
        let multiplier = 1_u64 << shift;
        let base_ms = self.config.cooldown_ms.max(1);
        let backoff_ms = base_ms.saturating_mul(multiplier);
        self.failure_backoff_until_ms
            .insert(collection.to_string(), now_ms.saturating_add(backoff_ms));
    }

    /// Records a successful split/merge execution, clearing any failure backoff and resetting the
    /// collection cooldown window.
    pub fn record_success(&mut self, collection: &str, now_ms: u64) {
        self.consecutive_failures.remove(collection);
        self.failure_backoff_until_ms.remove(collection);
        self.last_action_at_ms
            .insert(collection.to_string(), now_ms);
    }

    /// Returns `true` if `collection` is currently inside its cooldown or failure-backoff window.
    pub fn is_in_cooldown(&self, collection: &str, now_ms: u64) -> bool {
        if let Some(&last_ms) = self.last_action_at_ms.get(collection) {
            if now_ms < last_ms.saturating_add(self.config.cooldown_ms) {
                return true;
            }
        }
        if let Some(&until_ms) = self.failure_backoff_until_ms.get(collection) {
            if now_ms < until_ms {
                return true;
            }
        }
        false
    }

    /// Evaluates observed load samples against `catalog` and returns up to
    /// `config.max_actions_per_cycle` prioritized split/merge actions.
    pub fn evaluate(
        &mut self,
        now_ms: u64,
        catalog: &ShardOwnershipCatalog,
        samples: &[RangeLoadSample],
    ) -> Vec<SplitMergeAction> {
        if !self.config.enabled || self.config.max_actions_per_cycle == 0 {
            return Vec::new();
        }

        let mut sample_index: BTreeMap<(&str, u64), &RangeLoadSample> = BTreeMap::new();
        let mut collections: BTreeSet<&str> = BTreeSet::new();
        for sample in samples {
            sample_index.insert((sample.collection.as_str(), sample.range_id), sample);
            collections.insert(sample.collection.as_str());
        }

        let mut split_candidates = Vec::new();
        let mut merge_candidates = Vec::new();
        let mut range_counts: BTreeMap<String, usize> = BTreeMap::new();

        for coll_name in collections {
            if self.is_in_cooldown(coll_name, now_ms) {
                continue;
            }
            let Ok(coll_id) = CollectionId::new(coll_name) else {
                continue;
            };
            let mut ranges: Vec<&RangeOwnership> = catalog.ranges_for(&coll_id).collect();
            if ranges.is_empty() {
                continue;
            }
            ranges.sort_by(cmp_range_ownership_ref_by_bounds);
            range_counts.insert(coll_name.to_string(), ranges.len());

            self.collect_split_candidates(coll_name, &ranges, &sample_index, &mut split_candidates);
            self.collect_merge_candidates(coll_name, &ranges, &sample_index, &mut merge_candidates);
        }

        // Prioritize hottest splits first, then coldest adjacent merges.
        split_candidates.sort_by(|a, b| {
            b.score
                .cmp(&a.score)
                .then_with(|| a.collection.cmp(&b.collection))
                .then_with(|| a.range_id.cmp(&b.range_id))
        });
        merge_candidates.sort_by(|a, b| {
            a.combined_load
                .cmp(&b.combined_load)
                .then_with(|| a.collection.cmp(&b.collection))
                .then_with(|| a.left_range_id.cmp(&b.left_range_id))
        });

        self.select_actions(
            now_ms,
            &mut range_counts,
            split_candidates,
            merge_candidates,
        )
    }

    fn collect_split_candidates(
        &self,
        coll_name: &str,
        ranges: &[&RangeOwnership],
        sample_index: &BTreeMap<(&str, u64), &RangeLoadSample>,
        out: &mut Vec<SplitCandidate>,
    ) {
        if ranges.len() >= self.config.max_ranges_per_collection {
            return;
        }
        for range in ranges {
            let range_id = range.range_id().value();
            let Some(sample) = sample_index.get(&(coll_name, range_id)) else {
                continue;
            };
            if sample.owner_draining {
                continue;
            }
            if let Some(reason) = self.split_reason(sample) {
                out.push(SplitCandidate {
                    collection: coll_name.to_string(),
                    range_id,
                    score: (sample.qps, sample.bytes, sample.rows),
                    reason,
                });
            }
        }
    }

    fn collect_merge_candidates(
        &self,
        coll_name: &str,
        ranges: &[&RangeOwnership],
        sample_index: &BTreeMap<(&str, u64), &RangeLoadSample>,
        out: &mut Vec<MergeCandidate>,
    ) {
        if ranges.len() <= self.config.min_ranges_per_collection {
            return;
        }
        for pair in ranges.windows(2) {
            let left = pair[0];
            let right = pair[1];
            if left.bounds().merge_adjacent(right.bounds()).is_err() {
                continue;
            }
            if left.logical_partition_id().is_some() || right.logical_partition_id().is_some() {
                continue;
            }
            let left_id = left.range_id().value();
            let right_id = right.range_id().value();
            let (Some(left_sample), Some(right_sample)) = (
                sample_index.get(&(coll_name, left_id)),
                sample_index.get(&(coll_name, right_id)),
            ) else {
                continue;
            };
            if left_sample.owner_draining || right_sample.owner_draining {
                continue;
            }
            if left_sample.has_explicit_partition || right_sample.has_explicit_partition {
                continue;
            }
            if !self.is_below_merge_thresholds(left_sample)
                || !self.is_below_merge_thresholds(right_sample)
            {
                continue;
            }
            let combined_bytes = left_sample.bytes.saturating_add(right_sample.bytes);
            let combined_rows = left_sample.rows.saturating_add(right_sample.rows);
            let combined_qps = left_sample.qps.saturating_add(right_sample.qps);
            let combined_ok = combined_bytes <= self.config.merge_bytes_threshold.saturating_mul(2)
                && combined_rows <= self.config.merge_rows_threshold.saturating_mul(2)
                && combined_qps <= self.config.merge_qps_threshold.saturating_mul(2)
                && combined_bytes < self.config.split_bytes_threshold
                && combined_rows < self.config.split_rows_threshold
                && combined_qps < self.config.split_qps_threshold;
            if !combined_ok {
                continue;
            }
            out.push(MergeCandidate {
                collection: coll_name.to_string(),
                left_range_id: left_id,
                right_range_id: right_id,
                combined_load: (combined_bytes, combined_rows, combined_qps),
                reason: format!(
                    "cold contiguous ranges {left_id}+{right_id}: combined bytes={combined_bytes}, \
                     rows={combined_rows}, qps={combined_qps}"
                ),
            });
        }
    }

    fn select_actions(
        &mut self,
        now_ms: u64,
        range_counts: &mut BTreeMap<String, usize>,
        split_candidates: Vec<SplitCandidate>,
        merge_candidates: Vec<MergeCandidate>,
    ) -> Vec<SplitMergeAction> {
        let mut actions = Vec::new();
        let mut touched_collections: BTreeSet<String> = BTreeSet::new();
        let mut split_collections: BTreeSet<String> = BTreeSet::new();
        let mut used_ranges: BTreeSet<(String, u64)> = BTreeSet::new();

        for cand in split_candidates {
            if actions.len() >= self.config.max_actions_per_cycle {
                break;
            }
            let Some(count) = range_counts.get_mut(&cand.collection) else {
                continue;
            };
            if *count >= self.config.max_ranges_per_collection {
                continue;
            }
            if !used_ranges.insert((cand.collection.clone(), cand.range_id)) {
                continue;
            }
            *count += 1;
            touched_collections.insert(cand.collection.clone());
            split_collections.insert(cand.collection.clone());
            actions.push(SplitMergeAction::Split {
                collection: cand.collection,
                range_id: cand.range_id,
                reason: cand.reason,
            });
        }

        for cand in merge_candidates {
            if actions.len() >= self.config.max_actions_per_cycle {
                break;
            }
            if split_collections.contains(&cand.collection) {
                continue;
            }
            let Some(count) = range_counts.get_mut(&cand.collection) else {
                continue;
            };
            if *count <= self.config.min_ranges_per_collection {
                continue;
            }
            if used_ranges.contains(&(cand.collection.clone(), cand.left_range_id))
                || used_ranges.contains(&(cand.collection.clone(), cand.right_range_id))
            {
                continue;
            }
            used_ranges.insert((cand.collection.clone(), cand.left_range_id));
            used_ranges.insert((cand.collection.clone(), cand.right_range_id));
            *count -= 1;
            touched_collections.insert(cand.collection.clone());
            actions.push(SplitMergeAction::Merge {
                collection: cand.collection,
                left_range_id: cand.left_range_id,
                right_range_id: cand.right_range_id,
                reason: cand.reason,
            });
        }

        for coll in touched_collections {
            self.last_action_at_ms.insert(coll, now_ms);
        }
        actions
    }

    fn split_reason(&self, sample: &RangeLoadSample) -> Option<String> {
        let mut triggers = Vec::new();
        if sample.bytes >= self.config.split_bytes_threshold {
            triggers.push(format!(
                "bytes={} >= {}",
                sample.bytes, self.config.split_bytes_threshold
            ));
        }
        if sample.rows >= self.config.split_rows_threshold {
            triggers.push(format!(
                "rows={} >= {}",
                sample.rows, self.config.split_rows_threshold
            ));
        }
        if sample.qps >= self.config.split_qps_threshold {
            triggers.push(format!(
                "qps={} >= {}",
                sample.qps, self.config.split_qps_threshold
            ));
        }
        if triggers.is_empty() {
            None
        } else {
            Some(triggers.join(", "))
        }
    }

    fn is_below_merge_thresholds(&self, sample: &RangeLoadSample) -> bool {
        sample.bytes <= self.config.merge_bytes_threshold
            && sample.rows <= self.config.merge_rows_threshold
            && sample.qps <= self.config.merge_qps_threshold
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::identity::NodeIdentity;
    use crate::ownership::{PlacementMetadata, RangeBound, RangeBounds, RangeId, ShardKeyMode};

    fn enabled_config() -> AutoSplitMergeConfig {
        AutoSplitMergeConfig {
            enabled: true,
            ..AutoSplitMergeConfig::default()
        }
    }

    fn owner(cn: &str) -> NodeIdentity {
        NodeIdentity::from_certificate_subject(cn).expect("valid CN")
    }

    fn add_range(
        catalog: &mut ShardOwnershipCatalog,
        collection: &str,
        id: u64,
        bounds: RangeBounds,
        cn: &str,
    ) {
        catalog
            .apply_update(RangeOwnership::establish(
                CollectionId::new(collection).expect("valid collection"),
                RangeId::new(id),
                ShardKeyMode::Ordered,
                bounds,
                owner(cn),
                [],
                PlacementMetadata::with_replication_factor(1),
            ))
            .expect("apply_update must succeed");
    }

    fn sample(collection: &str, range_id: u64, bytes: u64, rows: u64, qps: u64) -> RangeLoadSample {
        RangeLoadSample {
            collection: collection.to_string(),
            range_id,
            bytes,
            rows,
            qps,
            owner_draining: false,
            has_explicit_partition: false,
        }
    }

    #[test]
    fn default_config_is_opt_in_and_hysteresis_validation_enforces_4x_gap() {
        let defaults = AutoSplitMergeConfig::default();
        assert!(!defaults.enabled);
        assert!(defaults.validate().is_ok());

        // Violate 4x bytes hysteresis.
        let bad_bytes = AutoSplitMergeConfig {
            merge_bytes_threshold: defaults.split_bytes_threshold / 2,
            ..defaults.clone()
        };
        assert!(bad_bytes.validate().is_err());

        // Violate 4x rows hysteresis.
        let bad_rows = AutoSplitMergeConfig {
            merge_rows_threshold: defaults.split_rows_threshold / 3,
            ..defaults.clone()
        };
        assert!(bad_rows.validate().is_err());

        // Violate min/max range bounds.
        let bad_min = AutoSplitMergeConfig {
            min_ranges_per_collection: 0,
            ..defaults.clone()
        };
        assert!(bad_min.validate().is_err());
        let bad_max = AutoSplitMergeConfig {
            min_ranges_per_collection: 4,
            max_ranges_per_collection: 2,
            ..defaults
        };
        assert!(bad_max.validate().is_err());
    }

    #[test]
    fn hot_range_triggers_split_and_respects_disabled_and_draining_guards() {
        let mut catalog = ShardOwnershipCatalog::new();
        add_range(&mut catalog, "orders", 1, RangeBounds::full(), "CN=node-a");

        let hot = sample("orders", 1, 300 * 1024 * 1024, 50_000, 100);

        // Disabled planner emits nothing.
        let mut disabled =
            AutoSplitMergePlanner::new(AutoSplitMergeConfig::default()).expect("valid config");
        assert!(disabled
            .evaluate(1_000, &catalog, &[hot.clone()])
            .is_empty());

        // Draining owner is skipped.
        let mut planner = AutoSplitMergePlanner::new(enabled_config()).expect("valid config");
        let mut draining = hot.clone();
        draining.owner_draining = true;
        assert!(planner.evaluate(1_000, &catalog, &[draining]).is_empty());

        // Active hot range emits Split.
        let actions = planner.evaluate(1_000, &catalog, &[hot]);
        assert_eq!(actions.len(), 1);
        assert!(matches!(
            &actions[0],
            SplitMergeAction::Split {
                collection,
                range_id: 1,
                ..
            } if collection == "orders"
        ));
    }

    #[test]
    fn cold_adjacent_ranges_merge_while_hysteresis_prevents_thrash() {
        let mut catalog = ShardOwnershipCatalog::new();
        add_range(
            &mut catalog,
            "orders",
            1,
            RangeBounds::new(RangeBound::Min, RangeBound::key(b"m".to_vec())).expect("bounds"),
            "CN=node-a",
        );
        add_range(
            &mut catalog,
            "orders",
            2,
            RangeBounds::new(RangeBound::key(b"m".to_vec()), RangeBound::Max).expect("bounds"),
            "CN=node-a",
        );

        let mut planner = AutoSplitMergePlanner::new(enabled_config()).expect("valid config");

        // Warm range in hysteresis deadband (between merge=32MiB and split=256MiB) neither splits
        // nor merges.
        let warm_left = sample("orders", 1, 64 * 1024 * 1024, 10_000, 100);
        let cold_right = sample("orders", 2, 4 * 1024 * 1024, 1_000, 10);
        assert!(planner
            .evaluate(1_000, &catalog, &[warm_left, cold_right.clone()])
            .is_empty());

        // Once both contiguous siblings drop below all merge thresholds, merge is planned.
        let cold_left = sample("orders", 1, 8 * 1024 * 1024, 5_000, 50);
        let actions = planner.evaluate(2_000, &catalog, &[cold_left, cold_right]);
        assert_eq!(actions.len(), 1);
        assert!(matches!(
            &actions[0],
            SplitMergeAction::Merge {
                collection,
                left_range_id: 1,
                right_range_id: 2,
                ..
            } if collection == "orders"
        ));
    }

    #[test]
    fn explicit_list_partitions_are_never_merged() {
        let mut catalog = ShardOwnershipCatalog::new();
        add_range(
            &mut catalog,
            "events",
            10,
            RangeBounds::new(RangeBound::Min, RangeBound::key(b"m".to_vec())).expect("bounds"),
            "CN=node-a",
        );
        add_range(
            &mut catalog,
            "events",
            11,
            RangeBounds::new(RangeBound::key(b"m".to_vec()), RangeBound::Max).expect("bounds"),
            "CN=node-a",
        );

        let mut left = sample("events", 10, 1024, 10, 1);
        left.has_explicit_partition = true;
        let mut right = sample("events", 11, 1024, 10, 1);
        right.has_explicit_partition = true;

        let mut planner = AutoSplitMergePlanner::new(enabled_config()).expect("valid config");
        assert!(planner.evaluate(1_000, &catalog, &[left, right]).is_empty());

        // Also guard catalog-level logical_partition_id even if sample flag is false.
        let mut named_catalog = ShardOwnershipCatalog::new();
        let coll = CollectionId::new("regional").expect("valid coll");
        named_catalog
            .apply_update(
                RangeOwnership::establish(
                    coll.clone(),
                    RangeId::new(1),
                    ShardKeyMode::Ordered,
                    RangeBounds::new(RangeBound::Min, RangeBound::key(b"m".to_vec()))
                        .expect("bounds"),
                    owner("CN=node-a"),
                    [],
                    PlacementMetadata::with_replication_factor(1),
                )
                .with_logical_partition_id("p_eu"),
            )
            .expect("apply");
        named_catalog
            .apply_update(
                RangeOwnership::establish(
                    coll,
                    RangeId::new(2),
                    ShardKeyMode::Ordered,
                    RangeBounds::new(RangeBound::key(b"m".to_vec()), RangeBound::Max)
                        .expect("bounds"),
                    owner("CN=node-a"),
                    [],
                    PlacementMetadata::with_replication_factor(1),
                )
                .with_logical_partition_id("p_us"),
            )
            .expect("apply");

        let actions = planner.evaluate(
            1_000,
            &named_catalog,
            &[
                sample("regional", 1, 100, 1, 1),
                sample("regional", 2, 100, 1, 1),
            ],
        );
        assert!(actions.is_empty());
    }

    #[test]
    fn cooldown_failure_backoff_and_max_actions_per_cycle_are_enforced() {
        let mut catalog = ShardOwnershipCatalog::new();
        for (coll, id) in [("a", 1), ("b", 2), ("c", 3)] {
            add_range(&mut catalog, coll, id, RangeBounds::full(), "CN=node-a");
        }
        // Also add a cold 2-range collection to prove hot splits precede cold merges.
        add_range(
            &mut catalog,
            "cold",
            10,
            RangeBounds::new(RangeBound::Min, RangeBound::key(b"m".to_vec())).expect("bounds"),
            "CN=node-a",
        );
        add_range(
            &mut catalog,
            "cold",
            11,
            RangeBounds::new(RangeBound::key(b"m".to_vec()), RangeBound::Max).expect("bounds"),
            "CN=node-a",
        );

        let mut planner = AutoSplitMergePlanner::new(enabled_config()).expect("valid config");
        let samples = vec![
            sample("a", 1, 1_000, 10, 50_000),
            sample("b", 2, 1_000, 10, 40_000),
            sample("c", 3, 1_000, 10, 30_000),
            sample("cold", 10, 1_000, 10, 1),
            sample("cold", 11, 1_000, 10, 1),
        ];

        // max_actions_per_cycle == 2: emits only the two hottest splits (a and b).
        let first = planner.evaluate(10_000, &catalog, &samples);
        assert_eq!(first.len(), 2);
        assert_eq!(first[0].collection(), "a");
        assert_eq!(first[1].collection(), "b");

        // During cooldown (10_000 + 30_000 < 70_000), a and b are skipped -> c splits and cold merges!
        let second = planner.evaluate(40_000, &catalog, &samples);
        assert_eq!(second.len(), 2);
        assert!(
            matches!(&second[0], SplitMergeAction::Split { collection, .. } if collection == "c")
        );
        assert!(matches!(
            &second[1],
            SplitMergeAction::Merge {
                collection,
                left_range_id: 10,
                right_range_id: 11,
                ..
            } if collection == "cold"
        ));

        // Failure backoff delays retries on collection "a" beyond single cooldown.
        planner.record_failure("a", 70_000);
        planner.record_failure("a", 70_000);
        assert_eq!(planner.consecutive_failures("a"), 2);
        assert!(planner.is_in_cooldown("a", 130_000));
        assert!(!planner.is_in_cooldown("a", 190_000));

        planner.record_success("a", 190_000);
        assert_eq!(planner.consecutive_failures("a"), 0);
        assert!(planner.is_in_cooldown("a", 200_000));
        assert!(!planner.is_in_cooldown("a", 250_000));
    }
}
