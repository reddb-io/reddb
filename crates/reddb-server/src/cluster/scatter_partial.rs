//! Generic exact-once range cut verification across live moves and opt-in
//! partial-region scatter reporting (ADR 0089 Step 6).
//!
//! Generalizes distributed scatter cut verification beyond fixed `u16` hash
//! slots `[0, 16_384)` to arbitrary [`RangeBounds`] covering `LIST`, `RANGE`,
//! `HASH`, and composite partitions. Also provides:
//! - [`FragmentReconciliationPlan`] to retry only ranges affected by a
//!   mid-query move or split without discarding healthy unaffected region legs.
//! - [`PartialReadReport`] + [`build_scatter_report`] to fail closed when any
//!   region/partition is missing by default, or emit an explicit partial
//!   envelope that lists every omitted partition and marks missing regions
//!   `Missing` without ever synthesizing `0` rows or totals.

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use ::serde_json::{json, Map, Value};
use serde::{Deserialize, Serialize};

use super::cross_range::ReadFanoutPolicy;
use super::ownership::{RangeBound, RangeBounds};

/// Total ordering over [`RangeBound`] matching `ownership.rs`:
/// `Min < Key(lexicographical) < Max`.
pub fn cmp_range_bound(left: &RangeBound, right: &RangeBound) -> Ordering {
    match (left, right) {
        (RangeBound::Min, RangeBound::Min) | (RangeBound::Max, RangeBound::Max) => Ordering::Equal,
        (RangeBound::Min, _) | (_, RangeBound::Max) => Ordering::Less,
        (RangeBound::Max, _) | (_, RangeBound::Min) => Ordering::Greater,
        (RangeBound::Key(a), RangeBound::Key(b)) => a.cmp(b),
    }
}

/// Exact per-range ownership cut tuple generalizing `LegRangeCut` to arbitrary
/// half-open [`RangeBounds`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GenericRangeCut {
    pub range_id: u64,
    pub bounds: RangeBounds,
    pub ownership_epoch: u64,
    pub catalog_version: u64,
    pub region: String,
    pub owner_id: String,
}

impl GenericRangeCut {
    fn unchanged_identity(&self, other: &Self) -> bool {
        self.range_id == other.range_id
            && self.bounds == other.bounds
            && self.ownership_epoch == other.ownership_epoch
            && self.region == other.region
            && self.owner_id == other.owner_id
    }
}

/// Verified exact-once tiling summary produced by [`verify_exact_partition_coverage`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CutVerificationOutcome {
    pub catalog_version: u64,
    pub verified_range_ids: Vec<u64>,
    pub regions_covered: BTreeSet<String>,
    pub cut_count: usize,
}

/// Rejection reasons when served scatter cuts fail exact-once coverage checks.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CutVerificationError {
    InvalidCutMetadata {
        range_id: u64,
        reason: &'static str,
    },
    DuplicateRangeId {
        range_id: u64,
    },
    OutOfExpectedBounds {
        range_id: u64,
        cut_bounds: RangeBounds,
        expected_bounds: RangeBounds,
    },
    OverlappingRanges {
        left_range_id: u64,
        right_range_id: u64,
        overlap: RangeBounds,
    },
    MissingSpan {
        missing: RangeBounds,
    },
    CatalogVersionMismatch {
        expected: u64,
        observed: u64,
        range_id: u64,
    },
    UnexpectedPreservedCut {
        range_id: u64,
    },
}

impl fmt::Display for CutVerificationError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidCutMetadata { range_id, reason } => {
                write!(f, "invalid cut metadata for range {range_id}: {reason}")
            }
            Self::DuplicateRangeId { range_id } => {
                write!(f, "duplicate range_id {range_id} in served scatter cuts")
            }
            Self::OutOfExpectedBounds {
                range_id,
                cut_bounds,
                expected_bounds,
            } => write!(
                f,
                "served cut for range {range_id} ({cut_bounds}) extends outside expected \
                 bounds {expected_bounds}"
            ),
            Self::OverlappingRanges {
                left_range_id,
                right_range_id,
                overlap,
            } => write!(
                f,
                "overlapping scatter cuts between ranges {left_range_id} and {right_range_id} \
                 on {overlap}"
            ),
            Self::MissingSpan { missing } => {
                write!(f, "missing uncovered partition span {missing}")
            }
            Self::CatalogVersionMismatch {
                expected,
                observed,
                range_id,
            } => write!(
                f,
                "catalog version mismatch on range {range_id}: expected {expected}, \
                 observed {observed}"
            ),
            Self::UnexpectedPreservedCut { range_id } => write!(
                f,
                "preserved cut for range {range_id} does not match the reconciliation plan"
            ),
        }
    }
}

impl std::error::Error for CutVerificationError {}

/// Verify that `served_cuts` tile `expected_bounds` **exactly once** with zero
/// overlaps, zero gaps, and a single consistent `catalog_version`.
pub fn verify_exact_partition_coverage(
    expected_bounds: &RangeBounds,
    served_cuts: &[GenericRangeCut],
) -> Result<CutVerificationOutcome, CutVerificationError> {
    let sorted = verify_tiling_and_metadata(expected_bounds, served_cuts)?;
    let expected_version = sorted[0].catalog_version;
    for cut in &sorted[1..] {
        if cut.catalog_version != expected_version {
            return Err(CutVerificationError::CatalogVersionMismatch {
                expected: expected_version,
                observed: cut.catalog_version,
                range_id: cut.range_id,
            });
        }
    }
    Ok(build_verification_outcome(expected_version, &sorted))
}

/// Failure planning a fragment reconciliation across a catalog version bump.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReconciliationError {
    EmptyPlan,
    CatalogVersionRegressed {
        original: u64,
        updated: u64,
    },
    InconsistentCatalogVersion {
        expected: u64,
        observed: u64,
        range_id: u64,
    },
    InvalidCatalogCut(CutVerificationError),
}

impl fmt::Display for ReconciliationError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EmptyPlan => {
                write!(
                    f,
                    "reconciliation requires non-empty original and updated plans"
                )
            }
            Self::CatalogVersionRegressed { original, updated } => write!(
                f,
                "updated catalog_version {updated} regressed below original {original}"
            ),
            Self::InconsistentCatalogVersion {
                expected,
                observed,
                range_id,
            } => write!(
                f,
                "plan has inconsistent catalog_version on range {range_id}: expected {expected}, \
                 observed {observed}"
            ),
            Self::InvalidCatalogCut(err) => {
                write!(f, "invalid catalog cut during reconciliation: {err}")
            }
        }
    }
}

impl std::error::Error for ReconciliationError {}

/// Targeted retry plan produced when one or more ranges move or split mid-query.
///
/// Healthy unaffected region legs remain in `preserved_cuts`; only affected
/// fragments appear in `retry_cuts`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FragmentReconciliationPlan {
    pub original_catalog_version: u64,
    pub updated_catalog_version: u64,
    pub preserved_cuts: Vec<GenericRangeCut>,
    pub retry_cuts: Vec<GenericRangeCut>,
    pub discarded_range_ids: Vec<u64>,
}

impl FragmentReconciliationPlan {
    /// Compute the minimal set of affected range fragments to retry when the
    /// catalog advances from `original_plan` to `updated_catalog`.
    pub fn compute(
        original_plan: &[GenericRangeCut],
        updated_catalog: &[GenericRangeCut],
    ) -> Result<Self, ReconciliationError> {
        let original_catalog_version = uniform_catalog_version(original_plan)?;
        let updated_catalog_version = uniform_catalog_version(updated_catalog)?;
        if updated_catalog_version < original_catalog_version {
            return Err(ReconciliationError::CatalogVersionRegressed {
                original: original_catalog_version,
                updated: updated_catalog_version,
            });
        }
        verify_non_overlapping_plan(updated_catalog)
            .map_err(ReconciliationError::InvalidCatalogCut)?;

        let original_by_id: BTreeMap<u64, &GenericRangeCut> = original_plan
            .iter()
            .map(|cut| (cut.range_id, cut))
            .collect();

        let mut preserved_cuts = Vec::new();
        let mut retry_cuts = Vec::new();
        let mut preserved_ids = BTreeSet::new();

        for updated in updated_catalog {
            match original_by_id.get(&updated.range_id).copied() {
                Some(original) if original.unchanged_identity(updated) => {
                    preserved_ids.insert(updated.range_id);
                    preserved_cuts.push(original.clone());
                }
                _ => retry_cuts.push(updated.clone()),
            }
        }

        let mut discarded_range_ids: Vec<u64> = original_plan
            .iter()
            .map(|cut| cut.range_id)
            .filter(|id| !preserved_ids.contains(id))
            .collect();
        discarded_range_ids.sort_unstable();

        preserved_cuts.sort_by(cmp_cuts);
        retry_cuts.sort_by(cmp_cuts);

        Ok(Self {
            original_catalog_version,
            updated_catalog_version,
            preserved_cuts,
            retry_cuts,
            discarded_range_ids,
        })
    }

    /// Verify that combining preserved healthy cuts (at `original_catalog_version`)
    /// with retried affected cuts (at `updated_catalog_version`) tiles
    /// `expected_bounds` **exactly once**.
    pub fn verify_reconciled_coverage(
        &self,
        expected_bounds: &RangeBounds,
        preserved_served: &[GenericRangeCut],
        retried_served: &[GenericRangeCut],
    ) -> Result<CutVerificationOutcome, CutVerificationError> {
        for cut in preserved_served {
            if cut.catalog_version != self.original_catalog_version {
                return Err(CutVerificationError::CatalogVersionMismatch {
                    expected: self.original_catalog_version,
                    observed: cut.catalog_version,
                    range_id: cut.range_id,
                });
            }
            let planned = self
                .preserved_cuts
                .iter()
                .any(|planned| planned.unchanged_identity(cut));
            if !planned {
                return Err(CutVerificationError::UnexpectedPreservedCut {
                    range_id: cut.range_id,
                });
            }
        }
        for cut in retried_served {
            if cut.catalog_version != self.updated_catalog_version {
                return Err(CutVerificationError::CatalogVersionMismatch {
                    expected: self.updated_catalog_version,
                    observed: cut.catalog_version,
                    range_id: cut.range_id,
                });
            }
        }

        let mut combined = Vec::with_capacity(preserved_served.len() + retried_served.len());
        combined.extend(preserved_served.iter().cloned());
        combined.extend(retried_served.iter().cloned());

        let sorted = verify_tiling_and_metadata(expected_bounds, &combined)?;
        Ok(build_verification_outcome(
            self.updated_catalog_version,
            &sorted,
        ))
    }
}

/// Completeness status for a distributed scatter read.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReadCompleteness {
    Complete,
    Partial,
}

impl ReadCompleteness {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Complete => "complete",
            Self::Partial => "partial",
        }
    }
}

impl fmt::Display for ReadCompleteness {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Per-region freshness and availability status for a scatter dashboard query.
///
/// Missing regions never carry synthesized `0` LSNs, counts, or totals.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum RegionFreshnessStatus {
    Present {
        applied_lsn: u64,
        lag_ms: u64,
        max_event_ts_ns: Option<i64>,
    },
    Missing {
        reason: String,
    },
    Stale {
        applied_lsn: u64,
        lag_ms: u64,
    },
}

/// Explicit record of one logical/physical partition omitted from a partial read.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct OmittedPartition {
    pub collection: String,
    pub range_id: u64,
    pub region: String,
    pub reason: String,
}

/// Fail-closed error returned by [`build_scatter_report`] when `allow_partial`
/// is `false` and one or more regions or partitions are missing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScatterIncompleteError {
    pub catalog_version: u64,
    pub omitted_partitions: Vec<OmittedPartition>,
    pub missing_regions: Vec<String>,
}

impl fmt::Display for ScatterIncompleteError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "incomplete scatter read at catalog_version {}: {} omitted partition(s), \
             missing regions [{}]",
            self.catalog_version,
            self.omitted_partitions.len(),
            self.missing_regions.join(", ")
        )
    }
}

impl std::error::Error for ScatterIncompleteError {}

/// Canonical scatter completeness and per-region freshness report.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PartialReadReport {
    pub completeness: ReadCompleteness,
    pub catalog_version: u64,
    pub omitted_partitions: Vec<OmittedPartition>,
    pub regions: BTreeMap<String, RegionFreshnessStatus>,
}

impl PartialReadReport {
    pub fn is_complete(&self) -> bool {
        self.completeness == ReadCompleteness::Complete
    }

    pub fn is_partial(&self) -> bool {
        self.completeness == ReadCompleteness::Partial
    }

    /// Canonically sorted names of all regions marked [`RegionFreshnessStatus::Missing`].
    pub fn missing_regions(&self) -> Vec<&str> {
        self.regions
            .iter()
            .filter_map(|(region, status)| match status {
                RegionFreshnessStatus::Missing { .. } => Some(region.as_str()),
                RegionFreshnessStatus::Present { .. } | RegionFreshnessStatus::Stale { .. } => None,
            })
            .collect()
    }

    /// Deterministic JSON envelope suitable for HTTP/dashboard metadata.
    ///
    /// Missing regions emit `{"status": "missing", "reason": ...}` with zero
    /// synthesized numeric totals or LSNs.
    pub fn to_json_value(&self) -> Value {
        let omitted: Vec<Value> = self
            .omitted_partitions
            .iter()
            .map(|part| {
                json!({
                    "collection": part.collection,
                    "range_id": part.range_id,
                    "region": part.region,
                    "reason": part.reason,
                })
            })
            .collect();

        let mut regions_map = Map::new();
        for (region, status) in &self.regions {
            let entry = match status {
                RegionFreshnessStatus::Present {
                    applied_lsn,
                    lag_ms,
                    max_event_ts_ns,
                } => json!({
                    "status": "present",
                    "applied_lsn": applied_lsn,
                    "lag_ms": lag_ms,
                    "max_event_ts_ns": max_event_ts_ns,
                }),
                RegionFreshnessStatus::Missing { reason } => json!({
                    "status": "missing",
                    "reason": reason,
                }),
                RegionFreshnessStatus::Stale {
                    applied_lsn,
                    lag_ms,
                } => json!({
                    "status": "stale",
                    "applied_lsn": applied_lsn,
                    "lag_ms": lag_ms,
                }),
            };
            regions_map.insert(region.clone(), entry);
        }

        json!({
            "completeness": self.completeness.as_str(),
            "catalog_version": self.catalog_version,
            "omitted_partitions": omitted,
            "regions": Value::Object(regions_map),
        })
    }
}

/// Extract the `allow_partial` posture from a [`ReadFanoutPolicy`].
pub fn allow_partial_from_fanout_policy(policy: ReadFanoutPolicy) -> bool {
    matches!(
        policy,
        ReadFanoutPolicy::ExplicitFanout {
            allow_partial: true,
            ..
        }
    )
}

/// Build a [`PartialReadReport`], failing closed with [`ScatterIncompleteError`]
/// when `allow_partial` is `false` and any region or partition is missing.
pub fn build_scatter_report(
    allow_partial: bool,
    catalog_version: u64,
    mut regions: BTreeMap<String, RegionFreshnessStatus>,
    mut omitted_partitions: Vec<OmittedPartition>,
) -> Result<PartialReadReport, ScatterIncompleteError> {
    omitted_partitions.sort();
    omitted_partitions.dedup();

    for omitted in &omitted_partitions {
        regions
            .entry(omitted.region.clone())
            .or_insert_with(|| RegionFreshnessStatus::Missing {
                reason: omitted.reason.clone(),
            });
    }

    let missing_regions: Vec<String> = regions
        .iter()
        .filter_map(|(region, status)| match status {
            RegionFreshnessStatus::Missing { .. } => Some(region.clone()),
            RegionFreshnessStatus::Present { .. } | RegionFreshnessStatus::Stale { .. } => None,
        })
        .collect();

    let has_missing = !omitted_partitions.is_empty() || !missing_regions.is_empty();
    if has_missing && !allow_partial {
        return Err(ScatterIncompleteError {
            catalog_version,
            omitted_partitions,
            missing_regions,
        });
    }

    let completeness = if has_missing {
        ReadCompleteness::Partial
    } else {
        ReadCompleteness::Complete
    };
    assert!(
        completeness == ReadCompleteness::Partial
            || (omitted_partitions.is_empty() && missing_regions.is_empty()),
        "invariant: Complete report cannot contain omitted partitions or missing regions"
    );

    Ok(PartialReadReport {
        completeness,
        catalog_version,
        omitted_partitions,
        regions,
    })
}

fn cmp_cuts(a: &GenericRangeCut, b: &GenericRangeCut) -> Ordering {
    cmp_range_bound(a.bounds.lower(), b.bounds.lower())
        .then_with(|| cmp_range_bound(a.bounds.upper(), b.bounds.upper()))
        .then_with(|| a.range_id.cmp(&b.range_id))
}

fn verify_tiling_and_metadata<'a>(
    expected_bounds: &RangeBounds,
    served_cuts: &'a [GenericRangeCut],
) -> Result<Vec<&'a GenericRangeCut>, CutVerificationError> {
    if served_cuts.is_empty() {
        return Err(CutVerificationError::MissingSpan {
            missing: expected_bounds.clone(),
        });
    }
    let mut seen_ids = BTreeSet::new();
    for cut in served_cuts {
        if cut.ownership_epoch == 0 {
            return Err(CutVerificationError::InvalidCutMetadata {
                range_id: cut.range_id,
                reason: "ownership_epoch must be >= 1",
            });
        }
        if cut.catalog_version == 0 {
            return Err(CutVerificationError::InvalidCutMetadata {
                range_id: cut.range_id,
                reason: "catalog_version must be >= 1",
            });
        }
        if !seen_ids.insert(cut.range_id) {
            return Err(CutVerificationError::DuplicateRangeId {
                range_id: cut.range_id,
            });
        }
        if cmp_range_bound(cut.bounds.lower(), expected_bounds.lower()) == Ordering::Less
            || cmp_range_bound(cut.bounds.upper(), expected_bounds.upper()) == Ordering::Greater
        {
            return Err(CutVerificationError::OutOfExpectedBounds {
                range_id: cut.range_id,
                cut_bounds: cut.bounds.clone(),
                expected_bounds: expected_bounds.clone(),
            });
        }
    }

    let mut sorted: Vec<&GenericRangeCut> = served_cuts.iter().collect();
    sorted.sort_by(|a, b| cmp_cuts(a, b));

    // Check overlaps across all adjacent pairs before gaps so double-counting is
    // never masked by an unrelated gap.
    for pair in sorted.windows(2) {
        let (prev, curr) = (pair[0], pair[1]);
        if cmp_range_bound(curr.bounds.lower(), prev.bounds.upper()) == Ordering::Less {
            let overlap = prev
                .bounds
                .intersection(&curr.bounds)
                .expect("invariant: curr.lower < prev.upper guarantees intersection");
            return Err(CutVerificationError::OverlappingRanges {
                left_range_id: prev.range_id,
                right_range_id: curr.range_id,
                overlap,
            });
        }
    }

    // Check leading, interior, and trailing gaps.
    if cmp_range_bound(sorted[0].bounds.lower(), expected_bounds.lower()) == Ordering::Greater {
        let missing = RangeBounds::new(
            expected_bounds.lower().clone(),
            sorted[0].bounds.lower().clone(),
        )
        .expect("invariant: expected lower < first cut lower");
        return Err(CutVerificationError::MissingSpan { missing });
    }
    for pair in sorted.windows(2) {
        let (prev, curr) = (pair[0], pair[1]);
        if cmp_range_bound(curr.bounds.lower(), prev.bounds.upper()) == Ordering::Greater {
            let missing =
                RangeBounds::new(prev.bounds.upper().clone(), curr.bounds.lower().clone())
                    .expect("invariant: prev upper < curr lower");
            return Err(CutVerificationError::MissingSpan { missing });
        }
    }
    let last = sorted[sorted.len() - 1];
    if cmp_range_bound(last.bounds.upper(), expected_bounds.upper()) == Ordering::Less {
        let missing =
            RangeBounds::new(last.bounds.upper().clone(), expected_bounds.upper().clone())
                .expect("invariant: last cut upper < expected upper");
        return Err(CutVerificationError::MissingSpan { missing });
    }

    Ok(sorted)
}

fn verify_non_overlapping_plan(cuts: &[GenericRangeCut]) -> Result<(), CutVerificationError> {
    let mut seen_ids = BTreeSet::new();
    for cut in cuts {
        if cut.ownership_epoch == 0 {
            return Err(CutVerificationError::InvalidCutMetadata {
                range_id: cut.range_id,
                reason: "ownership_epoch must be >= 1",
            });
        }
        if !seen_ids.insert(cut.range_id) {
            return Err(CutVerificationError::DuplicateRangeId {
                range_id: cut.range_id,
            });
        }
    }
    let mut sorted: Vec<&GenericRangeCut> = cuts.iter().collect();
    sorted.sort_by(|a, b| cmp_cuts(a, b));
    for pair in sorted.windows(2) {
        let (prev, curr) = (pair[0], pair[1]);
        if cmp_range_bound(curr.bounds.lower(), prev.bounds.upper()) == Ordering::Less {
            let overlap = prev
                .bounds
                .intersection(&curr.bounds)
                .expect("invariant: curr.lower < prev.upper guarantees intersection");
            return Err(CutVerificationError::OverlappingRanges {
                left_range_id: prev.range_id,
                right_range_id: curr.range_id,
                overlap,
            });
        }
    }
    Ok(())
}

fn uniform_catalog_version(cuts: &[GenericRangeCut]) -> Result<u64, ReconciliationError> {
    let Some(first) = cuts.first() else {
        return Err(ReconciliationError::EmptyPlan);
    };
    if first.catalog_version == 0 {
        return Err(ReconciliationError::InvalidCatalogCut(
            CutVerificationError::InvalidCutMetadata {
                range_id: first.range_id,
                reason: "catalog_version must be >= 1",
            },
        ));
    }
    for cut in &cuts[1..] {
        if cut.catalog_version != first.catalog_version {
            return Err(ReconciliationError::InconsistentCatalogVersion {
                expected: first.catalog_version,
                observed: cut.catalog_version,
                range_id: cut.range_id,
            });
        }
    }
    Ok(first.catalog_version)
}

fn build_verification_outcome(
    catalog_version: u64,
    sorted: &[&GenericRangeCut],
) -> CutVerificationOutcome {
    let verified_range_ids: Vec<u64> = sorted.iter().map(|cut| cut.range_id).collect();
    let regions_covered: BTreeSet<String> = sorted.iter().map(|cut| cut.region.clone()).collect();
    CutVerificationOutcome {
        catalog_version,
        verified_range_ids,
        regions_covered,
        cut_count: sorted.len(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cluster::cross_range::ReadFanoutBudget;

    fn bounds(lower: RangeBound, upper: RangeBound) -> RangeBounds {
        RangeBounds::new(lower, upper).expect("invariant: test range bounds are strictly ordered")
    }

    fn cut(
        range_id: u64,
        bounds: RangeBounds,
        epoch: u64,
        catalog_version: u64,
        region: &str,
        owner_id: &str,
    ) -> GenericRangeCut {
        GenericRangeCut {
            range_id,
            bounds,
            ownership_epoch: epoch,
            catalog_version,
            region: region.to_owned(),
            owner_id: owner_id.to_owned(),
        }
    }

    #[test]
    fn verifies_exact_composite_range_coverage_and_rejects_gaps_and_catalog_mismatch() {
        let ap_bounds = bounds(RangeBound::Min, RangeBound::key(b"eu:2026-01"));
        let eu_bounds = bounds(
            RangeBound::key(b"eu:2026-01"),
            RangeBound::key(b"us:2026-01"),
        );
        let us_bounds = bounds(RangeBound::key(b"us:2026-01"), RangeBound::Max);

        // Unordered input still verifies cleanly when exact tiling holds.
        let served = vec![
            cut(30, us_bounds.clone(), 2, 15, "us-east", "us-1"),
            cut(10, ap_bounds.clone(), 1, 15, "ap-south", "ap-1"),
            cut(20, eu_bounds.clone(), 4, 15, "eu-west", "eu-1"),
        ];
        let outcome = verify_exact_partition_coverage(&RangeBounds::full(), &served)
            .expect("invariant: exact composite tiling succeeds");
        assert_eq!(outcome.catalog_version, 15);
        assert_eq!(outcome.verified_range_ids, vec![10, 20, 30]);
        assert_eq!(outcome.cut_count, 3);
        assert_eq!(
            outcome.regions_covered,
            BTreeSet::from([
                "ap-south".to_owned(),
                "eu-west".to_owned(),
                "us-east".to_owned(),
            ])
        );

        // Interior gap rejected as MissingSpan.
        let with_gap = vec![
            cut(10, ap_bounds.clone(), 1, 15, "ap-south", "ap-1"),
            cut(30, us_bounds.clone(), 2, 15, "us-east", "us-1"),
        ];
        assert_eq!(
            verify_exact_partition_coverage(&RangeBounds::full(), &with_gap)
                .expect_err("missing EU span must fail"),
            CutVerificationError::MissingSpan {
                missing: eu_bounds.clone(),
            }
        );

        // Catalog version mismatch across legs rejected even when tiling matches.
        let stale_leg = vec![
            cut(10, ap_bounds, 1, 15, "ap-south", "ap-1"),
            cut(20, eu_bounds, 4, 14, "eu-west", "eu-1"),
            cut(30, us_bounds, 2, 15, "us-east", "us-1"),
        ];
        assert_eq!(
            verify_exact_partition_coverage(&RangeBounds::full(), &stale_leg)
                .expect_err("stale catalog leg must fail"),
            CutVerificationError::CatalogVersionMismatch {
                expected: 15,
                observed: 14,
                range_id: 20,
            }
        );
    }

    #[test]
    fn overlap_double_count_during_mid_query_move_is_rejected() {
        let ap_bounds = bounds(RangeBound::Min, RangeBound::key(b"eu:00"));
        let eu_old_bounds = bounds(RangeBound::key(b"eu:00"), RangeBound::key(b"us:00"));
        let eu_split_upper = bounds(RangeBound::key(b"eu:80"), RangeBound::key(b"us:00"));
        let us_bounds = bounds(RangeBound::key(b"us:00"), RangeBound::Max);

        // Old owner served pre-split [eu:00, us:00) at v5 while new owner also
        // served moved split child [eu:80, us:00) at v6: double-count overlap!
        let served = vec![
            cut(1, ap_bounds, 1, 5, "ap-south", "ap-1"),
            cut(2, eu_old_bounds, 2, 5, "eu-west", "eu-1"),
            cut(4, eu_split_upper.clone(), 1, 6, "eu-west", "eu-2"),
            cut(3, us_bounds, 1, 5, "us-east", "us-1"),
        ];

        let err = verify_exact_partition_coverage(&RangeBounds::full(), &served)
            .expect_err("overlapping mid-query move cuts must be rejected");
        assert_eq!(
            err,
            CutVerificationError::OverlappingRanges {
                left_range_id: 2,
                right_range_id: 4,
                overlap: eu_split_upper,
            }
        );
    }

    #[test]
    fn fragment_reconciliation_retries_only_moved_range_and_preserves_healthy_regions() {
        let ap_bounds = bounds(RangeBound::Min, RangeBound::key(b"eu:00"));
        let eu_full = bounds(RangeBound::key(b"eu:00"), RangeBound::key(b"us:00"));
        let eu_lower = bounds(RangeBound::key(b"eu:00"), RangeBound::key(b"eu:80"));
        let eu_upper = bounds(RangeBound::key(b"eu:80"), RangeBound::key(b"us:00"));
        let us_bounds = bounds(RangeBound::key(b"us:00"), RangeBound::Max);

        let ap_v10 = cut(1, ap_bounds.clone(), 1, 10, "ap-south", "ap-1");
        let eu_v10 = cut(2, eu_full, 2, 10, "eu-west", "eu-1");
        let us_v10 = cut(3, us_bounds.clone(), 1, 10, "us-east", "us-1");

        // Mid-query, EU range 2 splits into retained range 2 (epoch 3) + moved
        // range 4 (eu-2, epoch 1) at catalog_version 11. AP and US are untouched.
        let ap_v11 = cut(1, ap_bounds, 1, 11, "ap-south", "ap-1");
        let eu_lower_v11 = cut(2, eu_lower, 3, 11, "eu-west", "eu-1");
        let eu_upper_v11 = cut(4, eu_upper, 1, 11, "eu-west", "eu-2");
        let us_v11 = cut(3, us_bounds, 1, 11, "us-east", "us-1");

        let plan = FragmentReconciliationPlan::compute(
            &[ap_v10.clone(), eu_v10, us_v10.clone()],
            &[ap_v11, eu_lower_v11.clone(), eu_upper_v11.clone(), us_v11],
        )
        .expect("invariant: valid reconciliation plan");

        assert_eq!(plan.original_catalog_version, 10);
        assert_eq!(plan.updated_catalog_version, 11);
        // Healthy AP and US legs are preserved, NOT retried.
        assert_eq!(plan.preserved_cuts, vec![ap_v10.clone(), us_v10.clone()]);
        // Only the split EU fragments are scheduled for retry.
        assert_eq!(
            plan.retry_cuts,
            vec![eu_lower_v11.clone(), eu_upper_v11.clone()]
        );
        assert_eq!(plan.discarded_range_ids, vec![2]);

        let verified = plan
            .verify_reconciled_coverage(
                &RangeBounds::full(),
                &[ap_v10, us_v10],
                &[eu_lower_v11, eu_upper_v11],
            )
            .expect("invariant: reconciled preserved + retried cuts tile exactly once");
        assert_eq!(verified.catalog_version, 11);
        assert_eq!(verified.verified_range_ids, vec![1, 2, 4, 3]);
    }

    #[test]
    fn scatter_partial_report_marks_killed_region_missing_without_synthesizing_zero() {
        let mut regions = BTreeMap::new();
        regions.insert(
            "us-east".to_owned(),
            RegionFreshnessStatus::Present {
                applied_lsn: 500,
                lag_ms: 4,
                max_event_ts_ns: Some(1_700_000_000_000),
            },
        );
        regions.insert(
            "ap-south".to_owned(),
            RegionFreshnessStatus::Stale {
                applied_lsn: 480,
                lag_ms: 1_200,
            },
        );
        regions.insert(
            "eu-west".to_owned(),
            RegionFreshnessStatus::Missing {
                reason: "region eu-west unreachable after node kill".to_owned(),
            },
        );
        let omitted = vec![
            OmittedPartition {
                collection: "metrics".to_owned(),
                range_id: 22,
                region: "eu-west".to_owned(),
                reason: "region eu-west unreachable after node kill".to_owned(),
            },
            OmittedPartition {
                collection: "metrics".to_owned(),
                range_id: 21,
                region: "eu-west".to_owned(),
                reason: "region eu-west unreachable after node kill".to_owned(),
            },
        ];

        // Default ReadFanoutPolicy (allow_partial = false) fails closed!
        let strict_policy = ReadFanoutPolicy::explicit(ReadFanoutBudget::default());
        assert!(!allow_partial_from_fanout_policy(strict_policy));
        let err = build_scatter_report(
            allow_partial_from_fanout_policy(strict_policy),
            19,
            regions.clone(),
            omitted.clone(),
        )
        .expect_err("allow_partial=false must fail closed on missing region");
        assert_eq!(err.catalog_version, 19);
        assert_eq!(err.missing_regions, vec!["eu-west".to_owned()]);
        assert_eq!(err.omitted_partitions.len(), 2);

        // Explicit opt-in (allow_partial = true) emits Partial report listing every
        // omitted partition in deterministic order and marking eu-west Missing
        // with zero synthesized numeric fields.
        let partial_policy = strict_policy.allowing_partial();
        assert!(allow_partial_from_fanout_policy(partial_policy));
        let report = build_scatter_report(
            allow_partial_from_fanout_policy(partial_policy),
            19,
            regions,
            omitted,
        )
        .expect("invariant: allow_partial=true returns explicit partial report");

        assert!(report.is_partial());
        assert!(!report.is_complete());
        assert_eq!(report.completeness, ReadCompleteness::Partial);
        assert_eq!(report.missing_regions(), vec!["eu-west"]);
        assert_eq!(report.omitted_partitions[0].range_id, 21);
        assert_eq!(report.omitted_partitions[1].range_id, 22);

        let payload = report.to_json_value();
        assert_eq!(payload["completeness"], json!("partial"));
        assert_eq!(payload["catalog_version"], json!(19));
        let eu_obj = payload["regions"]["eu-west"]
            .as_object()
            .expect("invariant: missing region serializes as object");
        assert_eq!(eu_obj.get("status"), Some(&json!("missing")));
        assert_eq!(
            eu_obj.get("reason"),
            Some(&json!("region eu-west unreachable after node kill"))
        );
        // Never synthesize zero counts/LSNs/totals for a missing region.
        assert!(!eu_obj.contains_key("applied_lsn"));
        assert!(!eu_obj.contains_key("lag_ms"));
        assert!(!eu_obj.contains_key("rows"));
        assert!(!eu_obj.contains_key("total"));

        let omitted_json = payload["omitted_partitions"]
            .as_array()
            .expect("invariant: omitted_partitions is a JSON array");
        assert_eq!(omitted_json.len(), 2);
        assert_eq!(omitted_json[0]["range_id"], json!(21));
        assert_eq!(omitted_json[1]["range_id"], json!(22));
    }

    #[test]
    fn complete_scatter_report_and_unrecorded_omitted_region_promotion() {
        let mut complete_regions = BTreeMap::new();
        complete_regions.insert(
            "us-east".to_owned(),
            RegionFreshnessStatus::Present {
                applied_lsn: 90,
                lag_ms: 2,
                max_event_ts_ns: Some(42),
            },
        );
        let report = build_scatter_report(false, 7, complete_regions.clone(), Vec::new())
            .expect("invariant: complete scatter succeeds with allow_partial=false");
        assert!(report.is_complete());
        assert_eq!(report.to_json_value()["completeness"], json!("complete"));

        // If an omitted partition references a region omitted from `regions`,
        // build_scatter_report promotes that region explicitly to Missing.
        let omitted = vec![OmittedPartition {
            collection: "logs".to_owned(),
            range_id: 99,
            region: "sa-east".to_owned(),
            reason: "rpc timeout".to_owned(),
        }];
        let partial = build_scatter_report(true, 8, complete_regions, omitted)
            .expect("invariant: allow_partial=true returns partial report");
        assert_eq!(
            partial.regions.get("sa-east"),
            Some(&RegionFreshnessStatus::Missing {
                reason: "rpc timeout".to_owned(),
            })
        );
    }
}
