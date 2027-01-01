#![deny(
    clippy::unwrap_used,
    clippy::too_many_lines,
    clippy::cast_possible_truncation
)]

//! Pure, zero-IO cluster-wide HLC changefeed domain model and resolved-timestamp tracker.
//!
//! # Guarantees
//!
//! - Every changefeed event carries a [`ChangefeedHlc`] timestamp that forms a strict total order
//!   when paired with `(collection, range_id, entity_id)`.
//! - [`compute_global_resolved_hlc`] computes the global closed-timestamp watermark as the
//!   minimum high-water mark across every expected range covering `spec.collections`, and refuses
//!   to regress (`next > prev_resolved`) across range splits, merges, or leader elections.
//! - [`reconcile_range_split`] and [`reconcile_range_merge`] preserve conservative per-range
//!   cursors across online topology transitions so zero committed mutations are skipped.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use serde::{Deserialize, Serialize};

pub const MIN_CHANGEFEED_RESOLVED_INTERVAL_MS: u64 = 100;
pub const DEFAULT_CHANGEFEED_RESOLVED_INTERVAL_MS: u64 = 1_000;
pub const MAX_CHANGEFEED_RESOLVED_INTERVAL_MS: u64 = 300_000;

pub const MIN_CHANGEFEED_BATCH_ROWS: usize = 1;
pub const DEFAULT_CHANGEFEED_MAX_BATCH_ROWS: usize = 512;
pub const MAX_CHANGEFEED_BATCH_ROWS: usize = 4_096;

const _: () =
    assert!(MIN_CHANGEFEED_RESOLVED_INTERVAL_MS <= DEFAULT_CHANGEFEED_RESOLVED_INTERVAL_MS);
const _: () =
    assert!(DEFAULT_CHANGEFEED_RESOLVED_INTERVAL_MS <= MAX_CHANGEFEED_RESOLVED_INTERVAL_MS);
const _: () = assert!(MIN_CHANGEFEED_BATCH_ROWS <= DEFAULT_CHANGEFEED_MAX_BATCH_ROWS);
const _: () = assert!(DEFAULT_CHANGEFEED_MAX_BATCH_ROWS <= MAX_CHANGEFEED_BATCH_ROWS);

/// Pure zero-IO Hybrid Logical Clock timestamp representation for cluster changefeeds.
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
pub struct ChangefeedHlc {
    pub physical_ms: u64,
    pub logical: u32,
}

impl ChangefeedHlc {
    pub const ZERO: Self = Self {
        physical_ms: 0,
        logical: 0,
    };
    pub const MIN: Self = Self::ZERO;
    pub const MAX: Self = Self {
        physical_ms: u64::MAX,
        logical: u32::MAX,
    };

    #[inline]
    pub const fn from_parts(physical_ms: u64, logical: u32) -> Self {
        Self {
            physical_ms,
            logical,
        }
    }

    #[inline]
    pub const fn is_zero(self) -> bool {
        self.physical_ms == 0 && self.logical == 0
    }

    #[inline]
    pub const fn next_logical(self) -> Option<Self> {
        match self.logical.checked_add(1) {
            Some(logical) => Some(Self {
                physical_ms: self.physical_ms,
                logical,
            }),
            None => None,
        }
    }
}

impl fmt::Display for ChangefeedHlc {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}.{:010}", self.physical_ms, self.logical)
    }
}

/// Destination sink configured for a cluster changefeed job.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ChangefeedSinkKind {
    /// Bounded in-memory ring buffer queried via `GET /cluster/changefeeds/:id/events`.
    #[default]
    PollBuffer,
    /// Append-only newline-delimited JSON file sink.
    NdjsonFile { path: String },
    /// Bounded HTTP POST JSON webhook sink.
    Webhook {
        url: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        bearer_token: Option<String>,
    },
}

impl ChangefeedSinkKind {
    #[inline]
    pub const fn kind_name(&self) -> &'static str {
        match self {
            Self::PollBuffer => "poll_buffer",
            Self::NdjsonFile { .. } => "ndjson_file",
            Self::Webhook { .. } => "webhook",
        }
    }

    /// Validates sink parameters without performing any IO.
    pub fn validate(&self) -> Result<(), String> {
        match self {
            Self::PollBuffer => Ok(()),
            Self::NdjsonFile { path } => {
                if path.trim().is_empty() {
                    return Err("ndjson_file sink path must not be empty".to_owned());
                }
                if path.contains('\0') {
                    return Err("ndjson_file sink path must not contain NUL bytes".to_owned());
                }
                Ok(())
            }
            Self::Webhook { url, bearer_token } => {
                let trimmed = url.trim();
                if trimmed.is_empty() {
                    return Err("webhook sink url must not be empty".to_owned());
                }
                if trimmed.bytes().any(|byte| byte < 0x20 || byte == 0x7f) {
                    return Err("webhook sink url contains invalid control characters".to_owned());
                }
                let host_part = trimmed
                    .strip_prefix("https://")
                    .or_else(|| trimmed.strip_prefix("http://"))
                    .ok_or_else(|| {
                        "webhook sink url must use an http:// or https:// scheme".to_owned()
                    })?;
                if host_part.is_empty() || host_part.starts_with('/') {
                    return Err("webhook sink url must include a non-empty host".to_owned());
                }
                if let Some(token) = bearer_token {
                    if token.trim().is_empty() {
                        return Err(
                            "webhook sink bearer_token must not be empty when provided".to_owned()
                        );
                    }
                    if token.bytes().any(|byte| byte < 0x20 || byte == 0x7f) {
                        return Err(
                            "webhook sink bearer_token contains invalid control characters"
                                .to_owned(),
                        );
                    }
                }
                Ok(())
            }
        }
    }

    /// Returns a display-safe copy with any configured webhook secret redacted.
    pub fn redacted(&self) -> Self {
        match self {
            Self::PollBuffer => Self::PollBuffer,
            Self::NdjsonFile { path } => Self::NdjsonFile { path: path.clone() },
            Self::Webhook { url, bearer_token } => Self::Webhook {
                url: url.clone(),
                bearer_token: bearer_token.as_ref().map(|_| "[REDACTED]".to_owned()),
            },
        }
    }
}

fn default_resolved_interval_ms() -> u64 {
    DEFAULT_CHANGEFEED_RESOLVED_INTERVAL_MS
}

fn default_max_batch_rows() -> usize {
    DEFAULT_CHANGEFEED_MAX_BATCH_ROWS
}

/// Immutable user specification for a cluster-wide changefeed job.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChangefeedSpec {
    pub collections: Vec<String>,
    #[serde(default)]
    pub sink: ChangefeedSinkKind,
    #[serde(default)]
    pub start_hlc: ChangefeedHlc,
    #[serde(default = "default_resolved_interval_ms")]
    pub resolved_interval_ms: u64,
    #[serde(default)]
    pub include_before: bool,
    #[serde(default = "default_max_batch_rows")]
    pub max_batch_rows: usize,
}

impl ChangefeedSpec {
    /// Constructs a changefeed spec with default interval and batch limits.
    pub fn new(collections: Vec<String>, sink: ChangefeedSinkKind) -> Self {
        let mut spec = Self {
            collections,
            sink,
            start_hlc: ChangefeedHlc::ZERO,
            resolved_interval_ms: DEFAULT_CHANGEFEED_RESOLVED_INTERVAL_MS,
            include_before: false,
            max_batch_rows: DEFAULT_CHANGEFEED_MAX_BATCH_ROWS,
        };
        spec.normalize();
        spec
    }

    /// Deduplicates and sorts `collections` and clamps interval and batch limits.
    pub fn normalize(&mut self) {
        let mut seen = BTreeSet::new();
        let mut out = Vec::with_capacity(self.collections.len());
        for raw in &self.collections {
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                out.push(String::new());
            } else if seen.insert(trimmed.to_owned()) {
                out.push(trimmed.to_owned());
            }
        }
        out.sort();
        self.collections = out;
        self.resolved_interval_ms = self.resolved_interval_ms.clamp(
            MIN_CHANGEFEED_RESOLVED_INTERVAL_MS,
            MAX_CHANGEFEED_RESOLVED_INTERVAL_MS,
        );
        self.max_batch_rows = self
            .max_batch_rows
            .clamp(MIN_CHANGEFEED_BATCH_ROWS, MAX_CHANGEFEED_BATCH_ROWS);
    }

    /// Returns a normalized and validated copy of this specification.
    pub fn normalized(&self) -> Result<Self, String> {
        let mut copy = self.clone();
        copy.normalize();
        copy.validate()?;
        Ok(copy)
    }

    /// Validates all collections, sink parameters, and interval/batch bounds.
    pub fn validate(&self) -> Result<(), String> {
        if self.collections.is_empty() {
            return Err("changefeed spec must include at least one collection".to_owned());
        }
        let mut seen = BTreeSet::new();
        for name in &self.collections {
            if name.trim().is_empty() {
                return Err("changefeed collection name must not be empty".to_owned());
            }
            if name != name.trim() {
                return Err(format!(
                    "changefeed collection name '{name}' must not have leading or trailing whitespace"
                ));
            }
            if name.bytes().any(|byte| byte < 0x20 || byte == 0x7f) {
                return Err(format!(
                    "changefeed collection name '{name}' contains invalid control characters"
                ));
            }
            if !seen.insert(name.as_str()) {
                return Err(format!(
                    "changefeed spec contains duplicate collection '{name}'"
                ));
            }
        }
        self.sink.validate()?;
        if !(MIN_CHANGEFEED_RESOLVED_INTERVAL_MS..=MAX_CHANGEFEED_RESOLVED_INTERVAL_MS)
            .contains(&self.resolved_interval_ms)
        {
            return Err(format!(
                "resolved_interval_ms {} is out of bounds ({}..={})",
                self.resolved_interval_ms,
                MIN_CHANGEFEED_RESOLVED_INTERVAL_MS,
                MAX_CHANGEFEED_RESOLVED_INTERVAL_MS
            ));
        }
        if !(MIN_CHANGEFEED_BATCH_ROWS..=MAX_CHANGEFEED_BATCH_ROWS).contains(&self.max_batch_rows) {
            return Err(format!(
                "max_batch_rows {} is out of bounds ({}..={})",
                self.max_batch_rows, MIN_CHANGEFEED_BATCH_ROWS, MAX_CHANGEFEED_BATCH_ROWS
            ));
        }
        Ok(())
    }
}

/// Lifecycle status of a cluster changefeed job.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ChangefeedJobStatus {
    Running,
    Paused,
    Cancelled,
    Failed,
}

impl ChangefeedJobStatus {
    #[inline]
    pub const fn is_terminal(self) -> bool {
        matches!(self, Self::Cancelled | Self::Failed)
    }

    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Running => "running",
            Self::Paused => "paused",
            Self::Cancelled => "cancelled",
            Self::Failed => "failed",
        }
    }
}

impl fmt::Display for ChangefeedJobStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Durable resumable CDC cursor for a single `(collection, range_id)` shard.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RangeChangefeedCursor {
    pub collection: String,
    pub range_id: u64,
    pub owner_epoch: u64,
    pub high_water_hlc: ChangefeedHlc,
    pub last_entity_id: u64,
    pub events_emitted: u64,
}

impl RangeChangefeedCursor {
    pub fn initial(
        collection: String,
        range_id: u64,
        owner_epoch: u64,
        start_hlc: ChangefeedHlc,
    ) -> Self {
        Self {
            collection,
            range_id,
            owner_epoch,
            high_water_hlc: start_hlc,
            last_entity_id: 0,
            events_emitted: 0,
        }
    }

    pub fn key(&self) -> (String, u64) {
        (self.collection.clone(), self.range_id)
    }
}

mod cursor_map_serde {
    use std::collections::BTreeMap;

    use serde::de::Deserializer;
    use serde::ser::Serializer;
    use serde::{Deserialize, Serialize};

    use super::RangeChangefeedCursor;

    pub fn serialize<S>(
        cursors: &BTreeMap<(String, u64), RangeChangefeedCursor>,
        serializer: S,
    ) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let entries: Vec<&RangeChangefeedCursor> = cursors.values().collect();
        entries.serialize(serializer)
    }

    pub fn deserialize<'de, D>(
        deserializer: D,
    ) -> Result<BTreeMap<(String, u64), RangeChangefeedCursor>, D::Error>
    where
        D: Deserializer<'de>,
    {
        let entries = Vec::<RangeChangefeedCursor>::deserialize(deserializer)?;
        let mut map = BTreeMap::new();
        for cursor in entries {
            map.insert((cursor.collection.clone(), cursor.range_id), cursor);
        }
        Ok(map)
    }
}

/// Durable control-plane state of a single cluster-wide changefeed job.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChangefeedJob {
    pub job_id: String,
    pub spec: ChangefeedSpec,
    pub status: ChangefeedJobStatus,
    #[serde(default, with = "cursor_map_serde")]
    pub cursors: BTreeMap<(String, u64), RangeChangefeedCursor>,
    pub resolved_hlc: ChangefeedHlc,
    pub created_at_ms: u64,
    pub updated_at_ms: u64,
    pub events_emitted_total: u64,
    pub resolved_emitted_total: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

impl ChangefeedJob {
    #[inline]
    pub const fn is_terminal(&self) -> bool {
        self.status.is_terminal()
    }

    /// Returns a display-safe clone with sink credentials redacted.
    pub fn redacted_for_display(&self) -> Self {
        let mut copy = self.clone();
        copy.spec.sink = self.spec.sink.redacted();
        copy
    }
}

/// Classification of an emitted changefeed event.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ChangefeedEventKind {
    Insert,
    Update,
    Delete,
    Resolved,
}

impl ChangefeedEventKind {
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Insert => "insert",
            Self::Update => "update",
            Self::Delete => "delete",
            Self::Resolved => "resolved",
        }
    }
}

impl fmt::Display for ChangefeedEventKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Wire envelope emitted by a cluster changefeed for data mutations and resolved watermarks.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ChangefeedEnvelope {
    pub seq: u64,
    pub job_id: String,
    pub kind: ChangefeedEventKind,
    pub hlc: ChangefeedHlc,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub collection: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub range_id: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub entity_id: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub before: Option<serde_json::Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub after: Option<serde_json::Value>,
}

impl ChangefeedEnvelope {
    /// Builds a `Resolved` watermark envelope carrying no row payload.
    pub fn resolved(seq: u64, job_id: String, resolved_hlc: ChangefeedHlc) -> Self {
        Self {
            seq,
            job_id,
            kind: ChangefeedEventKind::Resolved,
            hlc: resolved_hlc,
            collection: None,
            range_id: None,
            entity_id: None,
            key: None,
            before: None,
            after: None,
        }
    }
}

/// Computes the next global monotonic resolved timestamp across `expected_ranges`.
///
/// Returns `None` when:
/// - `expected_ranges` is empty,
/// - any expected range does not yet have a recorded watermark, or
/// - `min(watermark for range in expected_ranges) <= prev_resolved` (preventing regression).
pub fn compute_global_resolved_hlc(
    prev_resolved: ChangefeedHlc,
    expected_ranges: &[(String, u64)],
    range_watermarks: &BTreeMap<(String, u64), ChangefeedHlc>,
) -> Option<ChangefeedHlc> {
    if expected_ranges.is_empty() {
        return None;
    }
    let mut min_hlc: Option<ChangefeedHlc> = None;
    for range_key in expected_ranges {
        let &watermark = range_watermarks.get(range_key)?;
        min_hlc = Some(match min_hlc {
            Some(current_min) => current_min.min(watermark),
            None => watermark,
        });
    }
    let candidate = min_hlc?;
    if candidate > prev_resolved {
        Some(candidate)
    } else {
        None
    }
}

/// Reconciles per-range cursors across an online range split so zero events are skipped.
///
/// The newly created `right_range_id` inherits `parent_range_id`'s `high_water_hlc` with
/// `last_entity_id = 0` so every mutation after the split point is observed on the right child.
pub fn reconcile_range_split(
    cursors: &mut BTreeMap<(String, u64), RangeChangefeedCursor>,
    collection: &str,
    parent_range_id: u64,
    right_range_id: u64,
    new_epoch: u64,
) {
    let parent_key = (collection.to_owned(), parent_range_id);
    if parent_range_id == right_range_id {
        if let Some(parent) = cursors.get_mut(&parent_key) {
            parent.owner_epoch = parent.owner_epoch.max(new_epoch);
        }
        return;
    }

    let inherited_hlc = match cursors.get_mut(&parent_key) {
        Some(parent) => {
            parent.owner_epoch = parent.owner_epoch.max(new_epoch);
            parent.high_water_hlc
        }
        None => ChangefeedHlc::ZERO,
    };

    let right_key = (collection.to_owned(), right_range_id);
    match cursors.get_mut(&right_key) {
        Some(existing) => {
            existing.owner_epoch = existing.owner_epoch.max(new_epoch);
        }
        None => {
            cursors.insert(
                right_key,
                RangeChangefeedCursor {
                    collection: collection.to_owned(),
                    range_id: right_range_id,
                    owner_epoch: new_epoch,
                    high_water_hlc: inherited_hlc,
                    last_entity_id: 0,
                    events_emitted: 0,
                },
            );
        }
    }
}

/// Reconciles per-range cursors across an online range merge so zero events are missed.
///
/// The surviving range takes the conservative minimum `high_water_hlc` across the surviving and
/// absorbed ranges so any lagging events from the absorbed range remain eligible for emission.
pub fn reconcile_range_merge(
    cursors: &mut BTreeMap<(String, u64), RangeChangefeedCursor>,
    collection: &str,
    surviving_range_id: u64,
    absorbed_range_id: u64,
    new_epoch: u64,
) {
    let surviving_key = (collection.to_owned(), surviving_range_id);
    if surviving_range_id == absorbed_range_id {
        if let Some(surviving) = cursors.get_mut(&surviving_key) {
            surviving.owner_epoch = surviving.owner_epoch.max(new_epoch);
        }
        return;
    }

    let absorbed_key = (collection.to_owned(), absorbed_range_id);
    let absorbed = cursors.remove(&absorbed_key);
    match (cursors.get_mut(&surviving_key), absorbed) {
        (Some(surviving), Some(absorbed)) => {
            let (min_hlc, min_eid) = match surviving.high_water_hlc.cmp(&absorbed.high_water_hlc) {
                std::cmp::Ordering::Less => (surviving.high_water_hlc, surviving.last_entity_id),
                std::cmp::Ordering::Greater => (absorbed.high_water_hlc, absorbed.last_entity_id),
                std::cmp::Ordering::Equal => (
                    surviving.high_water_hlc,
                    surviving.last_entity_id.min(absorbed.last_entity_id),
                ),
            };
            surviving.high_water_hlc = min_hlc;
            surviving.last_entity_id = min_eid;
            surviving.owner_epoch = surviving
                .owner_epoch
                .max(absorbed.owner_epoch)
                .max(new_epoch);
            surviving.events_emitted = surviving
                .events_emitted
                .saturating_add(absorbed.events_emitted);
        }
        (Some(surviving), None) => {
            surviving.owner_epoch = surviving.owner_epoch.max(new_epoch);
        }
        (None, Some(mut absorbed)) => {
            absorbed.range_id = surviving_range_id;
            absorbed.owner_epoch = absorbed.owner_epoch.max(new_epoch);
            cursors.insert(surviving_key, absorbed);
        }
        (None, None) => {}
    }
}

/// Stateful pure tracker maintaining per-range watermarks and the monotonic global resolved HLC.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ResolvedTimestampTracker {
    resolved_hlc: ChangefeedHlc,
    range_watermarks: BTreeMap<(String, u64), ChangefeedHlc>,
}

impl ResolvedTimestampTracker {
    pub fn new(initial_resolved_hlc: ChangefeedHlc) -> Self {
        Self {
            resolved_hlc: initial_resolved_hlc,
            range_watermarks: BTreeMap::new(),
        }
    }

    #[inline]
    pub const fn resolved_hlc(&self) -> ChangefeedHlc {
        self.resolved_hlc
    }

    pub fn range_watermarks(&self) -> &BTreeMap<(String, u64), ChangefeedHlc> {
        &self.range_watermarks
    }

    /// Monotonically raises the observed global resolved HLC (used during state rehydration).
    pub fn raise_resolved_hlc(&mut self, hlc: ChangefeedHlc) {
        if hlc > self.resolved_hlc {
            self.resolved_hlc = hlc;
        }
    }

    /// Monotonically records a range's closed watermark.
    pub fn record_range_watermark(
        &mut self,
        collection: impl Into<String>,
        range_id: u64,
        watermark: ChangefeedHlc,
    ) {
        let key = (collection.into(), range_id);
        let entry = self
            .range_watermarks
            .entry(key)
            .or_insert(ChangefeedHlc::ZERO);
        if watermark > *entry {
            *entry = watermark;
        }
    }

    /// Inherits `parent_range_id`'s watermark onto `right_range_id` across a range split.
    pub fn observe_split(&mut self, collection: &str, parent_range_id: u64, right_range_id: u64) {
        if parent_range_id == right_range_id {
            return;
        }
        let parent_key = (collection.to_owned(), parent_range_id);
        if let Some(&parent_watermark) = self.range_watermarks.get(&parent_key) {
            let right_key = (collection.to_owned(), right_range_id);
            self.range_watermarks
                .entry(right_key)
                .or_insert(parent_watermark);
        }
    }

    /// Conservatively combines surviving and absorbed range watermarks across a range merge.
    pub fn observe_merge(
        &mut self,
        collection: &str,
        surviving_range_id: u64,
        absorbed_range_id: u64,
    ) {
        if surviving_range_id == absorbed_range_id {
            return;
        }
        let absorbed = self
            .range_watermarks
            .remove(&(collection.to_owned(), absorbed_range_id));
        let surviving_key = (collection.to_owned(), surviving_range_id);
        match (self.range_watermarks.get_mut(&surviving_key), absorbed) {
            (Some(surv), Some(abs)) => {
                *surv = (*surv).min(abs);
            }
            (None, Some(abs)) => {
                self.range_watermarks.insert(surviving_key, abs);
            }
            _ => {}
        }
    }

    /// Drops watermarks for ranges that are no longer part of the active topology.
    pub fn retain_ranges(&mut self, active_ranges: &[(String, u64)]) {
        let active: BTreeSet<&(String, u64)> = active_ranges.iter().collect();
        self.range_watermarks.retain(|key, _| active.contains(key));
    }

    /// Computes and commits the next monotonic global resolved HLC if all ranges have advanced.
    pub fn advance(&mut self, expected_ranges: &[(String, u64)]) -> Option<ChangefeedHlc> {
        let next = compute_global_resolved_hlc(
            self.resolved_hlc,
            expected_ranges,
            &self.range_watermarks,
        )?;
        self.resolved_hlc = next;
        Some(next)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hlc(ms: u64, logical: u32) -> ChangefeedHlc {
        ChangefeedHlc::from_parts(ms, logical)
    }

    #[test]
    fn hlc_ordering_formatting_and_next_logical() {
        assert!(ChangefeedHlc::MIN.is_zero());
        assert_eq!(ChangefeedHlc::ZERO, ChangefeedHlc::MIN);
        assert!(hlc(100, 0) < hlc(100, 1));
        assert!(hlc(100, u32::MAX) < hlc(101, 0));
        assert!(hlc(101, 0) < ChangefeedHlc::MAX);
        assert_eq!(
            hlc(1_700_000_000_000, 42).to_string(),
            "1700000000000.0000000042"
        );
        assert_eq!(hlc(10, 5).next_logical(), Some(hlc(10, 6)));
        assert_eq!(hlc(10, u32::MAX).next_logical(), None);
    }

    #[test]
    fn spec_normalization_and_validation_enforce_bounds_and_sink_rules() {
        let raw = ChangefeedSpec {
            collections: vec!["users".to_owned(), "orders".to_owned(), "users".to_owned()],
            sink: ChangefeedSinkKind::PollBuffer,
            start_hlc: hlc(500, 1),
            resolved_interval_ms: 10,
            include_before: true,
            max_batch_rows: 100_000,
        };
        assert!(raw.validate().is_err());

        let normalized = raw.normalized().expect("normalize spec");
        assert_eq!(
            normalized.collections,
            vec!["orders".to_owned(), "users".to_owned()]
        );
        assert_eq!(
            normalized.resolved_interval_ms,
            MIN_CHANGEFEED_RESOLVED_INTERVAL_MS
        );
        assert_eq!(normalized.max_batch_rows, MAX_CHANGEFEED_BATCH_ROWS);

        let empty_cols = ChangefeedSpec {
            collections: vec![],
            sink: ChangefeedSinkKind::PollBuffer,
            start_hlc: ChangefeedHlc::ZERO,
            resolved_interval_ms: DEFAULT_CHANGEFEED_RESOLVED_INTERVAL_MS,
            include_before: false,
            max_batch_rows: DEFAULT_CHANGEFEED_MAX_BATCH_ROWS,
        };
        assert!(empty_cols.validate().is_err());

        let bad_file = ChangefeedSinkKind::NdjsonFile {
            path: "   ".to_owned(),
        };
        assert!(bad_file.validate().is_err());

        let bad_webhook_scheme = ChangefeedSinkKind::Webhook {
            url: "ftp://example.com/hook".to_owned(),
            bearer_token: None,
        };
        assert!(bad_webhook_scheme.validate().is_err());

        let bad_webhook_token = ChangefeedSinkKind::Webhook {
            url: "https://example.com/hook".to_owned(),
            bearer_token: Some("bad\ntoken".to_owned()),
        };
        assert!(bad_webhook_token.validate().is_err());

        let good_webhook = ChangefeedSinkKind::Webhook {
            url: "https://example.com/hook".to_owned(),
            bearer_token: Some("secret-token".to_owned()),
        };
        assert!(good_webhook.validate().is_ok());
        assert_eq!(
            good_webhook.redacted(),
            ChangefeedSinkKind::Webhook {
                url: "https://example.com/hook".to_owned(),
                bearer_token: Some("[REDACTED]".to_owned()),
            }
        );
    }

    #[test]
    fn compute_global_resolved_hlc_waits_for_all_ranges_and_never_regresses() {
        let expected = vec![
            ("orders".to_owned(), 1),
            ("orders".to_owned(), 2),
            ("users".to_owned(), 3),
        ];
        let mut watermarks = BTreeMap::new();
        assert_eq!(
            compute_global_resolved_hlc(ChangefeedHlc::ZERO, &[], &watermarks),
            None
        );

        // Missing range 3 -> cannot resolve yet.
        watermarks.insert(("orders".to_owned(), 1), hlc(200, 0));
        watermarks.insert(("orders".to_owned(), 2), hlc(150, 0));
        assert_eq!(
            compute_global_resolved_hlc(ChangefeedHlc::ZERO, &expected, &watermarks),
            None
        );

        // Range 3 joins at 120 -> global resolved is min(200, 150, 120) = 120.
        watermarks.insert(("users".to_owned(), 3), hlc(120, 4));
        let first = compute_global_resolved_hlc(ChangefeedHlc::ZERO, &expected, &watermarks);
        assert_eq!(first, Some(hlc(120, 4)));

        // Recomputing with same watermarks yields None (strict monotonicity).
        assert_eq!(
            compute_global_resolved_hlc(hlc(120, 4), &expected, &watermarks),
            None
        );

        // Even if a stale watermark regresses below prev_resolved, resolved NEVER regresses.
        watermarks.insert(("users".to_owned(), 3), hlc(110, 0));
        assert_eq!(
            compute_global_resolved_hlc(hlc(120, 4), &expected, &watermarks),
            None
        );

        // Once lagging range 3 catches up to 300, global min becomes 150 (range 2).
        watermarks.insert(("users".to_owned(), 3), hlc(300, 0));
        assert_eq!(
            compute_global_resolved_hlc(hlc(120, 4), &expected, &watermarks),
            Some(hlc(150, 0))
        );
    }

    #[test]
    fn reconcile_range_split_inherits_parent_hlc_onto_right_child() {
        let mut cursors = BTreeMap::new();
        cursors.insert(
            ("orders".to_owned(), 1),
            RangeChangefeedCursor {
                collection: "orders".to_owned(),
                range_id: 1,
                owner_epoch: 2,
                high_water_hlc: hlc(500, 3),
                last_entity_id: 77,
                events_emitted: 12,
            },
        );

        reconcile_range_split(&mut cursors, "orders", 1, 2, 5);

        let parent = cursors
            .get(&("orders".to_owned(), 1))
            .expect("parent cursor present");
        assert_eq!(parent.owner_epoch, 5);
        assert_eq!(parent.high_water_hlc, hlc(500, 3));
        assert_eq!(parent.last_entity_id, 77);

        let child = cursors
            .get(&("orders".to_owned(), 2))
            .expect("right child cursor created");
        assert_eq!(child.owner_epoch, 5);
        assert_eq!(child.high_water_hlc, hlc(500, 3));
        assert_eq!(child.last_entity_id, 0);
        assert_eq!(child.events_emitted, 0);
    }

    #[test]
    fn reconcile_range_merge_uses_conservative_minimum_and_preserves_monotonic_tracker() {
        let mut cursors = BTreeMap::new();
        cursors.insert(
            ("orders".to_owned(), 1),
            RangeChangefeedCursor {
                collection: "orders".to_owned(),
                range_id: 1,
                owner_epoch: 3,
                high_water_hlc: hlc(800, 0),
                last_entity_id: 40,
                events_emitted: 10,
            },
        );
        cursors.insert(
            ("orders".to_owned(), 2),
            RangeChangefeedCursor {
                collection: "orders".to_owned(),
                range_id: 2,
                owner_epoch: 4,
                high_water_hlc: hlc(650, 2),
                last_entity_id: 15,
                events_emitted: 7,
            },
        );

        reconcile_range_merge(&mut cursors, "orders", 1, 2, 6);
        assert!(!cursors.contains_key(&("orders".to_owned(), 2)));
        let surviving = cursors
            .get(&("orders".to_owned(), 1))
            .expect("surviving cursor present");
        assert_eq!(surviving.high_water_hlc, hlc(650, 2));
        assert_eq!(surviving.last_entity_id, 15);
        assert_eq!(surviving.owner_epoch, 6);
        assert_eq!(surviving.events_emitted, 17);

        // Tracker preserves global monotonicity across both split and merge.
        let mut tracker = ResolvedTimestampTracker::new(hlc(600, 0));
        tracker.record_range_watermark("orders", 1, hlc(800, 0));
        tracker.record_range_watermark("orders", 2, hlc(650, 2));
        assert_eq!(
            tracker.advance(&[("orders".to_owned(), 1), ("orders".to_owned(), 2)]),
            Some(hlc(650, 2))
        );
        tracker.observe_merge("orders", 1, 2);
        // After merge surviving watermark is 650.2 == resolved_hlc -> no regression.
        assert_eq!(tracker.advance(&[("orders".to_owned(), 1)]), None);
        tracker.record_range_watermark("orders", 1, hlc(900, 0));
        assert_eq!(
            tracker.advance(&[("orders".to_owned(), 1)]),
            Some(hlc(900, 0))
        );
    }

    #[test]
    fn status_transitions_and_job_json_roundtrip() {
        assert!(!ChangefeedJobStatus::Running.is_terminal());
        assert!(!ChangefeedJobStatus::Paused.is_terminal());
        assert!(ChangefeedJobStatus::Cancelled.is_terminal());
        assert!(ChangefeedJobStatus::Failed.is_terminal());
        assert_eq!(ChangefeedJobStatus::Running.to_string(), "running");
        assert_eq!(ChangefeedEventKind::Resolved.to_string(), "resolved");

        let mut cursors = BTreeMap::new();
        cursors.insert(
            ("orders".to_owned(), 7),
            RangeChangefeedCursor::initial("orders".to_owned(), 7, 2, hlc(1_000, 5)),
        );
        let job = ChangefeedJob {
            job_id: "cf-1".to_owned(),
            spec: ChangefeedSpec::new(vec!["orders".to_owned()], ChangefeedSinkKind::PollBuffer),
            status: ChangefeedJobStatus::Running,
            cursors,
            resolved_hlc: hlc(1_000, 5),
            created_at_ms: 1_000,
            updated_at_ms: 1_050,
            events_emitted_total: 3,
            resolved_emitted_total: 1,
            error: None,
        };
        let encoded = serde_json::to_string(&job).expect("serialize ChangefeedJob");
        let decoded: ChangefeedJob =
            serde_json::from_str(&encoded).expect("deserialize ChangefeedJob");
        assert_eq!(decoded, job);

        let resolved_env = ChangefeedEnvelope::resolved(4, "cf-1".to_owned(), hlc(1_000, 5));
        let env_json = serde_json::to_string(&resolved_env).expect("serialize envelope");
        let env_decoded: ChangefeedEnvelope =
            serde_json::from_str(&env_json).expect("deserialize envelope");
        assert_eq!(env_decoded, resolved_env);
    }
}
