//! Continuous aggregates — incremental time-bucket materialisations.
//!
//! A continuous aggregate keeps the result of
//!
//! ```sql
//! SELECT time_bucket('5m', ts) AS bucket,
//!        <aggs...>
//! FROM metrics
//! GROUP BY bucket;
//! ```
//!
//! materialised so dashboards never re-scan the parent chunks.
//! Refresh is **incremental**: the daemon tracks
//! `last_refreshed_bucket`, reads only rows whose bucket is ≥ that
//! watermark, and appends / upserts the new buckets. Old buckets
//! stay immutable — matches the contract users expect from
//! Timescale's `continuous_aggregate` + `refresh_continuous_aggregate`.
//!
//! This module owns:
//! * [`ContinuousAggregateSpec`] — declarative definition
//!   (`CREATE CONTINUOUS AGGREGATE`)
//! * [`ContinuousAggregateState`] — the materialised bucket map +
//!   watermark
//! * [`ContinuousAggregateEngine`] — in-memory registry + refresh
//!   driver that accepts a source-scan callback
//!
//! Physical storage + SQL dispatch wire in during the sprint that
//! follows (needs the `MaterializedViewCache` extension for the
//! `TimeWindow` refresh policy); tests here pin the refresh
//! arithmetic end-to-end.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};

use super::aggregation::AggregationType;
use super::retention::parse_duration_ns;

/// Column to aggregate + aggregation type. Matches the
/// `AggregationType` surface the time-bucket code already uses.
#[derive(Debug, Clone, PartialEq)]
pub struct ContinuousAggregateColumn {
    pub alias: String,
    pub source_column: String,
    pub agg: AggregationType,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ContinuousAggregateSpec {
    pub name: String,
    /// Source time-series / hypertable this aggregate reads from.
    pub source: String,
    /// Size of the time bucket in nanoseconds.
    pub bucket_size_ns: u64,
    /// Aggregated columns.
    pub columns: Vec<ContinuousAggregateColumn>,
    /// Lag (ns) between now() and the newest bucket the refresh
    /// daemon is willing to materialise. Matches Timescale's
    /// `start_offset` — stops us from materialising a bucket whose
    /// source rows are still landing.
    pub refresh_lag_ns: u64,
    /// Maximum span (ns) a single refresh will materialise at once.
    /// Timescale calls this `max_interval_per_job`.
    pub max_interval_per_job_ns: u64,
}

impl ContinuousAggregateSpec {
    /// Convenience constructor from string durations.
    pub fn from_durations(
        name: impl Into<String>,
        source: impl Into<String>,
        bucket: &str,
        columns: Vec<ContinuousAggregateColumn>,
        refresh_lag: &str,
        max_interval_per_job: &str,
    ) -> Option<Self> {
        Some(Self {
            name: name.into(),
            source: source.into(),
            bucket_size_ns: parse_duration_ns(bucket)?.max(1),
            columns,
            refresh_lag_ns: parse_duration_ns(refresh_lag).unwrap_or(0),
            max_interval_per_job_ns: parse_duration_ns(max_interval_per_job).unwrap_or(u64::MAX),
        })
    }

    /// Align timestamp to bucket floor.
    pub fn bucket_start(&self, ts_ns: u64) -> u64 {
        (ts_ns / self.bucket_size_ns) * self.bucket_size_ns
    }

    pub fn bucket_end_exclusive(&self, ts_ns: u64) -> u64 {
        self.bucket_start(ts_ns).saturating_add(self.bucket_size_ns)
    }
}

/// Per-bucket aggregator state. Stores the intermediate state each
/// aggregation type needs to combine additional rows when the
/// refresh daemon picks up where it left off.
#[derive(Debug, Clone)]
pub struct BucketState {
    pub count: u64,
    pub sum: f64,
    pub min: f64,
    pub max: f64,
    pub first: Option<f64>,
    pub last: Option<f64>,
    pub any_observed: bool,
}

impl Default for BucketState {
    fn default() -> Self {
        Self::new()
    }
}

impl BucketState {
    pub fn new() -> Self {
        Self {
            count: 0,
            sum: 0.0,
            min: f64::INFINITY,
            max: f64::NEG_INFINITY,
            first: None,
            last: None,
            any_observed: false,
        }
    }

    pub fn observe(&mut self, value: f64) {
        if !value.is_finite() {
            return;
        }
        self.count += 1;
        self.sum += value;
        if value < self.min {
            self.min = value;
        }
        if value > self.max {
            self.max = value;
        }
        if self.first.is_none() {
            self.first = Some(value);
        }
        self.last = Some(value);
        self.any_observed = true;
    }

    pub fn merge(&mut self, other: &BucketState) {
        if !other.any_observed {
            return;
        }
        self.count += other.count;
        self.sum += other.sum;
        if other.min < self.min {
            self.min = other.min;
        }
        if other.max > self.max {
            self.max = other.max;
        }
        if self.first.is_none() {
            self.first = other.first;
        }
        if other.last.is_some() {
            self.last = other.last;
        }
        self.any_observed = true;
    }

    pub fn value(&self, agg: AggregationType) -> f64 {
        if !self.any_observed {
            return 0.0;
        }
        match agg {
            AggregationType::Count => self.count as f64,
            AggregationType::Sum => self.sum,
            AggregationType::Avg => {
                if self.count == 0 {
                    0.0
                } else {
                    self.sum / self.count as f64
                }
            }
            AggregationType::Min => self.min,
            AggregationType::Max => self.max,
            AggregationType::First => self.first.unwrap_or(0.0),
            AggregationType::Last => self.last.unwrap_or(0.0),
        }
    }
}

/// Materialised bucket keyed by bucket-start timestamp.
#[derive(Debug, Clone, Default)]
pub struct ContinuousAggregateState {
    /// Per-alias per-bucket state.
    buckets: BTreeMap<u64, HashMap<String, BucketState>>,
    /// Every bucket < this watermark has been closed and materialised by the
    /// forward watermark refresh. Starts at 0 and `initialized == false` so an
    /// uninitialized aggregate can bootstrap cleanly from its earliest visible
    /// source timestamp instead of stepping through empty historical windows.
    last_refreshed_bucket_ns: u64,
    /// False until the first forward refresh or explicit window recompute
    /// completes for this aggregate incarnation.
    initialized: bool,
}

impl ContinuousAggregateState {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn last_refreshed_bucket_ns(&self) -> u64 {
        self.last_refreshed_bucket_ns
    }

    pub fn is_initialized(&self) -> bool {
        self.initialized
    }

    pub fn bucket_count(&self) -> usize {
        self.buckets.len()
    }

    fn replace_window(
        &mut self,
        start: u64,
        end: u64,
        replacement: BTreeMap<u64, HashMap<String, BucketState>>,
    ) {
        let stale_keys: Vec<_> = self
            .buckets
            .range(start..end)
            .map(|(&key, _)| key)
            .collect();
        for key in stale_keys {
            self.buckets.remove(&key);
        }
        self.buckets.extend(replacement);
    }

    /// Lookup a single bucket's value for the given alias. Returns
    /// `None` when the bucket has not been materialised yet or the
    /// alias is unknown.
    pub fn query(&self, bucket_start_ns: u64, alias: &str, agg: AggregationType) -> Option<f64> {
        self.buckets
            .get(&bucket_start_ns)
            .and_then(|row| row.get(alias))
            .map(|state| state.value(agg))
    }

    /// List every materialised bucket in ascending order.
    pub fn buckets(&self) -> Vec<u64> {
        self.buckets.keys().copied().collect()
    }
}

/// A row emitted by the source-scan callback during refresh.
#[derive(Debug, Clone)]
pub struct RefreshPoint {
    pub ts_ns: u64,
    /// `alias → value`. Allows one pass to feed every aggregate.
    pub values: HashMap<String, f64>,
}

/// Source-scan callback the engine uses to stream rows from the
/// parent during refresh. Receiving the `[start, end)` window lets
/// the callback restrict its scan — the core optimisation that
/// makes refreshes incremental rather than full.
pub type ContinuousAggregateSource = Arc<dyn Fn(&str, u64, u64) -> Vec<RefreshPoint> + Send + Sync>;

#[derive(Clone)]
pub struct ContinuousAggregateEngine {
    inner: Arc<(Mutex<EngineInner>, Condvar)>,
}

struct EngineInner {
    next_incarnation: u64,
    entries: HashMap<String, AggregateEntry>,
}

struct AggregateEntry {
    incarnation: u64,
    spec: ContinuousAggregateSpec,
    state: ContinuousAggregateState,
    in_flight: bool,
}

fn lock_inner(lock: &Mutex<EngineInner>) -> MutexGuard<'_, EngineInner> {
    match lock.lock() {
        Ok(g) => g,
        Err(p) => p.into_inner(),
    }
}

fn wait_inner<'a>(
    cvar: &Condvar,
    guard: MutexGuard<'a, EngineInner>,
) -> MutexGuard<'a, EngineInner> {
    match cvar.wait(guard) {
        Ok(g) => g,
        Err(p) => p.into_inner(),
    }
}

/// RAII guard ensuring an aggregate's `in_flight` slot is always released and
/// waiting refresh callers are notified even if a source callback panics or
/// returns an error.
struct InFlightGuard<'a> {
    inner: &'a (Mutex<EngineInner>, Condvar),
    name: String,
    incarnation: u64,
    active: bool,
}

impl InFlightGuard<'_> {
    fn disarm(&mut self) {
        self.active = false;
    }
}

impl Drop for InFlightGuard<'_> {
    fn drop(&mut self) {
        if !self.active {
            return;
        }
        let (lock, cvar) = self.inner;
        let mut guard = lock_inner(lock);
        if let Some(entry) = guard.entries.get_mut(&self.name) {
            if entry.incarnation == self.incarnation {
                entry.in_flight = false;
            }
        }
        cvar.notify_all();
    }
}

fn align_end_exclusive(end_ns: u64, bucket_size_ns: u64) -> u64 {
    let bucket_size = bucket_size_ns.max(1);
    if end_ns.is_multiple_of(bucket_size) {
        end_ns
    } else {
        (end_ns / bucket_size)
            .saturating_mul(bucket_size)
            .saturating_add(bucket_size)
    }
}

fn fold_points_into_buckets(
    spec: &ContinuousAggregateSpec,
    points: Vec<RefreshPoint>,
    window_start: u64,
    window_end: u64,
) -> (BTreeMap<u64, HashMap<String, BucketState>>, u64) {
    let mut delta: BTreeMap<u64, HashMap<String, BucketState>> = BTreeMap::new();
    let mut absorbed = 0u64;
    for point in points {
        if point.ts_ns < window_start || point.ts_ns >= window_end {
            continue; // callback may return out-of-window rows; ignore
        }
        absorbed += 1;
        let bucket_start = spec.bucket_start(point.ts_ns);
        let row = delta.entry(bucket_start).or_default();
        for col in &spec.columns {
            if let Some(value) = point.values.get(&col.alias) {
                row.entry(col.alias.clone()).or_default().observe(*value);
            }
        }
    }
    (delta, absorbed)
}

impl std::fmt::Debug for ContinuousAggregateEngine {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let guard = lock_inner(&self.inner.0);
        f.debug_struct("ContinuousAggregateEngine")
            .field("aggregates", &guard.entries.len())
            .finish()
    }
}

impl ContinuousAggregateEngine {
    pub fn new() -> Self {
        Self {
            inner: Arc::new((
                Mutex::new(EngineInner {
                    next_incarnation: 0,
                    entries: HashMap::new(),
                }),
                Condvar::new(),
            )),
        }
    }

    /// Register a continuous aggregate specification.
    ///
    /// Every registration assigns a fresh monotonic incarnation and resets
    /// materialised state cleanly so re-registering an existing name with an
    /// updated spec never retains stale buckets and any in-flight refresh from
    /// an earlier incarnation is discarded.
    pub fn register(&self, mut spec: ContinuousAggregateSpec) {
        spec.bucket_size_ns = spec.bucket_size_ns.max(1);
        let (lock, cvar) = &*self.inner;
        let mut guard = lock_inner(lock);
        guard.next_incarnation = guard.next_incarnation.wrapping_add(1).max(1);
        let incarnation = guard.next_incarnation;
        let name = spec.name.clone();
        guard.entries.insert(
            name,
            AggregateEntry {
                incarnation,
                spec,
                state: ContinuousAggregateState::new(),
                in_flight: false,
            },
        );
        cvar.notify_all();
    }

    /// Drop a registered aggregate and its materialised state. Any in-flight
    /// refresh for the dropped incarnation is discarded on completion without
    /// resurrecting state.
    pub fn drop_aggregate(&self, name: &str) {
        let (lock, cvar) = &*self.inner;
        let mut guard = lock_inner(lock);
        guard.entries.remove(name);
        cvar.notify_all();
    }

    pub fn list(&self) -> Vec<ContinuousAggregateSpec> {
        let guard = lock_inner(&self.inner.0);
        guard.entries.values().map(|e| e.spec.clone()).collect()
    }

    /// Look up a single aggregate specification without cloning every spec in
    /// the registry.
    pub fn spec(&self, name: &str) -> Option<ContinuousAggregateSpec> {
        let guard = lock_inner(&self.inner.0);
        guard.entries.get(name).map(|e| e.spec.clone())
    }

    /// Snapshot the full materialised state of an aggregate.
    ///
    /// Prefer [`Self::summary`] or [`Self::query_bucket`] on hot read paths to
    /// avoid cloning the entire bucket history.
    pub fn state(&self, name: &str) -> Option<ContinuousAggregateState> {
        let guard = lock_inner(&self.inner.0);
        guard.entries.get(name).map(|e| e.state.clone())
    }

    /// Read `(last_refreshed_bucket_ns, bucket_count)` without cloning the
    /// materialised bucket map.
    pub fn summary(&self, name: &str) -> Option<(u64, usize)> {
        let guard = lock_inner(&self.inner.0);
        guard
            .entries
            .get(name)
            .map(|e| (e.state.last_refreshed_bucket_ns, e.state.buckets.len()))
    }

    /// Query a single materialised bucket for `alias` using the aggregation
    /// declared in the aggregate's current spec, under one lock acquisition
    /// and without cloning any bucket history.
    pub fn query_bucket(&self, name: &str, bucket_start_ns: u64, alias: &str) -> Option<f64> {
        let guard = lock_inner(&self.inner.0);
        let entry = guard.entries.get(name)?;
        let agg = entry
            .spec
            .columns
            .iter()
            .find(|c| c.alias == alias)
            .map(|c| c.agg)?;
        entry.state.query(bucket_start_ns, alias, agg)
    }

    /// Forward watermark refresh for a single aggregate: consult `now_ns`,
    /// compute the `[start, end)` window bounded by `refresh_lag_ns` and
    /// `max_interval_per_job_ns`, execute `source` strictly outside the engine
    /// lock under a per-aggregate single-in-flight guard, and fold returned
    /// points into materialised buckets.
    ///
    /// Contract:
    /// - Strictly forward-only over `[last_refreshed_bucket_ns, end_bucket)`.
    ///   Closed historical buckets `< last_refreshed_bucket_ns` are not
    ///   revisited by `refresh`; use [`Self::refresh_window`] to explicitly
    ///   recompute historical buckets after late-arriving data.
    /// - At most one refresh runs per aggregate incarnation at a time, so
    ///   concurrent callers never double-count overlapping windows.
    /// - If the aggregate is dropped or re-registered while `source` runs, the
    ///   stale scan is discarded without resurrecting state.
    /// - If `source` panics, the RAII in-flight guard releases cleanly and the
    ///   watermark/buckets remain untouched (distinct from a legitimate empty
    ///   scan, which advances the watermark).
    pub fn refresh(&self, name: &str, now_ns: u64, source: &ContinuousAggregateSource) -> u64 {
        let Ok(absorbed) = self.try_refresh_with_spec_bootstrap::<std::convert::Infallible, _, _>(
            name,
            now_ns,
            None::<fn(&ContinuousAggregateSpec) -> Result<Option<u64>, std::convert::Infallible>>,
            |spec, start, end| Ok(source(&spec.source, start, end)),
        );
        absorbed
    }

    /// Fallible forward watermark refresh. Returning `Err` from `source`
    /// releases the per-aggregate in-flight guard and leaves watermark and
    /// materialised buckets untouched.
    pub fn try_refresh<E, F>(&self, name: &str, now_ns: u64, source: F) -> Result<u64, E>
    where
        F: FnOnce(&str, u64, u64) -> Result<Vec<RefreshPoint>, E>,
    {
        self.try_refresh_with_spec_bootstrap(
            name,
            now_ns,
            None::<fn(&ContinuousAggregateSpec) -> Result<Option<u64>, E>>,
            |spec, start, end| source(&spec.source, start, end),
        )
    }

    /// Forward watermark refresh with an optional cold-start earliest-timestamp
    /// bootstrap callback.
    ///
    /// When an aggregate has never been refreshed (`!initialized`), invoking
    /// `earliest_ts` lets the engine align its initial `start_bucket` to the
    /// earliest visible source timestamp instead of stepping through empty
    /// intervals from epoch `0` (e.g., 1970..2026 under a `365d` job cap),
    /// while never skipping real rows or violating `max_interval_per_job_ns`.
    pub fn refresh_with_bootstrap<B>(
        &self,
        name: &str,
        now_ns: u64,
        earliest_ts: B,
        source: &ContinuousAggregateSource,
    ) -> u64
    where
        B: FnOnce(&ContinuousAggregateSpec) -> Option<u64>,
    {
        let Ok(absorbed) = self.try_refresh_with_spec_bootstrap::<std::convert::Infallible, _, _>(
            name,
            now_ns,
            Some(|spec: &ContinuousAggregateSpec| Ok(earliest_ts(spec))),
            |spec, start, end| Ok(source(&spec.source, start, end)),
        );
        absorbed
    }

    /// Spec-aware fallible forward refresh used by SQL `CA_REFRESH` so the
    /// source scan always binds to the exact specification locked for the
    /// current incarnation, with optional cold-start earliest-timestamp
    /// bootstrapping.
    pub fn try_refresh_with_spec_bootstrap<E, B, F>(
        &self,
        name: &str,
        now_ns: u64,
        earliest_ts: Option<B>,
        source: F,
    ) -> Result<u64, E>
    where
        B: FnOnce(&ContinuousAggregateSpec) -> Result<Option<u64>, E>,
        F: FnOnce(&ContinuousAggregateSpec, u64, u64) -> Result<Vec<RefreshPoint>, E>,
    {
        self.try_refresh_with_lookback(name, now_ns, 0, earliest_ts, source, |_| true)
            .map(Option::unwrap_or_default)
    }

    pub(crate) fn try_refresh_with_lookback<E, B, F>(
        &self,
        name: &str,
        now_ns: u64,
        lookback_ns: u64,
        earliest_ts: Option<B>,
        source: F,
        can_publish: impl Fn(&ContinuousAggregateSpec) -> bool,
    ) -> Result<Option<u64>, E>
    where
        B: FnOnce(&ContinuousAggregateSpec) -> Result<Option<u64>, E>,
        F: FnOnce(&ContinuousAggregateSpec, u64, u64) -> Result<Vec<RefreshPoint>, E>,
    {
        let (lock, cvar) = &*self.inner;
        let (incarnation, spec, captured_watermark, captured_initialized, raw_end) = {
            let mut guard = lock_inner(lock);
            loop {
                let Some(entry) = guard.entries.get_mut(name) else {
                    return Ok(Some(0));
                };
                if entry.in_flight {
                    guard = wait_inner(cvar, guard);
                    continue;
                }
                let latest_safe = now_ns.saturating_sub(entry.spec.refresh_lag_ns);
                let raw_end = entry.spec.bucket_start(latest_safe);
                let start_bucket = entry.state.last_refreshed_bucket_ns;
                if lookback_ns == 0 && raw_end <= start_bucket {
                    return Ok(Some(0));
                }
                entry.in_flight = true;
                break (
                    entry.incarnation,
                    entry.spec.clone(),
                    start_bucket,
                    entry.state.initialized,
                    raw_end,
                );
            }
        };

        let mut inflight = InFlightGuard {
            inner: &self.inner,
            name: name.to_string(),
            incarnation,
            active: true,
        };

        // Determine `[start_bucket, end_bucket)` off-lock. On an uninitialized
        // aggregate with a bootstrap probe, align the first scan to the
        // earliest visible source timestamp so real Unix-epoch data never
        // wastes dozens of empty job intervals stepping from 1970.
        let mut max_span = spec.max_interval_per_job_ns;
        let mut start_bucket = captured_watermark;
        if lookback_ns > 0 {
            max_span = spec.bucket_start(max_span);
            if max_span == 0 || !can_publish(&spec) {
                return Ok(None);
            }
            if raw_end == 0 || raw_end < captured_watermark {
                return Ok(Some(0));
            }
            let overlap_budget = if raw_end > captured_watermark {
                max_span - spec.bucket_size_ns
            } else {
                max_span
            };
            start_bucket = spec
                .bucket_start(captured_watermark.saturating_sub(lookback_ns.min(overlap_budget)));
        }
        let mut skip_empty_source_scan = false;
        if !captured_initialized && raw_end.saturating_sub(start_bucket) > max_span {
            if let Some(probe) = earliest_ts {
                match probe(&spec)? {
                    Some(min_ts) if min_ts < raw_end => {
                        let aligned = spec.bucket_start(min_ts);
                        if aligned > start_bucket {
                            start_bucket = aligned;
                        }
                    }
                    Some(_) | None => {
                        // Source has zero eligible rows in `[0, raw_end)`.
                        skip_empty_source_scan = true;
                    }
                }
            }
        }

        let (end_bucket, delta_buckets, absorbed) = if skip_empty_source_scan {
            (raw_end, BTreeMap::new(), 0u64)
        } else {
            let end_bucket = if raw_end.saturating_sub(start_bucket) > max_span {
                start_bucket.saturating_add(max_span)
            } else {
                raw_end
            };
            let points = source(&spec, start_bucket, end_bucket)?;
            let (delta, absorbed) =
                fold_points_into_buckets(&spec, points, start_bucket, end_bucket);
            (end_bucket, delta, absorbed)
        };

        if lookback_ns > 0 && !can_publish(&spec) {
            return Ok(None);
        }
        let mut guard = lock_inner(lock);
        let applied = match guard.entries.get_mut(name) {
            Some(entry)
                if entry.incarnation == incarnation
                    && entry.state.last_refreshed_bucket_ns == captured_watermark
                    && entry.state.initialized == captured_initialized
                    && entry.spec.source == spec.source
                    && entry.spec.bucket_size_ns == spec.bucket_size_ns =>
            {
                if lookback_ns > 0 {
                    entry
                        .state
                        .replace_window(start_bucket, end_bucket, delta_buckets);
                } else {
                    for (bucket_start, cols) in delta_buckets {
                        let row = entry.state.buckets.entry(bucket_start).or_default();
                        for (alias, state) in cols {
                            row.entry(alias)
                                .and_modify(|existing| existing.merge(&state))
                                .or_insert(state);
                        }
                    }
                }
                entry.state.last_refreshed_bucket_ns = end_bucket;
                entry.state.initialized = true;
                entry.in_flight = false;
                absorbed
            }
            Some(entry) if entry.incarnation == incarnation => {
                entry.in_flight = false;
                0
            }
            _ => 0,
        };
        inflight.disarm();
        cvar.notify_all();
        Ok(Some(applied))
    }

    /// Explicit late-data bucket recomputation: scans the aligned bucket range
    /// covering `[start_ns, end_ns)` from `source` and atomically **replaces**
    /// all materialised buckets inside that range without double-counting prior
    /// bucket state.
    ///
    /// Buckets outside the aligned range stay untouched, buckets inside the
    /// range that now have zero points are removed, and `last_refreshed_bucket_ns`
    /// never moves backward (advancing only if the recomputed range extends past
    /// the current watermark).
    pub fn refresh_window(
        &self,
        name: &str,
        start_ns: u64,
        end_ns: u64,
        source: &ContinuousAggregateSource,
    ) -> u64 {
        let Ok(absorbed) = self.try_refresh_window_with_spec::<std::convert::Infallible, _>(
            name,
            start_ns,
            end_ns,
            |spec, start, end| Ok(source(&spec.source, start, end)),
        );
        absorbed
    }

    /// Fallible spec-aware explicit late-data bucket replacement.
    pub fn try_refresh_window_with_spec<E, F>(
        &self,
        name: &str,
        start_ns: u64,
        end_ns: u64,
        source: F,
    ) -> Result<u64, E>
    where
        F: FnOnce(&ContinuousAggregateSpec, u64, u64) -> Result<Vec<RefreshPoint>, E>,
    {
        if end_ns <= start_ns {
            return Ok(0);
        }
        let (lock, cvar) = &*self.inner;
        let (incarnation, spec, aligned_start, aligned_end) = {
            let mut guard = lock_inner(lock);
            loop {
                let Some(entry) = guard.entries.get_mut(name) else {
                    return Ok(0);
                };
                if entry.in_flight {
                    guard = wait_inner(cvar, guard);
                    continue;
                }
                let aligned_start = entry.spec.bucket_start(start_ns);
                let aligned_end = align_end_exclusive(end_ns, entry.spec.bucket_size_ns);
                if aligned_end <= aligned_start {
                    return Ok(0);
                }
                entry.in_flight = true;
                break (
                    entry.incarnation,
                    entry.spec.clone(),
                    aligned_start,
                    aligned_end,
                );
            }
        };

        let mut inflight = InFlightGuard {
            inner: &self.inner,
            name: name.to_string(),
            incarnation,
            active: true,
        };

        let points = source(&spec, aligned_start, aligned_end)?;
        let (replacement_buckets, absorbed) =
            fold_points_into_buckets(&spec, points, aligned_start, aligned_end);

        let mut guard = lock_inner(lock);
        let applied = match guard.entries.get_mut(name) {
            Some(entry)
                if entry.incarnation == incarnation
                    && entry.spec.source == spec.source
                    && entry.spec.bucket_size_ns == spec.bucket_size_ns =>
            {
                entry
                    .state
                    .replace_window(aligned_start, aligned_end, replacement_buckets);
                entry.state.last_refreshed_bucket_ns =
                    entry.state.last_refreshed_bucket_ns.max(aligned_end);
                entry.state.initialized = true;
                entry.in_flight = false;
                absorbed
            }
            Some(entry) if entry.incarnation == incarnation => {
                entry.in_flight = false;
                0
            }
            _ => 0,
        };
        inflight.disarm();
        cvar.notify_all();
        Ok(applied)
    }
}

impl Default for ContinuousAggregateEngine {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MINUTE: u64 = 60_000_000_000;
    const HOUR: u64 = 60 * MINUTE;

    fn spec() -> ContinuousAggregateSpec {
        ContinuousAggregateSpec {
            name: "five_min_load".into(),
            source: "metrics".into(),
            bucket_size_ns: 5 * MINUTE,
            columns: vec![
                ContinuousAggregateColumn {
                    alias: "avg_load".into(),
                    source_column: "load".into(),
                    agg: AggregationType::Avg,
                },
                ContinuousAggregateColumn {
                    alias: "max_load".into(),
                    source_column: "load".into(),
                    agg: AggregationType::Max,
                },
            ],
            refresh_lag_ns: 0,
            max_interval_per_job_ns: u64::MAX,
        }
    }

    fn points(values: Vec<(u64, f64)>) -> ContinuousAggregateSource {
        Arc::new(move |_source, start, end| {
            values
                .iter()
                .filter(|(ts, _)| *ts >= start && *ts < end)
                .map(|(ts, v)| {
                    let mut map = HashMap::new();
                    map.insert("avg_load".to_string(), *v);
                    map.insert("max_load".to_string(), *v);
                    RefreshPoint {
                        ts_ns: *ts,
                        values: map,
                    }
                })
                .collect()
        })
    }

    #[test]
    fn refresh_fills_buckets_until_now_minus_lag() {
        let engine = ContinuousAggregateEngine::new();
        engine.register(spec());
        let source = points(vec![
            (0, 10.0),
            (MINUTE, 20.0),
            (5 * MINUTE, 5.0),
            (6 * MINUTE, 15.0),
        ]);
        let absorbed = engine.refresh("five_min_load", 15 * MINUTE, &source);
        assert_eq!(absorbed, 4);
        let state = engine.state("five_min_load").unwrap();
        let buckets = state.buckets();
        assert_eq!(buckets, vec![0, 5 * MINUTE]);
        assert!((state.query(0, "avg_load", AggregationType::Avg).unwrap() - 15.0).abs() < 1e-9);
        assert_eq!(
            state.query(0, "max_load", AggregationType::Max).unwrap(),
            20.0
        );
        assert_eq!(
            state
                .query(5 * MINUTE, "max_load", AggregationType::Max)
                .unwrap(),
            15.0
        );
    }

    #[test]
    fn refresh_is_incremental_across_two_calls() {
        let engine = ContinuousAggregateEngine::new();
        engine.register(spec());

        // First batch lives in the first bucket (0..5m).
        let source1 = points(vec![(MINUTE, 10.0), (2 * MINUTE, 20.0)]);
        engine.refresh("five_min_load", 5 * MINUTE, &source1);

        // Second batch appends to a new bucket (5m..10m) without
        // reprocessing the first.
        let source2 = points(vec![(6 * MINUTE, 100.0), (7 * MINUTE, 50.0)]);
        engine.refresh("five_min_load", 10 * MINUTE, &source2);

        let state = engine.state("five_min_load").unwrap();
        assert_eq!(state.bucket_count(), 2);
        assert_eq!(
            state
                .query(5 * MINUTE, "avg_load", AggregationType::Avg)
                .unwrap(),
            75.0
        );
    }

    #[test]
    fn refresh_respects_lag_window() {
        let engine = ContinuousAggregateEngine::new();
        let mut s = spec();
        s.refresh_lag_ns = 10 * MINUTE;
        engine.register(s);
        let source = points(vec![
            (0, 1.0),
            (MINUTE, 2.0),
            (5 * MINUTE, 3.0),
            (8 * MINUTE, 4.0),
        ]);
        // now = 12m, lag = 10m ⇒ window ends at 12m - 10m = 2m → bucket 0.
        let absorbed = engine.refresh("five_min_load", 12 * MINUTE, &source);
        // Points with ts in [0, 0) are all filtered.
        assert_eq!(absorbed, 0);
    }

    #[test]
    fn lookback_discards_a_scan_that_loses_its_snapshot() {
        let engine = ContinuousAggregateEngine::new();
        let name = "five_min_load";
        engine.register(spec());
        let source = points(vec![(MINUTE, 10.0)]);
        assert_eq!(engine.refresh(name, 5 * MINUTE, &source), 1);
        let current = std::cell::Cell::new(true);
        let result = engine.try_refresh_with_lookback(
            name,
            10 * MINUTE,
            5 * MINUTE,
            None::<fn(&ContinuousAggregateSpec) -> Result<Option<u64>, ()>>,
            |_, _, _| {
                current.set(false);
                Ok(Vec::new())
            },
            |_| current.get(),
        );
        assert_eq!(result, Ok(None));
        assert!(!current.get());
        assert_eq!(engine.summary(name), Some((5 * MINUTE, 1)));
        assert_eq!(engine.query_bucket(name, 0, "avg_load"), Some(10.0));
        assert_eq!(engine.refresh(name, 10 * MINUTE, &source), 0);
        assert_eq!(engine.summary(name), Some((10 * MINUTE, 1)));
    }

    #[test]
    fn refresh_caps_work_per_job() {
        let engine = ContinuousAggregateEngine::new();
        let mut s = spec();
        s.max_interval_per_job_ns = 5 * MINUTE;
        engine.register(s);
        let source = points(vec![(0, 1.0), (5 * MINUTE, 2.0), (10 * MINUTE, 3.0)]);
        // Single refresh should only chew through 5 minutes of
        // buckets (0..5m), leaving the 5m/10m buckets for the next
        // cycle.
        engine.refresh("five_min_load", HOUR, &source);
        let state = engine.state("five_min_load").unwrap();
        assert_eq!(state.bucket_count(), 1);
        assert_eq!(state.last_refreshed_bucket_ns(), 5 * MINUTE);
    }

    #[test]
    fn refresh_of_unknown_aggregate_is_a_noop() {
        let engine = ContinuousAggregateEngine::new();
        let source: ContinuousAggregateSource = Arc::new(|_, _, _| Vec::new());
        assert_eq!(engine.refresh("does_not_exist", 0, &source), 0);
    }

    #[test]
    fn bucket_state_merges_cumulative_counts() {
        let mut a = BucketState::new();
        a.observe(1.0);
        a.observe(3.0);
        let mut b = BucketState::new();
        b.observe(5.0);
        a.merge(&b);
        assert_eq!(a.count, 3);
        assert_eq!(a.sum, 9.0);
        assert_eq!(a.min, 1.0);
        assert_eq!(a.max, 5.0);
    }

    #[test]
    fn spec_from_durations_parses_intervals() {
        let spec = ContinuousAggregateSpec::from_durations(
            "hourly",
            "metrics",
            "1h",
            vec![ContinuousAggregateColumn {
                alias: "c".into(),
                source_column: "v".into(),
                agg: AggregationType::Count,
            }],
            "5m",
            "1d",
        )
        .unwrap();
        assert_eq!(spec.bucket_size_ns, HOUR);
        assert_eq!(spec.refresh_lag_ns, 5 * MINUTE);
    }

    fn b77_sum_spec(name: &str, source: &str, bucket_size_ns: u64) -> ContinuousAggregateSpec {
        ContinuousAggregateSpec {
            name: name.into(),
            source: source.into(),
            bucket_size_ns,
            columns: vec![ContinuousAggregateColumn {
                alias: "v".into(),
                source_column: "x".into(),
                agg: AggregationType::Sum,
            }],
            refresh_lag_ns: 0,
            max_interval_per_job_ns: 6000,
        }
    }

    #[test]
    fn b77_concurrent_overlapping_refresh_never_doubles_sum() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::Barrier;

        let engine = ContinuousAggregateEngine::new();
        engine.register(b77_sum_spec("p", "s", 60));

        let start_barrier = Arc::new(Barrier::new(2));
        let calls = Arc::new(AtomicUsize::new(0));
        let calls_cb = Arc::clone(&calls);
        let read: ContinuousAggregateSource = Arc::new(move |_, a, b| {
            calls_cb.fetch_add(1, Ordering::SeqCst);
            // Hold briefly off-lock so the sibling thread definitely reaches
            // the per-aggregate in-flight guard while this scan is running.
            std::thread::sleep(std::time::Duration::from_millis(25));
            let mut out = Vec::new();
            if a <= 5 && 5 < b {
                out.push(RefreshPoint {
                    ts_ns: 5,
                    values: [("v".into(), 10.0)].into(),
                });
            }
            if a <= 125 && 125 < b {
                out.push(RefreshPoint {
                    ts_ns: 125,
                    values: [("v".into(), 4.0)].into(),
                });
            }
            out
        });

        let (a1, a2) = std::thread::scope(|s| {
            let b1 = Arc::clone(&start_barrier);
            let b2 = Arc::clone(&start_barrier);
            let e1 = &engine;
            let e2 = &engine;
            let r1 = &read;
            let r2 = &read;
            let t1 = s.spawn(move || {
                b1.wait();
                e1.refresh("p", 120, r1)
            });
            let t2 = s.spawn(move || {
                b2.wait();
                e2.refresh("p", 120, r2)
            });
            (t1.join().unwrap(), t2.join().unwrap())
        });

        // Exactly one caller scans [0, 120); the overlapping caller sees the
        // updated watermark and absorbs 0. Total absorbed = 1, SUM = 10 (never 20).
        assert_eq!(a1 + a2, 1, "expected 1 total absorbed, got a1={a1} a2={a2}");
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(engine.query_bucket("p", 0, "v"), Some(10.0));
        assert_eq!(
            engine
                .state("p")
                .unwrap()
                .query(0, "v", AggregationType::Sum),
            Some(10.0)
        );
        assert_eq!(engine.summary("p"), Some((120, 1)));

        // Staggered concurrent calls (120 vs 180): the wider caller advances
        // only [120, 180) without dropping or double-counting work.
        let b_stagger = Arc::new(Barrier::new(2));
        let (s1, s2) = std::thread::scope(|s| {
            let b1 = Arc::clone(&b_stagger);
            let b2 = Arc::clone(&b_stagger);
            let e1 = &engine;
            let e2 = &engine;
            let r1 = &read;
            let r2 = &read;
            let t1 = s.spawn(move || {
                b1.wait();
                e1.refresh("p", 120, r1)
            });
            let t2 = s.spawn(move || {
                b2.wait();
                e2.refresh("p", 180, r2)
            });
            (t1.join().unwrap(), t2.join().unwrap())
        });
        assert_eq!(s1 + s2, 1);
        assert_eq!(engine.query_bucket("p", 0, "v"), Some(10.0));
        assert_eq!(engine.query_bucket("p", 120, "v"), Some(4.0));
        assert_eq!(engine.summary("p"), Some((180, 2)));
    }

    #[test]
    fn b77_drop_during_inflight_refresh_never_resurrects_state() {
        let engine = ContinuousAggregateEngine::new();
        engine.register(b77_sum_spec("p", "s", 60));

        let (entered_tx, entered_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let release_rx = Arc::new(Mutex::new(release_rx));

        let source: ContinuousAggregateSource = Arc::new(move |_, _, _| {
            entered_tx.send(()).unwrap();
            release_rx.lock().unwrap().recv().unwrap();
            vec![RefreshPoint {
                ts_ns: 5,
                values: [("v".into(), 10.0)].into(),
            }]
        });

        let absorbed = std::thread::scope(|s| {
            let worker = s.spawn(|| engine.refresh("p", 120, &source));
            entered_rx.recv().unwrap();
            engine.drop_aggregate("p");
            release_tx.send(()).unwrap();
            worker.join().unwrap()
        });

        assert_eq!(absorbed, 0);
        assert!(engine.state("p").is_none());
        assert!(engine.summary("p").is_none());
        assert!(engine.spec("p").is_none());
        assert!(engine.query_bucket("p", 0, "v").is_none());
    }

    #[test]
    fn b77_reregister_during_inflight_refresh_discards_stale_worker() {
        let engine = ContinuousAggregateEngine::new();
        engine.register(b77_sum_spec("p", "s_old", 60));

        // Populate incarnation 1 first to also prove re-register resets old state.
        let seed_source: ContinuousAggregateSource = Arc::new(|_, _, _| {
            vec![RefreshPoint {
                ts_ns: 5,
                values: [("v".into(), 99.0)].into(),
            }]
        });
        assert_eq!(engine.refresh("p", 60, &seed_source), 1);
        assert_eq!(engine.query_bucket("p", 0, "v"), Some(99.0));

        let (entered_tx, entered_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let release_rx = Arc::new(Mutex::new(release_rx));
        let slow_old_source: ContinuousAggregateSource = Arc::new(move |_, _, _| {
            entered_tx.send(()).unwrap();
            release_rx.lock().unwrap().recv().unwrap();
            vec![RefreshPoint {
                ts_ns: 65,
                values: [("v".into(), 777.0)].into(),
            }]
        });

        let stale_absorbed = std::thread::scope(|s| {
            let worker = s.spawn(|| engine.refresh("p", 120, &slow_old_source));
            entered_rx.recv().unwrap();
            // Re-register with a new source + bucket size while old refresh is in flight.
            engine.register(b77_sum_spec("p", "s_new", 120));
            assert_eq!(engine.summary("p"), Some((0, 0)));
            assert_eq!(engine.query_bucket("p", 0, "v"), None);
            release_tx.send(()).unwrap();
            worker.join().unwrap()
        });

        assert_eq!(
            stale_absorbed, 0,
            "stale incarnation worker must be discarded"
        );
        assert_eq!(engine.summary("p"), Some((0, 0)));
        assert_eq!(engine.spec("p").unwrap().source, "s_new");
        assert_eq!(engine.spec("p").unwrap().bucket_size_ns, 120);
        assert_eq!(engine.query_bucket("p", 60, "v"), None);

        // Fresh incarnation refreshes cleanly without being stuck in_flight.
        let new_source: ContinuousAggregateSource = Arc::new(|src, _, _| {
            assert_eq!(src, "s_new");
            vec![RefreshPoint {
                ts_ns: 10,
                values: [("v".into(), 42.0)].into(),
            }]
        });
        assert_eq!(engine.refresh("p", 120, &new_source), 1);
        assert_eq!(engine.query_bucket("p", 0, "v"), Some(42.0));
    }

    #[test]
    fn b77_source_panic_releases_inflight_guard_without_advancing_watermark() {
        let engine = ContinuousAggregateEngine::new();
        engine.register(b77_sum_spec("p", "s", 60));

        let panicking_source: ContinuousAggregateSource =
            Arc::new(|_, _, _| panic!("simulated source failure"));
        let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            engine.refresh("p", 120, &panicking_source)
        }));
        assert!(res.is_err(), "panic must propagate");
        assert_eq!(
            engine.summary("p"),
            Some((0, 0)),
            "panicking refresh must not advance watermark"
        );
        assert!(!engine.state("p").unwrap().is_initialized());

        // Fallible error also releases guard without advancing watermark.
        let err: Result<u64, &str> = engine.try_refresh("p", 120, |_, _, _| Err("io_error"));
        assert_eq!(err, Err("io_error"));
        assert_eq!(engine.summary("p"), Some((0, 0)));

        // Contrast with a legitimate empty scan: advances watermark cleanly.
        let empty_source: ContinuousAggregateSource = Arc::new(|_, _, _| Vec::new());
        assert_eq!(engine.refresh("p", 60, &empty_source), 0);
        assert_eq!(engine.summary("p"), Some((60, 0)));
        assert!(engine.state("p").unwrap().is_initialized());

        // Subsequent refresh succeeds (proving in_flight guard was released).
        let good_source: ContinuousAggregateSource = Arc::new(|_, start, end| {
            assert_eq!((start, end), (60, 120));
            vec![RefreshPoint {
                ts_ns: 65,
                values: [("v".into(), 15.0)].into(),
            }]
        });
        assert_eq!(engine.refresh("p", 120, &good_source), 1);
        assert_eq!(engine.query_bucket("p", 60, "v"), Some(15.0));
        assert_eq!(engine.summary("p"), Some((120, 1)));
    }

    #[test]
    fn b77_late_data_bucket_recompute_replaces_without_double_counting() {
        let engine = ContinuousAggregateEngine::new();
        engine.register(b77_sum_spec("p", "s", 60));

        let rows = Arc::new(Mutex::new(vec![(5u64, 10.0f64)]));
        let rows_cb = Arc::clone(&rows);
        let source: ContinuousAggregateSource = Arc::new(move |_, start, end| {
            rows_cb
                .lock()
                .unwrap()
                .iter()
                .filter(|(ts, _)| *ts >= start && *ts < end)
                .map(|(ts, v)| RefreshPoint {
                    ts_ns: *ts,
                    values: [("v".into(), *v)].into(),
                })
                .collect()
        });

        // 1. Initial forward refresh closes bucket 0 with SUM = 10.
        assert_eq!(engine.refresh("p", 120, &source), 1);
        assert_eq!(engine.query_bucket("p", 0, "v"), Some(10.0));
        assert_eq!(engine.summary("p"), Some((120, 1)));

        // 2. Late point (ts=15, x=7) arrives in closed bucket 0, plus new point
        //    (ts=125, x=4) in bucket 120.
        {
            let mut guard = rows.lock().unwrap();
            guard.push((15, 7.0));
            guard.push((125, 4.0));
        }

        // Forward-only refresh scans [120, 180): historical bucket 0 stays 10
        // per contract; new bucket 120 becomes 4.
        assert_eq!(engine.refresh("p", 180, &source), 1);
        assert_eq!(engine.query_bucket("p", 0, "v"), Some(10.0));
        assert_eq!(engine.query_bucket("p", 120, "v"), Some(4.0));
        assert_eq!(engine.summary("p"), Some((180, 2)));

        // 3. Explicit late-data recompute replaces bucket 0 atomically -> 17
        //    (NOT 27!), leaves bucket 120 intact, and keeps watermark at 180.
        assert_eq!(engine.refresh_window("p", 0, 60, &source), 2);
        assert_eq!(engine.query_bucket("p", 0, "v"), Some(17.0));
        assert_eq!(engine.query_bucket("p", 120, "v"), Some(4.0));
        assert_eq!(engine.summary("p"), Some((180, 2)));

        // 4. Repeating refresh_window is idempotent (still 17, never 34).
        assert_eq!(engine.refresh_window("p", 0, 60, &source), 2);
        assert_eq!(engine.query_bucket("p", 0, "v"), Some(17.0));

        // 5. Recomputing a range whose source points were deleted removes the
        //    stale bucket cleanly while keeping other buckets untouched.
        rows.lock().unwrap().retain(|(ts, _)| *ts >= 60);
        assert_eq!(engine.refresh_window("p", 0, 60, &source), 0);
        assert_eq!(engine.query_bucket("p", 0, "v"), None);
        assert_eq!(engine.query_bucket("p", 120, "v"), Some(4.0));
        assert_eq!(engine.summary("p"), Some((180, 1)));
    }
}
