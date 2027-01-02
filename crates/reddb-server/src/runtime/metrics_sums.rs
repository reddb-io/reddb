use super::{lock_order::ThisCollection, RedDBRuntime};
use crate::physical::CollectionContract;
use crate::storage::timeseries::retention::DownsamplePolicy;
use crate::storage::unified::UnifiedStore;
use crate::storage::{
    EntityData, EntityId, EntityKind, Metadata, MetadataValue, SegmentManager, TimeSeriesData,
    TimeSeriesPointKind, UnifiedEntity,
};
use crate::{RedDBError, RedDBResult};
use reddb_engine::storage::metadata_codec::SealedTimeFilter;
use reddb_types::Value;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

const MAX_CACHED_TOTALS: usize = 1024;

pub(super) struct Reconciled {
    source: ThisCollection,
    targets: Vec<(String, ThisCollection, u64)>,
}

impl Reconciled {
    fn current(&self, store: &UnifiedStore, raw: &SegmentManager) -> bool {
        self.source.has(raw)
            && self.targets.iter().all(|(name, identity, truncations)| {
                store
                    .get_collection(name)
                    .is_some_and(|rows| identity.has(&rows) && rows.truncations() == *truncations)
            })
    }
}

pub(super) struct LastRollups {
    source: ThisCollection,
    revision: (u64, Vec<(u64, u64)>),
    backing: u64,
    rows: usize,
    by_id: Arc<HashMap<EntityId, Total>>,
}

impl LastRollups {
    fn current(&self, raw: &SegmentManager) -> bool {
        self.source.has(raw)
            && self.rows == raw.count()
            && self.backing == raw.backing_revision()
            && self.revision == raw.content_revision()
    }
}

pub(crate) fn policies(specs: &[String]) -> RedDBResult<Vec<DownsamplePolicy>> {
    let mut targets = HashMap::new();
    let mut tiers = Vec::with_capacity(specs.len());
    for spec in specs {
        let policy = DownsamplePolicy::parse(spec)
            .ok_or_else(|| crate::err!(Query, "invalid metrics rollup policy '{spec}'"))?;
        crate::bail_if!(
            policy.bucket_ns == 0 || policy.source != "raw",
            Query,
            "metrics rollup '{spec}' requires a positive duration and raw source"
        );
        crate::bail_if!(!matches!(
            policy.aggregation.as_str(),
            "avg" | "sum" | "min" | "max" | "count"
        ), Query, "invalid metrics rollup policy '{spec}': supported aggregations are avg, sum, min, max, count");
        let target = physical_name("", &policy.target, 0);
        if let Some(previous) = targets.insert(target, spec) {
            if previous == spec {
                continue;
            }
            crate::bail!(
                Query,
                "metrics rollups '{previous}' and '{spec}' share the same target"
            );
        }
        tiers.push(policy);
    }
    Ok(tiers)
}

fn physical_name(raw: &str, target: &str, generation: u64) -> String {
    let name = target.replace(|c: char| !c.is_ascii_alphanumeric() && c != '_', "_");
    if generation == 0 {
        format!("red_metrics_rollup_{raw}_{name}")
    } else {
        format!("red_metrics_rollup_{raw}_{name}_g{generation}")
    }
}

pub(super) fn generation_key(raw: &str) -> String {
    format!("metrics.rollup_generation.{raw}")
}

fn saved_generation(store: &UnifiedStore, raw: &str) -> RedDBResult<Option<u64>> {
    match store.try_get_storage_metadata(&generation_key(raw))? {
        None => Ok(None),
        Some(Value::UnsignedInteger(n)) => Ok(Some(n)),
        _ => Err(crate::err!(Internal, "invalid rollup generation for {raw}")),
    }
}

pub(crate) fn generation(store: &UnifiedStore, raw: &str) -> RedDBResult<u64> {
    Ok(saved_generation(store, raw)?.unwrap_or(0))
}

pub(crate) fn collection(store: &UnifiedStore, raw: &str, target: &str) -> RedDBResult<String> {
    Ok(physical_name(raw, target, generation(store, raw)?))
}

pub(super) fn next_generation(
    store: &UnifiedStore,
    contract: &CollectionContract,
    creating: bool,
) -> RedDBResult<u64> {
    let previous = saved_generation(store, &contract.name)?;
    let advance = |n: u64| {
        n.checked_add(1)
            .ok_or_else(|| RedDBError::internal("rollup generation exhausted"))
    };
    let mut next = if creating && previous.is_none() {
        0
    } else {
        advance(previous.unwrap_or(0))?
    };
    let tiers = policies(&contract.metrics_rollup_policies)?;
    while occupied(store, &contract.name, &tiers, next) {
        next = advance(next)?;
    }
    Ok(next)
}

fn occupied(store: &UnifiedStore, raw: &str, tiers: &[DownsamplePolicy], next: u64) -> bool {
    tiers.iter().any(|policy| {
        store
            .get_collection(&physical_name(raw, &policy.target, next))
            .is_some()
    })
}

pub(super) fn check_unused_targets(
    store: &UnifiedStore,
    contract: &CollectionContract,
    next: u64,
) -> RedDBResult<()> {
    let tiers = policies(&contract.metrics_rollup_policies)?;
    crate::bail_if!(
        occupied(store, &contract.name, &tiers, next),
        InvalidOperation,
        "occupied metrics target for {}",
        contract.name
    );
    Ok(())
}

#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
struct Key {
    start: u64,
    metric: String,
    tags: Vec<(String, String)>,
}

impl Key {
    fn of(point: &TimeSeriesData, start: u64) -> Self {
        let mut tags: Vec<_> = point
            .tags
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        tags.sort_unstable();
        Self {
            start,
            metric: point.metric.clone(),
            tags,
        }
    }
}

#[derive(Default, Clone, Copy)]
struct Total {
    count: u64,
    value: f64,
}

impl Total {
    fn push(&mut self, value: f64, op: &str) {
        self.value = match op {
            "min" if self.count != 0 => self.value.min(value),
            "max" if self.count != 0 => self.value.max(value),
            "min" | "max" => value,
            "count" => self.value + 1.0,
            _ => self.value + value,
        };
        self.count += 1;
    }
    fn append(&mut self, delta: Self, op: &str) {
        self.value = match op {
            "min" => self.value.min(delta.value),
            "max" => self.value.max(delta.value),
            _ => self.value + delta.value,
        };
        self.count += delta.count;
    }
    fn result(self, op: &str) -> f64 {
        if op == "avg" {
            self.value / self.count as f64
        } else {
            self.value
        }
    }
}

#[derive(Default)]
struct Bucket {
    previous: Vec<EntityId>,
    previous_value: f64,
    tracked: bool,
    incoming: Total,
    retired_before: u64,
    retired: Total,
    total: Total,
}

impl Bucket {
    fn load(&mut self, id: EntityId, point: &TimeSeriesData) {
        self.previous.push(id);
        self.previous_value = point.value;
        let fields = &point.fields;
        if let (
            Some(Value::UnsignedInteger(before)),
            Some(Value::UnsignedInteger(count)),
            Some(Value::Float(value)),
        ) = (
            fields.get("retired_before"),
            fields.get("retired_count"),
            fields.get("retired_value"),
        ) {
            self.restore(*before, *count, *value);
        }
    }
    fn restore(&mut self, before: u64, count: u64, value: f64) {
        self.tracked = true;
        if before > self.retired_before {
            self.retired_before = before;
            self.retired = Total { count, value };
            self.total = self.retired;
        }
    }
    fn load_metadata(&mut self, sums: &SegmentManager) -> RedDBResult<()> {
        for i in 0..self.previous.len() {
            if let Some(meta) = sums.try_get_metadata(self.previous[i], usize::MAX)? {
                if let (
                    Some(MetadataValue::Timestamp(before)),
                    Some(MetadataValue::Int(count)),
                    Some(MetadataValue::Float(value)),
                ) = (
                    meta.get("retired_before"),
                    meta.get("retired_count"),
                    meta.get("retired_value"),
                ) {
                    self.restore(
                        *before,
                        u64::try_from(*count)
                            .map_err(|_| RedDBError::internal("negative retired count"))?,
                        *value,
                    );
                }
            }
        }
        Ok(())
    }
    fn metadata(&self) -> RedDBResult<Metadata> {
        let mut meta = Metadata::new();
        meta.set(
            "retired_before",
            MetadataValue::Timestamp(self.retired_before),
        );
        meta.set(
            "retired_count",
            MetadataValue::Int(
                i64::try_from(self.retired.count)
                    .map_err(|_| RedDBError::internal("retired count overflow"))?,
            ),
        );
        meta.set("retired_value", MetadataValue::Float(self.retired.value));
        Ok(meta)
    }
    fn row(&self, key: Key, name: &str, op: &str, fields_supported: bool) -> UnifiedEntity {
        let mut fields = HashMap::new();
        if fields_supported {
            fields.insert(
                "retired_before".into(),
                Value::UnsignedInteger(self.retired_before),
            );
            fields.insert(
                "retired_count".into(),
                Value::UnsignedInteger(self.retired.count),
            );
            fields.insert("retired_value".into(), Value::Float(self.retired.value));
        }
        UnifiedEntity::new(
            EntityId::new(0),
            EntityKind::TimeSeriesPoint(Box::new(TimeSeriesPointKind {
                series: name.to_owned(),
                metric: key.metric.clone(),
            })),
            EntityData::TimeSeries(Box::new(TimeSeriesData {
                metric: key.metric,
                series_id: None,
                timestamp_ns: key.start,
                value: self.total.result(op),
                tags: key.tags.into_iter().collect(),
                fields,
            })),
        )
    }
}

pub(crate) struct Rollups {
    policy: DownsamplePolicy,
    buckets: BTreeMap<Key, Bucket>,
    recent: Option<Arc<HashMap<EntityId, Total>>>,
    retention: bool,
    keep_from: u64,
}

enum Refresh {
    BeforeWrite(u64),
    Rebuild(u64),
}

#[derive(Default)]
struct Refreshed {
    totals: HashMap<EntityId, Total>,
    holds: RetentionHolds,
    targets: Vec<(String, ThisCollection, u64)>,
}

#[derive(Default)]
pub(crate) struct RetentionHolds(BTreeMap<u64, BTreeSet<Key>>);

impl RetentionHolds {
    pub(super) fn contains(&self, point: &TimeSeriesData) -> bool {
        self.0.iter().any(|(&width, keys)| {
            keys.contains(&Key::of(point, Rollups::start(point.timestamp_ns, width)))
        })
    }
    pub(super) fn error(&self, raw: &str) -> Option<RedDBError> {
        self.0
            .values()
            .find_map(|keys| keys.first())
            .map(|key| ambiguous(raw, key.start))
    }
}

impl Rollups {
    pub(crate) fn new(contract: &CollectionContract) -> RedDBResult<Vec<Self>> {
        Ok(policies(&contract.metrics_rollup_policies)?
            .into_iter()
            .map(|policy| Self {
                policy,
                buckets: BTreeMap::new(),
                recent: None,
                retention: contract.metrics_raw_retention_ms.is_some(),
                keep_from: 0,
            })
            .collect())
    }
    pub(crate) fn touch(&mut self, point: &TimeSeriesData) {
        if point.value.is_finite() {
            let start = Self::start(point.timestamp_ns, self.policy.bucket_ns);
            self.buckets
                .entry(Key::of(point, start))
                .or_default()
                .incoming
                .push(point.value, &self.policy.aggregation);
        }
    }
    fn start(timestamp: u64, width: u64) -> u64 {
        timestamp / width * width
    }
    fn touches_expired_period(&self) -> bool {
        self.buckets
            .first_key_value()
            .is_some_and(|(key, _)| key.start < self.keep_from)
    }
    fn prepare_late(&self, runtime: &RedDBRuntime, raw: &str) -> RedDBResult<()> {
        let keep_from = self.keep_from;
        let pending = Self {
            policy: self.policy.clone(),
            buckets: self
                .buckets
                .keys()
                .take_while(|k| k.start < keep_from)
                .map(|key| (key.clone(), Bucket::default()))
                .collect(),
            recent: None,
            retention: true,
            keep_from,
        };
        pending.refresh(
            runtime,
            raw,
            Refresh::BeforeWrite(keep_from),
            &mut Refreshed::default(),
        )
    }
    fn add_to_known_totals(&mut self) -> bool {
        let Some(recent) = &self.recent else {
            return false;
        };
        if !self.buckets.values().all(|bucket| {
            matches!(bucket.previous.as_slice(), [id] if recent.contains_key(id))
                && bucket.retired_before == 0
        }) {
            return false;
        }
        for bucket in self.buckets.values_mut() {
            bucket.total = recent[&bucket.previous[0]];
            bucket
                .total
                .append(bucket.incoming, &self.policy.aggregation);
        }
        true
    }
    fn refresh(
        mut self,
        runtime: &RedDBRuntime,
        raw: &str,
        mode: Refresh,
        next: &mut Refreshed,
    ) -> RedDBResult<()> {
        let Some((first, _)) = self.buckets.first_key_value() else {
            return Ok(());
        };
        let first = first.start;
        let last = self
            .buckets
            .last_key_value()
            .expect("touched bucket")
            .0
            .start;
        let db = runtime.db();
        let store = db.store();
        let name = collection(&store, raw, &self.policy.target)?;
        let manager = store
            .get_collection(raw)
            .ok_or_else(|| RedDBError::NotFound(raw.to_owned()))?;
        if store.get_collection(&name).is_none() {
            if matches!(mode, Refresh::BeforeWrite(_)) {
                return Ok(());
            }
            super::ddl::polymorphic_resolver::create_if_missing(
                &db,
                &name,
                crate::catalog::CollectionModel::TIME_SERIES,
            )?;
        }
        let sums = store
            .get_collection(&name)
            .ok_or_else(|| RedDBError::NotFound(name.clone()))?;
        if matches!(mode, Refresh::Rebuild(0)) {
            let identity = ThisCollection::named(&store, &name)
                .filter(|identity| identity.has(&sums))
                .ok_or_else(|| RedDBError::NotFound(name.clone()))?;
            next.targets
                .push((name.clone(), identity, sums.truncations()));
        }
        visit(&sums, first, last, |id, point| {
            if let Some(bucket) = self.buckets.get_mut(&Key::of(point, point.timestamp_ns)) {
                bucket.load(id, point);
            }
        })?;
        let metadata = self.retention && store.format_version() < reddb_file::STORE_VERSION_V12;
        if self.retention {
            for bucket in self
                .buckets
                .values_mut()
                .filter(|bucket| !bucket.tracked || bucket.previous.len() > 1)
            {
                bucket.load_metadata(&sums)?;
            }
        }
        let cutoff = match mode {
            Refresh::BeforeWrite(_) => {
                self.buckets
                    .retain(|_, bucket| !bucket.previous.is_empty() && bucket.retired_before == 0);
                if self.buckets.is_empty() {
                    return Ok(());
                }
                0
            }
            Refresh::Rebuild(cutoff) => cutoff,
        };
        let incremental = self.add_to_known_totals();
        let op = &self.policy.aggregation;
        if !incremental {
            let end = last.saturating_add(self.policy.bucket_ns - 1);
            visit(&manager, first, end, |_, point| {
                if !point.value.is_finite() {
                    return;
                }
                let start = Self::start(point.timestamp_ns, self.policy.bucket_ns);
                let Some(bucket) = self.buckets.get_mut(&Key::of(point, start)) else {
                    return;
                };
                if point.timestamp_ns >= bucket.retired_before {
                    bucket.total.push(point.value, op);
                    if point.timestamp_ns < cutoff {
                        bucket.retired.push(point.value, op);
                    }
                }
            })?;
        }
        let mut rows = Vec::new();
        let mut old = Vec::new();
        let mut totals = Vec::new();
        let mut attributes = Vec::new();
        let cacheable = matches!(mode, Refresh::Rebuild(0))
            && self.buckets.len() + next.totals.len() <= MAX_CACHED_TOTALS;
        for (key, mut bucket) in self.buckets {
            let end = key.start.saturating_add(self.policy.bucket_ns);
            if bucket.retired_before >= end && bucket.previous.len() == 1 {
                continue;
            }
            if let Refresh::BeforeWrite(keep_from) = mode {
                if bucket.total.count != 0 && bucket.tracked {
                    continue;
                }
                crate::bail_if!(
                    bucket.total.count != 0 || end > keep_from || bucket.previous.len() != 1,
                    ambiguous(raw, key.start)
                );
                bucket.retired = Total {
                    count: 1,
                    value: bucket.previous_value,
                };
                bucket.total = bucket.retired;
                bucket.retired_before = end;
            } else if !bucket.tracked
                && !bucket.previous.is_empty()
                && key.start < cutoff.max(self.keep_from)
            {
                if cutoff > 0 {
                    next.holds
                        .0
                        .entry(self.policy.bucket_ns)
                        .or_default()
                        .insert(key);
                    continue;
                }
                if bucket.incoming.count == 0 {
                    continue;
                }
                return Err(ambiguous(raw, key.start));
            }
            if bucket.total.count == 0 {
                continue;
            }
            if bucket.incoming.count == 0
                && cutoff == 0
                && matches!(mode, Refresh::Rebuild(_))
                && bucket.previous.len() == 1
                && (!self.retention || bucket.tracked)
                && bucket.previous_value.to_bits() == bucket.total.result(op).to_bits()
            {
                continue;
            }
            bucket.retired_before = bucket.retired_before.max(cutoff.min(end));
            if cacheable {
                totals.push(bucket.total);
            }
            if metadata {
                attributes.push(bucket.metadata()?);
            }
            rows.push(bucket.row(key, &name, op, self.retention && !metadata));
            old.extend(bucket.previous);
        }
        if !rows.is_empty() {
            let ids = if metadata {
                rows.into_iter()
                    .zip(attributes)
                    .map(|(row, meta)| store.insert_auto_with_metadata(&name, row, Some(meta)))
                    .collect::<Result<Vec<_>, _>>()?
            } else {
                store.bulk_insert(&name, rows)?
            };
            next.totals.extend(ids.into_iter().zip(totals));
            for ids in old.chunks(1024) {
                store.delete_batch(&name, ids)?;
            }
        }
        Ok(())
    }
}

fn ambiguous(raw: &str, start: u64) -> RedDBError {
    crate::err!(InvalidOperation, "legacy rollup for {raw} at {start} needs reconciliation before expiring or replacing samples")
}

pub(crate) fn visit(
    manager: &SegmentManager,
    start_ns: u64,
    end_ns: u64,
    mut visit: impl FnMut(EntityId, &TimeSeriesData),
) -> RedDBResult<()> {
    let filter = SealedTimeFilter {
        column: None,
        start_ns,
        end_ns,
    };
    manager.try_scan_for_each_in_time_range(None, usize::MAX, Some(filter), |entity| {
        if let EntityData::TimeSeries(point) = &entity.data {
            if (start_ns..=end_ns).contains(&point.timestamp_ns) {
                visit(entity.id, point);
            }
        }
        true
    })?;
    Ok(())
}

impl RedDBRuntime {
    pub(crate) fn changed_metrics(
        &self,
        contract: &CollectionContract,
        points: &[UnifiedEntity],
        replay: bool,
    ) -> RedDBResult<Vec<Rollups>> {
        if contract.metrics_rollup_policies.is_empty() || self.vcs_is_versioned(&contract.name)? {
            return Ok(Vec::new());
        }
        let mut tiers = Rollups::new(contract)?;
        let store = self.db().store();
        let raw = store
            .get_collection(&contract.name)
            .ok_or_else(|| RedDBError::NotFound(contract.name.clone()))?;
        let prior = self.inner.reconciled_rollups.lock().remove(&contract.name);
        let reconciled = prior.is_some_and(|state| state.current(&store, &raw));
        let recent = if replay || !reconciled {
            None
        } else {
            let recent = self.inner.last_rollups.lock().take();
            recent.filter(|last| last.current(&raw))
        };
        let keep_from = contract.metrics_raw_retention_ms.map_or(0, |retention| {
            (crate::utils::now_unix_nanos().min(u128::from(u64::MAX)) as u64)
                .saturating_sub(retention.saturating_mul(1_000_000))
        });
        for tier in &mut tiers {
            tier.recent = recent.as_ref().map(|last| Arc::clone(&last.by_id));
            tier.keep_from = keep_from;
        }
        for entity in points {
            if let EntityData::TimeSeries(point) = &entity.data {
                for tier in &mut tiers {
                    tier.touch(point);
                }
            }
        }
        if !replay && tiers.iter().any(Rollups::touches_expired_period) {
            self.check_write(crate::runtime::write_gate::WriteKind::Dml)?;
            let sizes = points
                .iter()
                .map(crate::storage::unified::memory_size::entity_bytes);
            self.check_memory_line(&contract.name, sizes.sum::<usize>() as u64)?;
            for tier in tiers.iter().filter(|tier| tier.touches_expired_period()) {
                tier.prepare_late(self, &contract.name)?;
            }
        }
        if !reconciled {
            visit(&raw, 0, u64::MAX, |_, point| {
                if point.value.is_finite() {
                    for tier in &mut tiers {
                        let start = Rollups::start(point.timestamp_ns, tier.policy.bucket_ns);
                        tier.buckets.entry(Key::of(point, start)).or_default();
                    }
                }
            })?;
        }
        Ok(tiers)
    }
    pub(crate) fn refresh_metrics(
        &self,
        raw: &str,
        tiers: Vec<Rollups>,
        cutoff: u64,
    ) -> RedDBResult<RetentionHolds> {
        if tiers.is_empty() {
            return Ok(RetentionHolds::default());
        }
        let tier_count = tiers.len();
        let mut next = Refreshed::default();
        for tier in tiers {
            tier.refresh(self, raw, Refresh::Rebuild(cutoff), &mut next)?;
        }
        if cutoff == 0 && next.targets.len() == tier_count {
            let store = self.db().store();
            let source = ThisCollection::named(&store, raw)
                .ok_or_else(|| RedDBError::NotFound(raw.to_owned()))?;
            self.inner.reconciled_rollups.lock().insert(
                raw.to_owned(),
                Reconciled {
                    source: source.clone(),
                    targets: next.targets,
                },
            );
            if !next.totals.is_empty() {
                let manager = store
                    .get_collection(raw)
                    .ok_or_else(|| RedDBError::NotFound(raw.to_owned()))?;
                let last = LastRollups {
                    source,
                    revision: manager.content_revision(),
                    backing: manager.backing_revision(),
                    rows: manager.count(),
                    by_id: Arc::new(next.totals),
                };
                *self.inner.last_rollups.lock() = Some(last);
            }
        }
        Ok(next.holds)
    }
    pub(crate) fn insert_metrics_samples(
        &self,
        contract: &CollectionContract,
        entities: Vec<UnifiedEntity>,
    ) -> RedDBResult<(Vec<EntityId>, Vec<Rollups>)> {
        let tiers = self.changed_metrics(contract, &entities, false)?;
        let ids = self.insert_prepared_metrics_samples(&contract.name, entities)?;
        Ok((ids, tiers))
    }
    pub(crate) fn insert_prepared_metrics_samples(
        &self,
        collection: &str,
        mut entities: Vec<UnifiedEntity>,
    ) -> RedDBResult<Vec<EntityId>> {
        self.check_write(crate::runtime::write_gate::WriteKind::Dml)?;
        let sizes = entities
            .iter()
            .map(crate::storage::unified::memory_size::entity_bytes);
        self.check_memory_line(collection, sizes.sum::<usize>() as u64)?;
        let store = self.db().store();
        let ids = if let Some(xid) = self.write_xid(collection) {
            for entity in &mut entities {
                entity.set_xmin(xid);
                self.stamp_vcs_creation(collection, entity)?;
            }
            let ids = store.bulk_insert(collection, entities)?;
            self.cdc_emit_insert_batch_no_cache_invalidate(collection, &ids, "timeseries")?;
            ids
        } else if self.vcs_is_versioned(collection)? {
            let _publication = store.vault_publication_lock.lock();
            self.with_versioned_graph_insert(|| {
                let xid = self
                    .write_xid(collection)
                    .or_else(|| self.graph_insert_xid())
                    .expect("versioned writer");
                for entity in &mut entities {
                    entity.set_xmin(xid);
                    self.stamp_vcs_creation(collection, entity)?;
                }
                Ok(store.bulk_insert(collection, entities)?)
            })?
        } else {
            store.bulk_insert(collection, entities)?
        };
        self.invalidate_result_cache();
        Ok(ids)
    }
}
