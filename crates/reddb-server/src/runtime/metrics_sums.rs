use super::RedDBRuntime;
use crate::physical::CollectionContract;
use crate::storage::timeseries::retention::DownsamplePolicy;
use crate::storage::unified::store::RowPublication;
use crate::storage::{
    EntityData, EntityId, EntityKind, SegmentManager, TimeSeriesData, TimeSeriesPointKind,
    UnifiedEntity,
};
use crate::{RedDBError, RedDBResult};
use reddb_engine::storage::metadata_codec::SealedTimeFilter;
use reddb_types::Value;
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

const MAX_CACHED_TOTALS: usize = 1024;

pub(super) struct LastRollups {
    revision: (u64, Vec<(u64, u64)>),
    backing: u64,
    rows: usize,
    by_id: Arc<HashMap<EntityId, Total>>,
}

impl LastRollups {
    fn current(&self, raw: &SegmentManager) -> bool {
        self.rows == raw.count()
            && self.backing == raw.backing_revision()
            && self.revision == raw.content_revision()
    }
}

pub(crate) fn policies(
    contract: &CollectionContract,
) -> impl Iterator<Item = DownsamplePolicy> + '_ {
    contract
        .metrics_rollup_policies
        .iter()
        .filter_map(|spec| DownsamplePolicy::parse(spec))
        .filter(|p| {
            p.source == "raw"
                && p.bucket_ns > 0
                && matches!(
                    p.aggregation.as_str(),
                    "sum" | "min" | "max" | "count" | "avg"
                )
        })
}

pub(crate) fn collection(raw: &str, target: &str) -> String {
    let name = target.replace(|c: char| !c.is_ascii_alphanumeric() && c != '_', "_");
    format!("red_metrics_rollup_{raw}_{name}")
}

#[derive(PartialEq, Eq, PartialOrd, Ord)]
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
            if *before > self.retired_before {
                self.retired_before = *before;
                self.retired = Total {
                    count: *count,
                    value: *value,
                };
                self.total = self.retired;
            }
        }
    }

    fn row(&self, key: Key, name: &str, op: &str) -> UnifiedEntity {
        let mut fields = HashMap::new();
        if self.retired.count != 0 {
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
    keep_from: u64,
}

impl Rollups {
    pub(crate) fn new(contract: &CollectionContract) -> Vec<Self> {
        policies(contract)
            .map(|policy| Self {
                policy,
                buckets: BTreeMap::new(),
                recent: None,
                keep_from: 0,
            })
            .collect()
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
        cutoff: u64,
        next: &mut HashMap<EntityId, Total>,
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
        let name = collection(raw, &self.policy.target);
        let db = runtime.db();
        let store = db.store();
        let manager = store
            .get_collection(raw)
            .ok_or_else(|| RedDBError::NotFound(raw.to_owned()))?;
        if store.get_collection(&name).is_none() {
            super::ddl::polymorphic_resolver::create_if_missing(
                &db,
                &name,
                crate::catalog::CollectionModel::TIME_SERIES,
            )?;
        }
        let sums = store
            .get_collection(&name)
            .ok_or_else(|| RedDBError::NotFound(name.clone()))?;
        visit(&sums, first, last, |id, point| {
            if let Some(bucket) = self.buckets.get_mut(&Key::of(point, point.timestamp_ns)) {
                bucket.load(id, point);
            }
        })?;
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
        let cacheable = cutoff == 0 && self.buckets.len() + next.len() <= MAX_CACHED_TOTALS;
        for (key, mut bucket) in self.buckets {
            if bucket.total.count == 0 {
                continue;
            }
            let end = key.start.saturating_add(self.policy.bucket_ns);
            if bucket.retired_before >= end && bucket.previous.len() == 1 {
                continue;
            }
            if end <= self.keep_from
                && bucket.previous.len() == 1
                && bucket.retired.count == 0
                && bucket.total.count == bucket.incoming.count
            {
                bucket.retired = Total {
                    count: 1,
                    value: bucket.previous_value,
                };
                bucket.total = bucket.retired;
                bucket.retired_before = end;
            }
            bucket.retired_before = bucket.retired_before.max(cutoff.min(end));
            if cacheable {
                totals.push(bucket.total);
            }
            rows.push(bucket.row(key, &name, op));
            old.extend(bucket.previous);
        }
        if rows.is_empty() {
            return Ok(());
        }
        let ids = if old.is_empty() {
            store.bulk_insert(&name, rows)?
        } else {
            let mut ids = Vec::with_capacity(rows.len());
            let mut inserts = Vec::with_capacity(rows.len());
            for mut row in rows {
                row.id = store.next_entity_id();
                ids.push(row.id);
                inserts.push((name.clone(), row, None));
            }
            store.publish_rows(RowPublication {
                inserts,
                deletes: old.into_iter().map(|id| (name.clone(), id)).collect(),
                ..Default::default()
            })?;
            #[cfg(test)]
            if std::env::var_os("REDDB_TEST_EXIT_AFTER_ROLLUP_WRITE").is_some() {
                std::process::exit(86);
            }
            ids
        };
        next.extend(ids.into_iter().zip(totals));
        Ok(())
    }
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
    manager
        .rows(crate::storage::Versions::Latest)
        .in_time_range(filter)
        .each(|entity| {
            if let EntityData::TimeSeries(point) = &entity.data {
                visit(entity.id, point);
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
        let mut tiers = Rollups::new(contract);
        if !replay {
            let store = self.db().store();
            let raw = store
                .get_collection(&contract.name)
                .ok_or_else(|| RedDBError::NotFound(contract.name.clone()))?;
            let recent = self.inner.last_rollups.lock().take();
            let recent = recent.filter(|last| last.current(&raw));
            let keep_from = contract.metrics_raw_retention_ms.map_or(0, |retention| {
                (crate::utils::now_unix_nanos().min(u128::from(u64::MAX)) as u64)
                    .saturating_sub(retention.saturating_mul(1_000_000))
            });
            for tier in &mut tiers {
                tier.recent = recent.as_ref().map(|last| Arc::clone(&last.by_id));
                tier.keep_from = keep_from;
            }
        }
        for entity in points {
            if let EntityData::TimeSeries(point) = &entity.data {
                for tier in &mut tiers {
                    tier.touch(point);
                }
            }
        }
        Ok(tiers)
    }

    pub(crate) fn refresh_metrics(
        &self,
        raw: &str,
        tiers: Vec<Rollups>,
        cutoff: u64,
    ) -> RedDBResult<()> {
        if tiers.is_empty() {
            return Ok(());
        }
        let mut next = HashMap::new();
        for tier in tiers {
            tier.refresh(self, raw, cutoff, &mut next)?;
        }
        if !next.is_empty() {
            if let Some(manager) = self.db().store().get_collection(raw) {
                let last = LastRollups {
                    revision: manager.content_revision(),
                    backing: manager.backing_revision(),
                    rows: manager.count(),
                    by_id: Arc::new(next),
                };
                *self.inner.last_rollups.lock() = Some(last);
            }
        }
        Ok(())
    }
}
