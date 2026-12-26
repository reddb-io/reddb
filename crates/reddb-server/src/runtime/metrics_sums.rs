use super::RedDBRuntime;
use crate::physical::CollectionContract;
use crate::storage::timeseries::retention::DownsamplePolicy;
use crate::storage::{
    EntityData, EntityId, EntityKind, SegmentManager, TimeSeriesData, TimeSeriesPointKind,
    UnifiedEntity,
};
use crate::{RedDBError, RedDBResult};
use reddb_engine::storage::metadata_codec::SealedTimeFilter;
use reddb_types::Value;
use std::collections::{BTreeMap, HashMap};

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
    retired_before: u64,
    retired: Total,
    total: Total,
}

impl Bucket {
    fn load(&mut self, id: EntityId, point: &TimeSeriesData) {
        self.previous.push(id);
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
}

impl Rollups {
    pub(crate) fn new(contract: &CollectionContract) -> Vec<Self> {
        policies(contract)
            .map(|policy| Self {
                policy,
                buckets: BTreeMap::new(),
            })
            .collect()
    }

    pub(crate) fn touch(&mut self, point: &TimeSeriesData) {
        if point.value.is_finite() {
            let start = self.start(point.timestamp_ns);
            self.buckets.entry(Key::of(point, start)).or_default();
        }
    }

    fn start(&self, timestamp: u64) -> u64 {
        timestamp / self.policy.bucket_ns * self.policy.bucket_ns
    }

    fn refresh(mut self, runtime: &RedDBRuntime, raw: &str, cutoff: u64) -> RedDBResult<()> {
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
        let op = &self.policy.aggregation;
        let end = last.saturating_add(self.policy.bucket_ns - 1);
        visit(&manager, first, end, |_, point| {
            if !point.value.is_finite() {
                return;
            }
            let start = self.start(point.timestamp_ns);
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
        let mut rows = Vec::new();
        let mut old = Vec::new();
        for (key, mut bucket) in self.buckets {
            if bucket.total.count == 0 {
                continue;
            }
            let end = key.start.saturating_add(self.policy.bucket_ns);
            if bucket.retired_before >= end && bucket.previous.len() == 1 {
                continue;
            }
            bucket.retired_before = bucket.retired_before.max(cutoff.min(end));
            rows.push(bucket.row(key, &name, op));
            old.extend(bucket.previous);
        }
        if !rows.is_empty() {
            store.bulk_insert(&name, rows)?;
            for ids in old.chunks(1024) {
                store.delete_batch(&name, ids)?;
            }
        }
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
    ) -> RedDBResult<Vec<Rollups>> {
        if contract.metrics_rollup_policies.is_empty() || self.vcs_is_versioned(&contract.name)? {
            return Ok(Vec::new());
        }
        let mut tiers = Rollups::new(contract);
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
        for tier in tiers {
            tier.refresh(self, raw, cutoff)?;
        }
        Ok(())
    }
}
