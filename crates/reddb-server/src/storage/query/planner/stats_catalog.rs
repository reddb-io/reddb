use std::collections::{BTreeSet, HashMap, HashSet};
use std::hash::{DefaultHasher, Hash, Hasher};
use std::sync::Arc;

use super::cost::{ColumnStats, TableStats};
use super::histogram::{Bucket, ColumnValue, Histogram, MostCommonValues};
use crate::storage::unified::entity::{EntityId, RowData};
use crate::storage::UnifiedStore;
use crate::storage::{EntityData, EntityKind, StoreError, UnifiedEntity};
use reddb_types::{value_to_canonical_key, CanonicalKey, Value};

pub(crate) const STATS_COLLECTION: &str = "red.query.stats_catalog";
const DEFAULT_ROWS_PER_PAGE: u64 = 100;
const DEFAULT_SAMPLE_TARGET: usize = 30_000;
const DEFAULT_BUCKETS: usize = 100;
const DEFAULT_MCV_SIZE: usize = 100;
const MAX_STAT_VALUE_BYTES: usize = 4096;
const MAX_HISTOGRAM_SAMPLE_BYTES: usize = 1024 * 1024;
/// How many columns one read of the rows covers. Each one keeps samples, so this
/// bounds the memory, and the number of reads stays small for wide documents.
const COLUMNS_PER_READ: usize = 16;

#[derive(Debug, Clone)]
pub(crate) struct AnalyzedColumnStats {
    pub name: String,
    pub distinct_count: u64,
    pub null_count: u64,
    pub min_value: Option<Value>,
    pub max_value: Option<Value>,
    pub histogram: Option<Histogram>,
    pub mcv: Option<MostCommonValues>,
}

#[derive(Debug, Clone)]
pub(crate) struct AnalyzedTableStats {
    pub table: String,
    pub row_count: u64,
    pub avg_row_size: u64,
    pub page_count: u64,
    pub columns: Vec<AnalyzedColumnStats>,
}

/// What the planner knows of one table. The two maps go by column.
#[derive(Default)]
pub(crate) struct PersistedTableStats {
    /// `None` if the table does not exist and `ANALYZE` never saw it.
    pub table: Option<TableStats>,
    pub histograms: HashMap<String, Histogram>,
    pub mcvs: HashMap<String, MostCommonValues>,
}

/// Reads every stored row, also those that a restart left only on disk.
pub(crate) fn analyze_collection(
    store: &UnifiedStore,
    table: &str,
) -> Result<Option<AnalyzedTableStats>, StoreError> {
    let Some(manager) = store.get_collection(table) else {
        return Ok(None);
    };
    if let Some(schema) = manager.column_schema() {
        if let Some(stats) = analyze_schema_collection(table, &manager, &schema)? {
            return Ok(Some(stats));
        }
    }
    let mut row_count = 0usize;
    let mut total_bytes = 0usize;
    let mut names = BTreeSet::new();
    manager.rows(crate::storage::Versions::All).each(|entity| {
        row_count += 1;
        for_each_entity_field(entity, |name, value| {
            if !names.contains(name) {
                names.insert(name.to_string());
            }
            total_bytes = total_bytes.saturating_add(name.len() + approximate_value_size(value));
        });
        true
    })?;
    let names: Vec<String> = names.into_iter().collect();
    let columns = analyze_columns(&manager, &names, row_count, |entity, names, observe| {
        for (index, name) in names.iter().enumerate() {
            let value = match &entity.data {
                EntityData::Row(row) => row.get_field(name),
                EntityData::Node(node) => node.properties.get(name),
                _ => None,
            };
            observe(index, value);
        }
        true
    })?;
    Ok(Some(AnalyzedTableStats {
        table: table.to_string(),
        row_count: row_count as u64,
        avg_row_size: total_bytes.checked_div(row_count).unwrap_or(0) as u64,
        page_count: (row_count as u64 / DEFAULT_ROWS_PER_PAGE).max(1),
        columns,
    }))
}

fn analyze_schema_collection(
    table: &str,
    manager: &reddb_engine::storage::manager::SegmentManager,
    schema: &Arc<Vec<String>>,
) -> Result<Option<AnalyzedTableStats>, StoreError> {
    let expected_rows = manager.count();
    let sample_all = expected_rows <= DEFAULT_SAMPLE_TARGET;
    let samples = if sample_all {
        Vec::new()
    } else {
        sample_indices(expected_rows, DEFAULT_SAMPLE_TARGET)
    };
    let schema_name_bytes: usize = schema.iter().map(String::len).sum();
    let mut analyzers: Vec<ColumnAnalyzer> = schema
        .iter()
        .map(|name| ColumnAnalyzer::new(name.as_str()))
        .collect();
    let mut row_count = 0usize;
    let mut total_bytes = 0usize;
    let mut sample_pos = 0usize;
    let mut homogeneous = true;
    manager.rows(crate::storage::Versions::All).each(|entity| {
        let EntityData::Row(row) = &entity.data else {
            homogeneous = false;
            return false;
        };
        if row.named.is_some()
            || !row
                .schema
                .as_ref()
                .is_some_and(|s| Arc::ptr_eq(s, schema) && row.columns.len() == schema.len())
        {
            homogeneous = false;
            return false;
        }
        let sampled = if sample_all {
            true
        } else if sample_pos < samples.len() && samples[sample_pos] == row_count {
            sample_pos += 1;
            true
        } else {
            false
        };
        row_count += 1;
        total_bytes = total_bytes.saturating_add(schema_name_bytes);
        for (analyzer, value) in analyzers.iter_mut().zip(row.columns.iter()) {
            total_bytes = total_bytes.saturating_add(approximate_value_size(value));
            analyzer.observe(Some(value), sampled);
        }
        true
    })?;
    if !homogeneous {
        return Ok(None);
    }
    if row_count == 0 {
        return Ok(Some(AnalyzedTableStats {
            table: table.to_string(),
            row_count: 0,
            avg_row_size: 0,
            page_count: 1,
            columns: Vec::new(),
        }));
    }
    let mut columns: Vec<AnalyzedColumnStats> =
        analyzers.into_iter().map(ColumnAnalyzer::finish).collect();
    columns.sort_unstable_by(|a, b| a.name.cmp(&b.name));
    Ok(Some(AnalyzedTableStats {
        table: table.to_string(),
        row_count: row_count as u64,
        avg_row_size: total_bytes.checked_div(row_count).unwrap_or(0) as u64,
        page_count: (row_count as u64 / DEFAULT_ROWS_PER_PAGE).max(1),
        columns,
    }))
}

pub(crate) fn analyze_entity_fields(
    table: &str,
    entities: &[(EntityId, Vec<(String, Value)>)],
) -> AnalyzedTableStats {
    let row_count = entities.len() as u64;
    let page_count = (row_count / DEFAULT_ROWS_PER_PAGE).max(1);
    let avg_row_size = average_row_size(entities);
    let sample_indices = sample_indices(entities.len(), DEFAULT_SAMPLE_TARGET);

    let mut column_names = BTreeSet::new();
    for (_, fields) in entities {
        for (name, _) in fields {
            column_names.insert(name.clone());
        }
    }

    let columns = column_names
        .into_iter()
        .map(|column| analyze_column(&column, entities, &sample_indices))
        .collect();

    AnalyzedTableStats {
        table: table.to_string(),
        row_count,
        avg_row_size,
        page_count,
        columns,
    }
}

pub(crate) fn persist_table_stats(store: &UnifiedStore, stats: &AnalyzedTableStats) {
    let _ = store.get_or_create_collection(STATS_COLLECTION);
    if persisted_table_stats_match(store, stats) {
        return;
    }
    clear_existing_table_stats(store, &stats.table);
    insert_stats_row(
        store,
        vec![
            ("kind".to_string(), Value::text("table".to_string())),
            ("table".to_string(), Value::text(stats.table.clone())),
            (
                "row_count".to_string(),
                Value::UnsignedInteger(stats.row_count),
            ),
            (
                "avg_row_size".to_string(),
                Value::UnsignedInteger(stats.avg_row_size),
            ),
            (
                "page_count".to_string(),
                Value::UnsignedInteger(stats.page_count),
            ),
        ],
    );

    for column in &stats.columns {
        let hist_bounds = column
            .histogram
            .as_ref()
            .map(histogram_bounds)
            .unwrap_or_default();
        let hist_total = column
            .histogram
            .as_ref()
            .map(|hist| hist.total_count)
            .unwrap_or(0);
        let (mcv_values, mcv_freqs) = column
            .mcv
            .as_ref()
            .map(mcv_arrays)
            .unwrap_or_else(|| (Vec::new(), Vec::new()));

        // Cap each array to a per-array byte budget so the serialised
        // stats row never exceeds the B-tree's `MAX_VALUE_SIZE`. Wide
        // columns (long TEXT MCVs, JSON histogram bounds) used to
        // overflow on bulk rebuild — see the storage engine's
        // `B-tree bulk rebuild error: Value too large`. Truncating
        // is loss-tolerant: planner accuracy degrades gracefully but
        // the engine stays sound.
        const PER_ARRAY_BYTE_BUDGET: usize = 256;
        let hist_bounds = truncate_array_values_to_fit(hist_bounds, PER_ARRAY_BYTE_BUDGET);
        let mcv_values = truncate_array_values_to_fit(mcv_values, PER_ARRAY_BYTE_BUDGET);
        // mcv_freqs stays in lock-step with mcv_values — drop the same tail.
        let mcv_freqs = if mcv_freqs.len() > mcv_values.len() {
            mcv_freqs.into_iter().take(mcv_values.len()).collect()
        } else {
            mcv_freqs
        };

        insert_stats_row(
            store,
            vec![
                ("kind".to_string(), Value::text("column".to_string())),
                ("table".to_string(), Value::text(stats.table.clone())),
                ("column".to_string(), Value::text(column.name.clone())),
                (
                    "distinct_count".to_string(),
                    Value::UnsignedInteger(column.distinct_count),
                ),
                (
                    "null_count".to_string(),
                    Value::UnsignedInteger(column.null_count),
                ),
                (
                    "min_value".to_string(),
                    column.min_value.clone().unwrap_or(Value::Null),
                ),
                (
                    "max_value".to_string(),
                    column.max_value.clone().unwrap_or(Value::Null),
                ),
                (
                    "hist_total_count".to_string(),
                    Value::UnsignedInteger(hist_total),
                ),
                ("hist_bounds".to_string(), Value::Array(hist_bounds)),
                ("mcv_values".to_string(), Value::Array(mcv_values)),
                ("mcv_freqs".to_string(), Value::Array(mcv_freqs)),
            ],
        );
    }
}

pub(crate) fn clear_table_stats(store: &UnifiedStore, table: &str) {
    clear_existing_table_stats(store, table);
}

/// The number of rows is the present one, the rest is what `ANALYZE` stored.
pub(crate) fn load_table_stats(store: &UnifiedStore, table: &str) -> PersistedTableStats {
    let rows = store
        .get_collection(table)
        .map(|manager| manager.count() as u64);
    let mut loaded = PersistedTableStats {
        table: rows.map(|row_count| TableStats {
            row_count,
            avg_row_size: 128,
            page_count: (row_count / DEFAULT_ROWS_PER_PAGE).max(1),
            columns: Vec::new(),
        }),
        ..Default::default()
    };

    let Some(manager) = store.get_collection(STATS_COLLECTION) else {
        return loaded;
    };

    let read = manager.rows(crate::storage::Versions::All).each(|entity| {
        let Some(row) = entity.data.as_row() else {
            return true;
        };
        let Some(kind) = text_field(row, "kind") else {
            return true;
        };
        if text_field(row, "table") != Some(table) {
            return true;
        }
        match kind {
            "table" => {
                let entry = loaded.table.get_or_insert_with(TableStats::default);
                if rows.is_none() {
                    entry.row_count = u64_field(row, "row_count").unwrap_or(entry.row_count);
                }
                entry.avg_row_size =
                    u64_field(row, "avg_row_size").unwrap_or(u64::from(entry.avg_row_size)) as u32;
                let pages = u64_field(row, "page_count").unwrap_or(entry.page_count);
                entry.page_count = match rows {
                    Some(rows) => pages.max(rows / DEFAULT_ROWS_PER_PAGE).max(1),
                    None => pages,
                };
            }
            "column" => {
                let Some(column_name) = text_field(row, "column") else {
                    return true;
                };
                let min_value = row.get_field("min_value").and_then(non_null_value);
                let max_value = row.get_field("max_value").and_then(non_null_value);

                let entry = loaded.table.get_or_insert_with(TableStats::default);
                // An `ANALYZE` after a restart used to add a second set of
                // entries. The newest one counts.
                entry.columns.retain(|column| column.name != column_name);
                entry.columns.push(ColumnStats {
                    name: column_name.to_string(),
                    distinct_count: u64_field(row, "distinct_count").unwrap_or(0),
                    null_count: u64_field(row, "null_count").unwrap_or(0),
                    min_value: min_value.as_ref().map(value_debug_string),
                    max_value: max_value.as_ref().map(value_debug_string),
                    has_index: false,
                });

                if let Some(bounds) = array_field(row, "hist_bounds") {
                    let total = u64_field(row, "hist_total_count").unwrap_or(0);
                    if let Some(histogram) = histogram_from_bounds(&bounds, total) {
                        loaded.histograms.insert(column_name.to_string(), histogram);
                    }
                }

                let values = array_field(row, "mcv_values").unwrap_or_default();
                let freqs = array_field(row, "mcv_freqs").unwrap_or_default();
                if let Some(mcv) = mcv_from_arrays(&values, &freqs) {
                    loaded.mcvs.insert(column_name.to_string(), mcv);
                }
            }
            _ => {}
        }
        true
    });
    if let Err(error) = read {
        tracing::warn!(%error, "stored table statistics cannot be read");
    }

    loaded
}

fn analyze_column(
    column: &str,
    entities: &[(EntityId, Vec<(String, Value)>)],
    sample_indices: &[usize],
) -> AnalyzedColumnStats {
    analyze_column_values(column, sample_indices, |visit| {
        for (_, fields) in entities {
            visit(field_value(fields, column));
        }
    })
}

/// Reads the rows once for every [`COLUMNS_PER_READ`] of the `names`. `visit`
/// gets a row and some of the names, and reports the value of each one by its
/// position. It returns false for an entity that is not a row.
pub(crate) fn analyze_columns(
    manager: &reddb_engine::storage::manager::SegmentManager,
    names: &[String],
    row_count: usize,
    mut visit: impl FnMut(&UnifiedEntity, &[String], &mut dyn FnMut(usize, Option<&Value>)) -> bool,
) -> Result<Vec<AnalyzedColumnStats>, StoreError> {
    let samples = sample_indices(row_count, DEFAULT_SAMPLE_TARGET);
    let mut columns = Vec::with_capacity(names.len());
    for names in names.chunks(COLUMNS_PER_READ) {
        let mut analyzers: Vec<ColumnAnalyzer> =
            names.iter().map(|name| ColumnAnalyzer::new(name)).collect();
        let mut row = 0usize;
        let mut sample_pos = 0usize;
        manager.rows(crate::storage::Versions::All).each(|entity| {
            let sampled = samples.get(sample_pos) == Some(&row);
            let is_row = visit(entity, names, &mut |index, value| {
                analyzers[index].observe(value, sampled)
            });
            if is_row {
                row += 1;
                sample_pos += usize::from(sampled);
            }
            true
        })?;
        columns.extend(analyzers.into_iter().map(ColumnAnalyzer::finish));
    }
    Ok(columns)
}

struct ColumnAnalyzer {
    name: String,
    null_count: u64,
    distinct: Option<HashSet<u64>>,
    cardinality: crate::storage::primitives::HyperLogLog,
    min_key: Option<CanonicalKey>,
    min_value: Option<Value>,
    max_key: Option<CanonicalKey>,
    max_value: Option<Value>,
    bounds_fit: bool,
    sample_for_hist: Vec<ColumnValue>,
    sample_counts: HashMap<ColumnValue, u64>,
    histogram_bytes: usize,
}

impl ColumnAnalyzer {
    fn new(name: &str) -> Self {
        Self {
            name: name.to_string(),
            null_count: 0,
            distinct: Some(HashSet::new()),
            cardinality: crate::storage::primitives::HyperLogLog::new(),
            min_key: None,
            min_value: None,
            max_key: None,
            max_value: None,
            bounds_fit: true,
            sample_for_hist: Vec::new(),
            sample_counts: HashMap::new(),
            histogram_bytes: 0,
        }
    }

    fn observe(&mut self, value: Option<&Value>, sampled: bool) {
        match value {
            Some(Value::Null) | None => self.null_count += 1,
            Some(value) => {
                let mut hash = DefaultHasher::new();
                value.hash(&mut hash);
                let fingerprint = hash.finish();
                self.cardinality.add(&fingerprint.to_le_bytes());
                if let Some(values) = self.distinct.as_mut() {
                    values.insert(fingerprint);
                    if values.len() > DEFAULT_SAMPLE_TARGET {
                        self.distinct = None;
                    }
                }
                let bytes = approximate_value_size(value);
                if bytes > MAX_STAT_VALUE_BYTES {
                    self.bounds_fit = false;
                    self.min_key = None;
                    self.min_value = None;
                    self.max_key = None;
                    self.max_value = None;
                }
                if let Some(key) = self
                    .bounds_fit
                    .then(|| value_to_canonical_key(value))
                    .flatten()
                {
                    if self.min_key.as_ref().is_none_or(|current| key < *current) {
                        self.min_key = Some(key.clone());
                        self.min_value = Some(value.clone());
                    }
                    if self.max_key.as_ref().is_none_or(|current| key > *current) {
                        self.max_key = Some(key);
                        self.max_value = Some(value.clone());
                    }
                }
                if sampled
                    && bytes <= MAX_HISTOGRAM_SAMPLE_BYTES.saturating_sub(self.histogram_bytes)
                {
                    if let Some(hist_value) = value_to_histogram_value(value) {
                        self.histogram_bytes += bytes;
                        self.sample_for_hist.push(hist_value.clone());
                        *self.sample_counts.entry(hist_value).or_insert(0) += 1;
                    }
                }
            }
        }
    }

    fn finish(self) -> AnalyzedColumnStats {
        let histogram = if self.sample_for_hist.is_empty() {
            None
        } else {
            Some(Histogram::equi_depth_from_sample(
                self.sample_for_hist.clone(),
                DEFAULT_BUCKETS.min(self.sample_for_hist.len()),
            ))
        };

        let mcv = if self.sample_counts.is_empty() {
            None
        } else {
            let mut items = self.sample_counts.into_iter().collect::<Vec<_>>();
            items.sort_by(|left, right| right.1.cmp(&left.1).then_with(|| left.0.cmp(&right.0)));
            items.truncate(DEFAULT_MCV_SIZE);
            let total = self.sample_for_hist.len() as f64;
            Some(MostCommonValues::new(
                items
                    .into_iter()
                    .map(|(value, count)| (value, count as f64 / total))
                    .collect(),
            ))
        };

        AnalyzedColumnStats {
            name: self.name,
            distinct_count: self
                .distinct
                .map_or_else(|| self.cardinality.count(), |values| values.len() as u64),
            null_count: self.null_count,
            min_value: self.min_value,
            max_value: self.max_value,
            histogram,
            mcv,
        }
    }
}

fn analyze_column_values(
    column: &str,
    sample_indices: &[usize],
    scan: impl FnOnce(&mut dyn FnMut(Option<&Value>)),
) -> AnalyzedColumnStats {
    let mut analyzer = ColumnAnalyzer::new(column);
    let mut row = 0usize;
    let mut sample_pos = 0usize;

    scan(&mut |value| {
        let sampled = if sample_pos < sample_indices.len() && sample_indices[sample_pos] == row {
            sample_pos += 1;
            true
        } else {
            false
        };
        row += 1;
        analyzer.observe(value, sampled);
    });

    analyzer.finish()
}

fn average_row_size(entities: &[(EntityId, Vec<(String, Value)>)]) -> u64 {
    if entities.is_empty() {
        return 0;
    }
    let total = entities
        .iter()
        .map(|(_, fields)| {
            fields
                .iter()
                .map(|(name, value)| name.len() + approximate_value_size(value))
                .sum::<usize>()
        })
        .sum::<usize>();
    (total / entities.len()) as u64
}

fn sample_indices(total_rows: usize, sample_target: usize) -> Vec<usize> {
    if total_rows <= sample_target {
        return (0..total_rows).collect();
    }
    let mut reservoir = crate::storage::query::analyze_cmd::Reservoir::new(sample_target, 1);
    for idx in 0..total_rows {
        reservoir.observe(idx);
    }
    reservoir.into_sorted_indices()
}

fn for_each_entity_field(entity: &UnifiedEntity, mut visit: impl FnMut(&str, &Value)) {
    match &entity.data {
        EntityData::Row(row) => {
            if let Some(named) = &row.named {
                for (name, value) in named.iter() {
                    visit(name, value);
                }
            } else if let Some(schema) = &row.schema {
                for (name, value) in schema.iter().zip(&row.columns) {
                    visit(name, value);
                }
            }
        }
        EntityData::Node(node) => {
            for (name, value) in &node.properties {
                visit(name, value);
            }
        }
        _ => {}
    }
}

fn field_value<'a>(fields: &'a [(String, Value)], column: &str) -> Option<&'a Value> {
    fields
        .iter()
        .find(|(name, _)| name == column)
        .map(|(_, value)| value)
}

fn value_to_histogram_value(value: &Value) -> Option<ColumnValue> {
    match value {
        Value::Integer(v)
        | Value::BigInt(v)
        | Value::Timestamp(v)
        | Value::Duration(v)
        | Value::Decimal(v)
        | Value::TimestampMs(v) => Some(ColumnValue::Int(*v)),
        Value::UnsignedInteger(v) => Some(ColumnValue::Int(*v as i64)),
        Value::Phone(v) => Some(ColumnValue::Int(*v as i64)),
        Value::Semver(v) => Some(ColumnValue::Int(i64::from(*v))),
        Value::Port(v) => Some(ColumnValue::Int(i64::from(*v))),
        Value::PageRef(v) => Some(ColumnValue::Int(i64::from(*v))),
        Value::EnumValue(v) => Some(ColumnValue::Int(i64::from(*v))),
        Value::Date(v) => Some(ColumnValue::Int(i64::from(*v))),
        Value::Time(v) => Some(ColumnValue::Int(i64::from(*v))),
        Value::Latitude(v) => Some(ColumnValue::Int(i64::from(*v))),
        Value::Longitude(v) => Some(ColumnValue::Int(i64::from(*v))),
        Value::Float(v) if v.is_finite() => Some(ColumnValue::Float(*v)),
        Value::Text(v) => Some(ColumnValue::Text(v.to_string())),
        Value::Email(v)
        | Value::Url(v)
        | Value::NodeRef(v)
        | Value::EdgeRef(v)
        | Value::TableRef(v)
        | Value::Password(v) => Some(ColumnValue::Text(v.clone())),
        _ => None,
    }
}

fn histogram_bounds(histogram: &Histogram) -> Vec<Value> {
    if histogram.buckets.is_empty() {
        return Vec::new();
    }
    let mut bounds = Vec::with_capacity(histogram.buckets.len() + 1);
    bounds.push(column_value_to_value(&histogram.buckets[0].min));
    for bucket in &histogram.buckets {
        bounds.push(column_value_to_value(&bucket.max));
    }
    bounds
}

fn histogram_from_bounds(bounds: &[Value], total_count: u64) -> Option<Histogram> {
    if bounds.len() < 2 {
        return None;
    }
    let bucket_count = bounds.len() - 1;
    let per_bucket = total_count / bucket_count as u64;
    let remainder = total_count % bucket_count as u64;
    let mut buckets = Vec::with_capacity(bucket_count);
    for idx in 0..bucket_count {
        let min = value_to_histogram_value(&bounds[idx])?;
        let max = value_to_histogram_value(&bounds[idx + 1])?;
        let count = per_bucket + u64::from((idx as u64) < remainder);
        buckets.push(Bucket { min, max, count });
    }
    Some(Histogram {
        buckets,
        total_count,
    })
}

fn mcv_arrays(mcv: &MostCommonValues) -> (Vec<Value>, Vec<Value>) {
    let values = mcv
        .values
        .iter()
        .map(|(value, _)| column_value_to_value(value))
        .collect();
    let freqs = mcv
        .values
        .iter()
        .map(|(_, freq)| Value::Float(*freq))
        .collect();
    (values, freqs)
}

fn mcv_from_arrays(values: &[Value], freqs: &[Value]) -> Option<MostCommonValues> {
    if values.is_empty() || values.len() != freqs.len() {
        return None;
    }
    let mut entries = Vec::with_capacity(values.len());
    for (value, freq) in values.iter().zip(freqs.iter()) {
        let column_value = value_to_histogram_value(value)?;
        let frequency = match freq {
            Value::Float(v) => *v,
            Value::Integer(v) => *v as f64,
            Value::UnsignedInteger(v) => *v as f64,
            _ => return None,
        };
        entries.push((column_value, frequency));
    }
    Some(MostCommonValues::new(entries))
}

fn column_value_to_value(value: &ColumnValue) -> Value {
    match value {
        ColumnValue::Int(v) => Value::Integer(*v),
        ColumnValue::Float(v) => Value::Float(*v),
        ColumnValue::Text(v) => Value::text(v.clone()),
    }
}

fn persisted_table_stats_match(store: &UnifiedStore, stats: &AnalyzedTableStats) -> bool {
    let Some(manager) = store.get_collection(STATS_COLLECTION) else {
        return false;
    };
    let expected_cols: HashMap<&str, &AnalyzedColumnStats> = stats
        .columns
        .iter()
        .map(|col| (col.name.as_str(), col))
        .collect();
    let mut table_rows = 0usize;
    let mut matched_cols = 0usize;
    let mut all_match = true;
    let read = manager.rows(crate::storage::Versions::All).each(|entity| {
        let Some(row) = entity.data.as_row() else {
            return true;
        };
        if text_field(row, "table") != Some(stats.table.as_str()) {
            return true;
        }
        match text_field(row, "kind") {
            Some("table") => {
                table_rows += 1;
                if table_rows > 1
                    || u64_field(row, "row_count") != Some(stats.row_count)
                    || u64_field(row, "avg_row_size") != Some(stats.avg_row_size)
                    || u64_field(row, "page_count") != Some(stats.page_count)
                {
                    all_match = false;
                    return false;
                }
            }
            Some("column") => {
                let Some(col_name) = text_field(row, "column") else {
                    all_match = false;
                    return false;
                };
                let Some(expected) = expected_cols.get(col_name) else {
                    all_match = false;
                    return false;
                };
                let expected_min = expected.min_value.clone().unwrap_or(Value::Null);
                let expected_max = expected.max_value.clone().unwrap_or(Value::Null);
                let expected_hist_total = expected
                    .histogram
                    .as_ref()
                    .map(|hist| hist.total_count)
                    .unwrap_or(0);
                if u64_field(row, "distinct_count") != Some(expected.distinct_count)
                    || u64_field(row, "null_count") != Some(expected.null_count)
                    || row.get_field("min_value") != Some(&expected_min)
                    || row.get_field("max_value") != Some(&expected_max)
                    || u64_field(row, "hist_total_count") != Some(expected_hist_total)
                {
                    all_match = false;
                    return false;
                }
                const PER_ARRAY_BYTE_BUDGET: usize = 256;
                let expected_hist_bounds = truncate_array_values_to_fit(
                    expected
                        .histogram
                        .as_ref()
                        .map(histogram_bounds)
                        .unwrap_or_default(),
                    PER_ARRAY_BYTE_BUDGET,
                );
                let (mcv_values, mcv_freqs) = expected
                    .mcv
                    .as_ref()
                    .map(mcv_arrays)
                    .unwrap_or_else(|| (Vec::new(), Vec::new()));
                let expected_mcv_values =
                    truncate_array_values_to_fit(mcv_values, PER_ARRAY_BYTE_BUDGET);
                let expected_mcv_freqs: Vec<Value> = if mcv_freqs.len() > expected_mcv_values.len()
                {
                    mcv_freqs
                        .into_iter()
                        .take(expected_mcv_values.len())
                        .collect()
                } else {
                    mcv_freqs
                };
                if row.get_field("hist_bounds") != Some(&Value::Array(expected_hist_bounds))
                    || row.get_field("mcv_values") != Some(&Value::Array(expected_mcv_values))
                    || row.get_field("mcv_freqs") != Some(&Value::Array(expected_mcv_freqs))
                {
                    all_match = false;
                    return false;
                }
                matched_cols += 1;
            }
            _ => {}
        }
        true
    });
    read.is_ok() && all_match && table_rows == 1 && matched_cols == expected_cols.len()
}

fn clear_existing_table_stats(store: &UnifiedStore, table: &str) {
    let Some(manager) = store.get_collection(STATS_COLLECTION) else {
        return;
    };
    let mut existing = Vec::new();
    let read = manager.rows(crate::storage::Versions::All).each(|entity| {
        if entity.data.as_row().is_some_and(|row| {
            text_field(row, "table") == Some(table) && text_field(row, "kind").is_some()
        }) {
            existing.push(entity.id);
        }
        true
    });
    if let Err(error) = read {
        tracing::warn!(%error, table, "stored table statistics cannot be read");
    }
    for id in existing {
        let _ = store.delete(STATS_COLLECTION, id);
    }
}

/// Conservative byte-size estimator for a `Value` — overcounts is
/// fine, undercount would defeat the purpose. Used by
/// `truncate_array_values_to_fit` to keep stats arrays within the
/// engine's per-value budget.
fn estimate_value_bytes(value: &Value) -> usize {
    match value {
        Value::Null | Value::Boolean(_) => 1,
        Value::Integer(_)
        | Value::UnsignedInteger(_)
        | Value::TimestampMs(_)
        | Value::Timestamp(_)
        | Value::Duration(_)
        | Value::Decimal(_) => 8,
        Value::Float(_) => 8,
        Value::Date(_) | Value::Time(_) => 4,
        Value::Text(s) => s.len() + 4,
        Value::Email(s)
        | Value::Url(s)
        | Value::AssetCode(s)
        | Value::NodeRef(s)
        | Value::EdgeRef(s) => s.len() + 4,
        Value::Blob(b) | Value::Json(b) => b.len() + 4,
        Value::Vector(v) => v.len() * 4 + 4,
        Value::Array(items) => 4 + items.iter().map(estimate_value_bytes).sum::<usize>(),
        // Pessimistic upper bound for the long tail of compact
        // variants (Uuid, Color, Money, Cidr, GeoPoint, …). Cheap
        // insurance — over-counting just truncates a touch sooner.
        _ => 32,
    }
}

/// Drop trailing entries until the array's estimated serialised size
/// fits inside `byte_budget`. Lossy by design — callers (planner stats
/// MCVs / histograms) prefer reduced fidelity over engine errors.
fn truncate_array_values_to_fit(mut values: Vec<Value>, byte_budget: usize) -> Vec<Value> {
    let mut total = 4usize; // outer Array overhead
    for (idx, v) in values.iter().enumerate() {
        total += estimate_value_bytes(v);
        if total > byte_budget {
            values.truncate(idx);
            return values;
        }
    }
    values
}

fn insert_stats_row(store: &UnifiedStore, fields: Vec<(String, Value)>) {
    let entity = UnifiedEntity::new(
        EntityId::new(0),
        EntityKind::TableRow {
            table: Arc::from(STATS_COLLECTION),
            row_id: 0,
        },
        EntityData::Row(RowData {
            columns: Vec::new(),
            named: Some(Box::new(fields.into_iter().collect())),
            schema: None,
        }),
    );
    let _ = store.insert_auto(STATS_COLLECTION, entity);
}

fn text_field<'a>(row: &'a RowData, field: &str) -> Option<&'a str> {
    row.get_field(field).and_then(|value| match value {
        Value::Text(v) => Some(v.as_ref()),
        _ => None,
    })
}

fn u64_field(row: &RowData, field: &str) -> Option<u64> {
    row.get_field(field).and_then(|value| match value {
        Value::UnsignedInteger(v) => Some(*v),
        Value::Integer(v) if *v >= 0 => Some(*v as u64),
        _ => None,
    })
}

fn array_field(row: &RowData, field: &str) -> Option<Vec<Value>> {
    row.get_field(field).and_then(|value| match value {
        Value::Array(values) => Some(values.clone()),
        _ => None,
    })
}

fn non_null_value(value: &Value) -> Option<Value> {
    if matches!(value, Value::Null) {
        None
    } else {
        Some(value.clone())
    }
}

fn value_debug_string(value: &Value) -> String {
    match value {
        Value::Text(v) => v.to_string(),
        Value::Email(v)
        | Value::Url(v)
        | Value::NodeRef(v)
        | Value::EdgeRef(v)
        | Value::TableRef(v)
        | Value::Password(v) => v.clone(),
        _ => format!("{value:?}"),
    }
}

fn approximate_value_size(value: &Value) -> usize {
    match value {
        Value::Null => 0,
        Value::Integer(_)
        | Value::UnsignedInteger(_)
        | Value::Float(_)
        | Value::Timestamp(_)
        | Value::Duration(_)
        | Value::Phone(_)
        | Value::Semver(_)
        | Value::Date(_)
        | Value::Time(_)
        | Value::Decimal(_)
        | Value::TimestampMs(_)
        | Value::Ipv4(_)
        | Value::Port(_)
        | Value::Latitude(_)
        | Value::Longitude(_)
        | Value::PageRef(_) => 8,
        Value::Boolean(_) | Value::EnumValue(_) => 1,
        Value::Text(v) => v.len(),
        Value::DecimalText(v) => v.len(),
        Value::Email(v)
        | Value::Url(v)
        | Value::NodeRef(v)
        | Value::EdgeRef(v)
        | Value::TableRef(v)
        | Value::Password(v) => v.len(),
        Value::Blob(v) | Value::Json(v) | Value::Secret(v) => v.len(),
        Value::MacAddr(_) => 6,
        Value::Uuid(_) | Value::Ipv6(_) => 16,
        Value::Vector(v) => v.len() * std::mem::size_of::<f32>(),
        Value::VectorRef(collection, _)
        | Value::RowRef(collection, _)
        | Value::DocRef(collection, _) => collection.len() + 8,
        Value::Color(_) => 3,
        Value::Cidr(_, _) => 5,
        Value::Array(values) => values.iter().map(approximate_value_size).sum(),
        Value::Subnet(_, _) => 8,
        Value::GeoPoint(_, _) => 8,
        Value::Country2(_) | Value::Lang2(_) => 2,
        Value::Country3(_) | Value::Currency(_) => 3,
        Value::Lang5(_) | Value::ColorAlpha(_) => 5,
        Value::AssetCode(code) => code.len(),
        Value::Money(money) => money.asset_code.len() + 9,
        Value::Temperature(_) => 10,
        Value::BigInt(_) => 8,
        Value::KeyRef(pair) => pair.0.len() + pair.1.len(),
        Value::IpAddr(_) => 16,
        Value::Cron(value) => value.as_str().len(),
    }
}

#[cfg(test)]
mod streaming_tests {
    use super::*;

    #[test]
    fn small_column_statistics_preserve_counts_and_bounds() {
        let rows = (0..10)
            .map(|id| {
                (
                    EntityId::new(id + 1),
                    vec![
                        ("id".to_string(), Value::Integer(id as i64)),
                        (
                            "optional".to_string(),
                            if id % 2 == 0 {
                                Value::Null
                            } else {
                                Value::Integer(1)
                            },
                        ),
                    ],
                )
            })
            .collect::<Vec<_>>();
        let stats = analyze_entity_fields("small_rows", &rows);
        assert_eq!(stats.row_count, 10);
        let ids = stats
            .columns
            .iter()
            .find(|column| column.name == "id")
            .expect("id stats");
        assert_eq!(ids.distinct_count, 10);
        assert_eq!(ids.min_value, Some(Value::Integer(0)));
        assert_eq!(ids.max_value, Some(Value::Integer(9)));
        let optional = stats
            .columns
            .iter()
            .find(|column| column.name == "optional")
            .expect("optional stats");
        assert_eq!(optional.null_count, 5);
        assert_eq!(optional.distinct_count, 1);
    }

    #[test]
    fn high_cardinality_uses_the_bounded_estimator() {
        let rows = (0..50_000)
            .map(|id| {
                (
                    EntityId::new(id + 1),
                    vec![("id".to_string(), Value::Integer(id as i64))],
                )
            })
            .collect::<Vec<_>>();
        let stats = analyze_entity_fields("distinct_rows", &rows);
        let estimate = stats.columns[0].distinct_count;
        assert!(
            (47_500..=52_500).contains(&estimate),
            "unexpected cardinality estimate {estimate}"
        );
    }

    #[test]
    fn wide_values_leave_bounds_unknown_and_samples_bounded() {
        let value = Value::text("x".repeat(8192));
        let rows = (0..1000)
            .map(|id| {
                (
                    EntityId::new(id + 1),
                    vec![("wide".to_string(), value.clone())],
                )
            })
            .collect::<Vec<_>>();
        let stats = analyze_entity_fields("wide_rows", &rows);
        let column = &stats.columns[0];
        assert!(column.min_value.is_none());
        assert!(column.max_value.is_none());
        assert_eq!(column.distinct_count, 1);
        assert!(
            column
                .histogram
                .as_ref()
                .expect("histogram has a bounded sample")
                .total_count
                <= 128
        );
    }
}
