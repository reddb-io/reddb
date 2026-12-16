//! Derived scalar time-series blocks. Labels occur once per block and sample
//! values use the native RDCC timestamp and float codecs.

use std::collections::BTreeMap;
use std::sync::Arc;

use reddb_types::encoding::base64::Base64;
use serde::{Deserialize, Serialize};

use super::chunk::{points_from_column_block, TimeSeriesChunk};
use crate::storage::unified::column_block::ColumnBlockError;
use crate::storage::{EntityData, TimeSeriesData, UnifiedEntity};

use super::DEFAULT_TIMESERIES_CHUNK_INTERVAL_NS;

pub(crate) const MAX_SEALED_SAMPLES: usize = 4096;
pub(crate) const MAX_SEALED_ARCHIVE_BYTES: usize = 256 * 1024;
const MAX_BLOCK_SAMPLES: usize = 512;
const SEALED_SERIES_VERSION: u8 = 1;

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
struct SeriesIdentity {
    metric: String,
    series_id: Option<u64>,
    tags: BTreeMap<String, String>,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct SealedSample {
    series: Arc<SeriesIdentity>,
    pub timestamp_ns: u64,
    value_bits: u64,
    pub entity_id: u64,
    pub xmin: u64,
}

impl SealedSample {
    pub fn from_entity(entity: &UnifiedEntity) -> Option<Self> {
        let point = projectable_point(entity)?;
        Some(Self::from_point(point, entity.id.raw(), entity.xmin))
    }

    pub fn matches_entity(&self, entity: &UnifiedEntity) -> bool {
        let Some(point) = projectable_point(entity) else {
            return false;
        };
        self.entity_id == entity.id.raw()
            && self.xmin == entity.xmin
            && self.timestamp_ns == point.timestamp_ns
            && self.value_bits == point.value.to_bits()
            && self.series.metric == point.metric
            && self.series.series_id == point.series_id
            && self.series.tags.len() == point.tags.len()
            && self
                .series
                .tags
                .iter()
                .all(|(key, value)| point.tags.get(key) == Some(value))
    }

    fn from_point(point: &TimeSeriesData, entity_id: u64, xmin: u64) -> Self {
        Self {
            series: Arc::new(SeriesIdentity {
                metric: point.metric.clone(),
                series_id: point.series_id,
                tags: point.tags.clone().into_iter().collect(),
            }),
            timestamp_ns: point.timestamp_ns,
            value_bits: point.value.to_bits(),
            entity_id,
            xmin,
        }
    }

    pub fn to_point(&self) -> TimeSeriesData {
        TimeSeriesData {
            metric: self.series.metric.clone(),
            series_id: self.series.series_id,
            tags: self.series.tags.clone().into_iter().collect(),
            timestamp_ns: self.timestamp_ns,
            value: f64::from_bits(self.value_bits),
            fields: Default::default(),
        }
    }
}

fn projectable_point(entity: &UnifiedEntity) -> Option<&TimeSeriesData> {
    let EntityData::TimeSeries(point) = &entity.data else {
        return None;
    };
    (entity.xmax == 0 && entity.branch_version().is_none() && point.fields.is_empty())
        .then_some(point)
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct SeriesBlock {
    series: SeriesIdentity,
    /// Physical entity id and MVCC creator, in timestamp order alongside RDCC.
    rows: Vec<(u64, u64)>,
    column_block: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct SealedSeriesArchive {
    version: u8,
    pub collection: String,
    pub sample_count: usize,
    blocks: Vec<SeriesBlock>,
}

impl SealedSeriesArchive {
    pub fn seal(collection: &str, samples: &[SealedSample]) -> Result<Self, ColumnBlockError> {
        assert!(samples.len() <= MAX_SEALED_SAMPLES);
        let mut series = BTreeMap::<(u64, &SeriesIdentity), Vec<&SealedSample>>::new();
        for sample in samples {
            let partition = sample.timestamp_ns / DEFAULT_TIMESERIES_CHUNK_INTERVAL_NS;
            series
                .entry((partition, &sample.series))
                .or_default()
                .push(sample);
        }
        let mut blocks = Vec::new();
        for ((_, identity), mut points) in series {
            points.sort_by_key(|sample| (sample.timestamp_ns, sample.entity_id));
            for points in points.chunks(MAX_BLOCK_SAMPLES) {
                let mut chunk = TimeSeriesChunk::with_max_points(
                    &identity.metric,
                    Default::default(),
                    points.len(),
                );
                for sample in points {
                    assert!(chunk.append(sample.timestamp_ns, f64::from_bits(sample.value_bits)));
                }
                blocks.push(SeriesBlock {
                    series: identity.clone(),
                    rows: points
                        .iter()
                        .map(|sample| (sample.entity_id, sample.xmin))
                        .collect(),
                    column_block: Base64::Standard
                        .encode(chunk.seal_columnar(blocks.len() as u64, 0)?),
                });
            }
        }
        Ok(Self {
            version: SEALED_SERIES_VERSION,
            collection: collection.to_owned(),
            sample_count: samples.len(),
            blocks,
        })
    }

    pub fn block_count(&self) -> usize {
        self.blocks.len()
    }

    pub fn decode(&self) -> Option<Vec<SealedSample>> {
        let mut samples = Vec::with_capacity(self.sample_count);
        for block in &self.blocks {
            let bytes = Base64::Standard.decode(&block.column_block)?;
            let points = points_from_column_block(&bytes).ok()?;
            if points.len() != block.rows.len() || points.len() > MAX_BLOCK_SAMPLES {
                return None;
            }
            let series = Arc::new(block.series.clone());
            samples.extend(points.into_iter().zip(&block.rows).map(
                |(point, &(entity_id, xmin))| SealedSample {
                    series: Arc::clone(&series),
                    timestamp_ns: point.timestamp_ns,
                    value_bits: point.value.to_bits(),
                    entity_id,
                    xmin,
                },
            ));
        }
        if samples.len() != self.sample_count {
            return None;
        }
        samples.sort_unstable_by_key(|sample| sample.entity_id);
        (!samples
            .windows(2)
            .any(|pair| pair[0].entity_id == pair[1].entity_id))
        .then_some(samples)
    }

    pub fn to_json(&self) -> String {
        ::serde_json::to_string(self).expect("sealed archive contains only serializable values")
    }

    pub fn from_json(json: &str) -> Option<Self> {
        if json.len() > MAX_SEALED_ARCHIVE_BYTES {
            return None;
        }
        let archive: Self = ::serde_json::from_str(json).ok()?;
        (archive.version == SEALED_SERIES_VERSION
            && archive.sample_count <= MAX_SEALED_SAMPLES
            && archive
                .blocks
                .iter()
                .map(|block| block.rows.len())
                .sum::<usize>()
                == archive.sample_count)
            .then_some(archive)
    }
}
