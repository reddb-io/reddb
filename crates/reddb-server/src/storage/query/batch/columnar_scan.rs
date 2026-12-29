use std::sync::Arc;

use super::column_batch::{ColumnBatch, ColumnKind, ColumnVector, Field, Schema};
use super::operators::filter::{evaluate_selection_vector, Predicate};
use super::operators::top_k::{
    best_first_block_order, ChunkZoneMap, TopKHeap, TopKSpec, TopKStats,
};
use crate::storage::unified::column_block::{
    read_column_block_projected_typed, ColumnBlockError, ProjectedColumnData,
};
use reddb_types::types::DataType;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct LazyScanStats {
    pub blocks_scanned: usize,
    pub blocks_pruned_empty: usize,
    pub predicate_columns_decoded: usize,
    pub payload_columns_decoded: usize,
    pub payload_columns_skipped: usize,
    pub rows_scanned: usize,
    pub rows_surviving: usize,
}

impl LazyScanStats {
    #[inline]
    pub fn merge(&mut self, other: Self) {
        self.blocks_scanned += other.blocks_scanned;
        self.blocks_pruned_empty += other.blocks_pruned_empty;
        self.predicate_columns_decoded += other.predicate_columns_decoded;
        self.payload_columns_decoded += other.payload_columns_decoded;
        self.payload_columns_skipped += other.payload_columns_skipped;
        self.rows_scanned += other.rows_scanned;
        self.rows_surviving += other.rows_surviving;
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ColumnarScanError {
    Block(ColumnBlockError),
    MissingColumn(u32),
    UnsupportedLogicalType(u8),
    RaggedStream { column_id: u32, len: usize },
}

impl From<ColumnBlockError> for ColumnarScanError {
    fn from(e: ColumnBlockError) -> Self {
        ColumnarScanError::Block(e)
    }
}

fn kind_for_logical_type(tag: u8) -> Option<ColumnKind> {
    match DataType::from_byte(tag)? {
        DataType::Integer
        | DataType::UnsignedInteger
        | DataType::Timestamp
        | DataType::Duration => Some(ColumnKind::Int64),
        DataType::Float => Some(ColumnKind::Float64),
        DataType::Boolean => Some(ColumnKind::Bool),
        DataType::Text => Some(ColumnKind::Text),
        _ => None,
    }
}

fn numeric_vector(
    column_id: u32,
    kind: &ColumnKind,
    raw: &[u8],
) -> Result<ColumnVector, ColumnarScanError> {
    if !raw.len().is_multiple_of(8) {
        return Err(ColumnarScanError::RaggedStream {
            column_id,
            len: raw.len(),
        });
    }
    let n = raw.len() / 8;
    Ok(match kind {
        ColumnKind::Int64 => ColumnVector::Int64 {
            data: le_bytes_to_i64_vec(raw, n),
            validity: None,
        },
        ColumnKind::Float64 => ColumnVector::Float64 {
            data: le_bytes_to_f64_vec(raw, n),
            validity: None,
        },
        other => {
            return Err(ColumnarScanError::UnsupportedLogicalType(match other {
                ColumnKind::Bool => DataType::Boolean.to_byte(),
                ColumnKind::Text => DataType::Text.to_byte(),
                _ => unreachable!(),
            }))
        }
    })
}

fn le_bytes_to_i64_vec(raw: &[u8], n: usize) -> Vec<i64> {
    #[cfg(target_endian = "little")]
    {
        let mut v: Vec<i64> = Vec::with_capacity(n);
        unsafe {
            std::ptr::copy_nonoverlapping(raw.as_ptr(), v.as_mut_ptr() as *mut u8, n * 8);
            v.set_len(n);
        }
        v
    }
    #[cfg(not(target_endian = "little"))]
    raw.chunks_exact(8)
        .map(|b| i64::from_le_bytes(b.try_into().unwrap()))
        .collect()
}

fn le_bytes_to_f64_vec(raw: &[u8], n: usize) -> Vec<f64> {
    #[cfg(target_endian = "little")]
    {
        let mut v: Vec<f64> = Vec::with_capacity(n);
        unsafe {
            std::ptr::copy_nonoverlapping(raw.as_ptr(), v.as_mut_ptr() as *mut u8, n * 8);
            v.set_len(n);
        }
        v
    }
    #[cfg(not(target_endian = "little"))]
    raw.chunks_exact(8)
        .map(|b| f64::from_le_bytes(b.try_into().unwrap()))
        .collect()
}

fn u64_words_to_i64(v: Vec<u64>) -> Vec<i64> {
    let mut me = std::mem::ManuallyDrop::new(v);
    unsafe { Vec::from_raw_parts(me.as_mut_ptr() as *mut i64, me.len(), me.capacity()) }
}

fn u64_words_to_f64(v: Vec<u64>) -> Vec<f64> {
    let mut me = std::mem::ManuallyDrop::new(v);
    unsafe { Vec::from_raw_parts(me.as_mut_ptr() as *mut f64, me.len(), me.capacity()) }
}

fn vector_for(
    column_id: u32,
    kind: &ColumnKind,
    data: ProjectedColumnData,
) -> Result<ColumnVector, ColumnarScanError> {
    match data {
        ProjectedColumnData::Words(words) => Ok(match kind {
            ColumnKind::Int64 => ColumnVector::Int64 {
                data: u64_words_to_i64(words),
                validity: None,
            },
            ColumnKind::Float64 => ColumnVector::Float64 {
                data: u64_words_to_f64(words),
                validity: None,
            },
            other => {
                return Err(ColumnarScanError::UnsupportedLogicalType(match other {
                    ColumnKind::Bool => DataType::Boolean.to_byte(),
                    ColumnKind::Text => DataType::Text.to_byte(),
                    _ => unreachable!(),
                }))
            }
        }),
        ProjectedColumnData::Bytes(raw) => numeric_vector(column_id, kind, &raw),
    }
}

pub fn column_batch_from_block(
    bytes: &[u8],
    projection: &[u32],
) -> Result<ColumnBatch, ColumnarScanError> {
    let mut decoded = read_column_block_projected_typed(bytes, projection)?;

    let mut fields = Vec::with_capacity(projection.len());
    let mut columns = Vec::with_capacity(projection.len());

    for &id in projection {
        let pos = decoded
            .iter()
            .position(|c| c.column_id == id)
            .ok_or(ColumnarScanError::MissingColumn(id))?;
        let col = decoded.swap_remove(pos);
        let kind = kind_for_logical_type(col.logical_type)
            .ok_or(ColumnarScanError::UnsupportedLogicalType(col.logical_type))?;
        let vector = match kind {
            ColumnKind::Int64 | ColumnKind::Float64 => vector_for(id, &kind, col.data)?,
            ColumnKind::Bool | ColumnKind::Text => {
                return Err(ColumnarScanError::UnsupportedLogicalType(col.logical_type))
            }
        };
        fields.push(Field {
            name: format!("col_{id}"),
            kind,
            nullable: false,
        });
        columns.push(vector);
    }

    let schema = Arc::new(Schema::new(fields));
    Ok(ColumnBatch::new(schema, columns))
}

pub fn column_batch_from_block_lazy(
    bytes: &[u8],
    projection: &[u32],
    predicate: Option<&Predicate>,
) -> Result<(ColumnBatch, LazyScanStats), ColumnarScanError> {
    let frame = reddb_file::decode_column_block_frame(bytes).map_err(ColumnBlockError::from)?;
    let row_count = frame.row_count as usize;

    let mut fields = Vec::with_capacity(projection.len());
    for &id in projection {
        let dir = frame
            .columns
            .iter()
            .find(|c| c.column_id == id)
            .ok_or(ColumnarScanError::MissingColumn(id))?;
        let kind = kind_for_logical_type(dir.logical_type)
            .ok_or(ColumnarScanError::UnsupportedLogicalType(dir.logical_type))?;
        if matches!(kind, ColumnKind::Bool | ColumnKind::Text) {
            return Err(ColumnarScanError::UnsupportedLogicalType(dir.logical_type));
        }
        fields.push(Field {
            name: format!("col_{id}"),
            kind,
            nullable: false,
        });
    }
    let full_schema = Arc::new(Schema::new(fields));

    let Some(pred) = predicate else {
        let batch = column_batch_from_block(bytes, projection)?;
        let len = batch.len();
        return Ok((
            batch,
            LazyScanStats {
                blocks_scanned: 1,
                blocks_pruned_empty: 0,
                predicate_columns_decoded: 0,
                payload_columns_decoded: projection.len(),
                payload_columns_skipped: 0,
                rows_scanned: len,
                rows_surviving: len,
            },
        ));
    };

    if matches!(pred, Predicate::All) {
        let batch = column_batch_from_block(bytes, projection)?;
        let len = batch.len();
        return Ok((
            batch,
            LazyScanStats {
                blocks_scanned: 1,
                blocks_pruned_empty: 0,
                predicate_columns_decoded: 0,
                payload_columns_decoded: projection.len(),
                payload_columns_skipped: 0,
                rows_scanned: len,
                rows_surviving: len,
            },
        ));
    }

    let pred_pos: Vec<usize> = pred
        .referenced_columns()
        .into_iter()
        .filter(|&idx| idx < projection.len())
        .collect();

    if pred_pos.len() != pred.referenced_columns().len() || pred_pos.len() == projection.len() {
        let full = column_batch_from_block(bytes, projection)?;
        let sel = evaluate_selection_vector(&full, 0..full.len(), pred);
        let surviving = sel.len();
        let out = if surviving == full.len() {
            full
        } else if surviving == 0 {
            ColumnBatch::empty(full_schema)
        } else {
            full.take(&sel.to_usize_indices())
        };
        return Ok((
            out,
            LazyScanStats {
                blocks_scanned: 1,
                blocks_pruned_empty: usize::from(surviving == 0),
                predicate_columns_decoded: projection.len(),
                payload_columns_decoded: 0,
                payload_columns_skipped: 0,
                rows_scanned: row_count,
                rows_surviving: surviving,
            },
        ));
    }

    let mut pred_col_ids: Vec<u32> = Vec::with_capacity(pred_pos.len());
    let mut mapping: Vec<Option<usize>> = vec![None; projection.len()];
    for &pos in &pred_pos {
        let cid = projection[pos];
        let sub_idx = if let Some(existing) = pred_col_ids.iter().position(|&id| id == cid) {
            existing
        } else {
            let next = pred_col_ids.len();
            pred_col_ids.push(cid);
            next
        };
        mapping[pos] = Some(sub_idx);
    }

    let pred_batch = column_batch_from_block(bytes, &pred_col_ids)?;
    let remapped_pred = pred
        .remap_columns(&mapping)
        .expect("all predicate columns mapped");

    let sel = evaluate_selection_vector(&pred_batch, 0..pred_batch.len(), &remapped_pred);
    let payload_positions: Vec<usize> = (0..projection.len())
        .filter(|pos| mapping[*pos].is_none())
        .collect();

    if sel.is_empty() {
        return Ok((
            ColumnBatch::empty(full_schema),
            LazyScanStats {
                blocks_scanned: 1,
                blocks_pruned_empty: 1,
                predicate_columns_decoded: pred_col_ids.len(),
                payload_columns_decoded: 0,
                payload_columns_skipped: payload_positions.len(),
                rows_scanned: row_count,
                rows_surviving: 0,
            },
        ));
    }

    let mut payload_col_ids: Vec<u32> = Vec::with_capacity(payload_positions.len());
    let mut payload_map: Vec<Option<usize>> = vec![None; projection.len()];
    for &pos in &payload_positions {
        let cid = projection[pos];
        let sub_idx = if let Some(existing) = payload_col_ids.iter().position(|&id| id == cid) {
            existing
        } else {
            let next = payload_col_ids.len();
            payload_col_ids.push(cid);
            next
        };
        payload_map[pos] = Some(sub_idx);
    }

    let payload_batch = column_batch_from_block(bytes, &payload_col_ids)?;
    let all_survive = sel.len() == pred_batch.len();
    let keep_indices = if all_survive {
        Vec::new()
    } else {
        sel.to_usize_indices()
    };

    let mut out_columns = Vec::with_capacity(projection.len());
    for pos in 0..projection.len() {
        let src_vec = if let Some(sub_idx) = mapping[pos] {
            &pred_batch.columns[sub_idx]
        } else {
            let sub_idx = payload_map[pos].expect("payload column mapped");
            &payload_batch.columns[sub_idx]
        };
        if all_survive {
            out_columns.push(src_vec.clone());
        } else {
            out_columns.push(src_vec.take_indices(&keep_indices));
        }
    }

    Ok((
        ColumnBatch::new(full_schema, out_columns),
        LazyScanStats {
            blocks_scanned: 1,
            blocks_pruned_empty: 0,
            predicate_columns_decoded: pred_col_ids.len(),
            payload_columns_decoded: payload_col_ids.len(),
            payload_columns_skipped: 0,
            rows_scanned: row_count,
            rows_surviving: sel.len(),
        },
    ))
}

fn rdcc_block_zone_map(
    bytes: &[u8],
    column_id: u32,
) -> Result<Option<ChunkZoneMap>, ColumnarScanError> {
    let frame = reddb_file::decode_column_block_frame(bytes).map_err(ColumnBlockError::from)?;
    let Some(col) = frame.columns.iter().find(|c| c.column_id == column_id) else {
        return Err(ColumnarScanError::MissingColumn(column_id));
    };
    let Some(gi_bytes) = col.granule_index.filter(|b| !b.is_empty()) else {
        return Ok(None);
    };
    let gi = reddb_file::decode_column_block_granule_index_blob(gi_bytes)
        .map_err(ColumnBlockError::from)?;
    Ok(ChunkZoneMap::from_rdcc_granule_index(
        col.logical_type,
        frame.row_count as usize,
        &gi,
    ))
}

pub fn columnar_top_k_blocks(
    blocks: &[&[u8]],
    projection: &[u32],
    predicate: Option<&Predicate>,
    spec: &TopKSpec,
) -> Result<(ColumnBatch, TopKStats, LazyScanStats), ColumnarScanError> {
    if blocks.is_empty() || spec.limit == 0 || spec.order_by.is_empty() {
        return Ok((
            ColumnBatch::empty(Arc::new(Schema::new(Vec::new()))),
            TopKStats::default(),
            LazyScanStats::default(),
        ));
    }

    let lead_key = spec.order_by[0];
    let lead_col_id = *projection
        .get(lead_key.column)
        .ok_or(ColumnarScanError::MissingColumn(lead_key.column as u32))?;

    let first_frame =
        reddb_file::decode_column_block_frame(blocks[0]).map_err(ColumnBlockError::from)?;
    let mut fields = Vec::with_capacity(projection.len());
    for &id in projection {
        let dir = first_frame
            .columns
            .iter()
            .find(|c| c.column_id == id)
            .ok_or(ColumnarScanError::MissingColumn(id))?;
        let kind = kind_for_logical_type(dir.logical_type)
            .ok_or(ColumnarScanError::UnsupportedLogicalType(dir.logical_type))?;
        if matches!(kind, ColumnKind::Bool | ColumnKind::Text) {
            return Err(ColumnarScanError::UnsupportedLogicalType(dir.logical_type));
        }
        fields.push(Field {
            name: format!("col_{id}"),
            kind,
            nullable: false,
        });
    }
    let schema = Arc::new(Schema::new(fields));

    let mut zones: Vec<Option<ChunkZoneMap>> = Vec::with_capacity(blocks.len());
    for &bytes in blocks {
        zones.push(rdcc_block_zone_map(bytes, lead_col_id)?);
    }

    let order = best_first_block_order(&zones, &lead_key);
    let mut heap = TopKHeap::new(spec);
    let mut lazy_stats = LazyScanStats::default();

    for block_idx in order {
        if let Some(zone) = &zones[block_idx] {
            if heap.can_occlude(zone) {
                heap.record_occluded();
                continue;
            }
        }
        let (batch, block_lazy) =
            column_batch_from_block_lazy(blocks[block_idx], projection, predicate)?;
        lazy_stats.merge(block_lazy);
        heap.push_chunk(&batch, block_idx, 0..batch.len(), None);
    }

    let (result_batch, top_k_stats) = heap.finish(schema);
    Ok((result_batch, top_k_stats, lazy_stats))
}

pub fn morsel_scan_and_aggregate_blocks(
    blocks: &[&[u8]],
    projection: &[u32],
    group_columns: &[usize],
    specs: &[super::operators::aggregate::AggregateSpec],
    predicate: Option<&super::operators::filter::Predicate>,
    plan: crate::utils::hardware_envelope::MorselExecutionPlan,
) -> Result<
    (
        Vec<super::operators::aggregate::AggregateRow>,
        super::parallel::MorselAggregateStats,
    ),
    ColumnarScanError,
> {
    use indexmap::IndexMap;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::operators::aggregate::{
        aggregate_morsel_into, finalize_group_map, GroupKeyPart, PartialAggregateState,
    };
    use super::parallel::{
        merge_partial_group_maps, morsel_parallel_aggregate, MorselAggregateStats,
    };

    if blocks.is_empty() {
        return Ok((
            Vec::new(),
            MorselAggregateStats {
                total_rows: 0,
                morsels_processed: 0,
                workers_used: 1,
                fell_back_single_threaded: true,
            },
        ));
    }

    if blocks.len() == 1 {
        let (batch, lazy) = column_batch_from_block_lazy(blocks[0], projection, predicate)?;
        let (rows, mut stats) = morsel_parallel_aggregate(
            std::slice::from_ref(&batch),
            group_columns,
            specs,
            None,
            None,
            plan,
        );
        stats.total_rows = lazy.rows_scanned;
        return Ok((rows, stats));
    }

    if cfg!(target_family = "wasm") || plan.workers <= 1 {
        let mut local: IndexMap<Vec<GroupKeyPart>, Vec<PartialAggregateState>> = IndexMap::new();
        let mut total_rows = 0usize;
        for &bytes in blocks {
            let (batch, lazy) = column_batch_from_block_lazy(bytes, projection, predicate)?;
            total_rows += lazy.rows_scanned;
            if !batch.is_empty() {
                aggregate_morsel_into(
                    &batch,
                    0..batch.len(),
                    None,
                    group_columns,
                    specs,
                    &mut local,
                );
            }
        }
        return Ok((
            finalize_group_map(local, specs),
            MorselAggregateStats {
                total_rows,
                morsels_processed: blocks.len(),
                workers_used: 1,
                fell_back_single_threaded: true,
            },
        ));
    }

    #[cfg(not(target_family = "wasm"))]
    {
        let active_workers = plan.workers.min(blocks.len()).max(1);
        let cursor = AtomicUsize::new(0);
        let total_rows = AtomicUsize::new(0);
        let worker_results: Vec<
            Result<IndexMap<Vec<GroupKeyPart>, Vec<PartialAggregateState>>, ColumnarScanError>,
        > = std::thread::scope(|scope| {
            let mut handles = Vec::with_capacity(active_workers);
            for _ in 0..active_workers {
                let cursor_ref = &cursor;
                let total_rows_ref = &total_rows;
                handles.push(scope.spawn(move || {
                    let mut local: IndexMap<Vec<GroupKeyPart>, Vec<PartialAggregateState>> =
                        IndexMap::new();
                    loop {
                        let idx = cursor_ref.fetch_add(1, Ordering::Relaxed);
                        if idx >= blocks.len() {
                            break;
                        }
                        let (batch, lazy) =
                            column_batch_from_block_lazy(blocks[idx], projection, predicate)?;
                        total_rows_ref.fetch_add(lazy.rows_scanned, Ordering::Relaxed);
                        if !batch.is_empty() {
                            aggregate_morsel_into(
                                &batch,
                                0..batch.len(),
                                None,
                                group_columns,
                                specs,
                                &mut local,
                            );
                        }
                    }
                    Ok(local)
                }));
            }
            handles
                .into_iter()
                .map(|h| h.join().expect("columnar block morsel worker panicked"))
                .collect()
        });

        let mut partials = Vec::with_capacity(worker_results.len());
        for res in worker_results {
            partials.push(res?);
        }
        let merged = merge_partial_group_maps(partials);
        Ok((
            finalize_group_map(merged, specs),
            MorselAggregateStats {
                total_rows: total_rows.load(Ordering::Relaxed),
                morsels_processed: blocks.len(),
                workers_used: active_workers,
                fell_back_single_threaded: false,
            },
        ))
    }

    #[cfg(target_family = "wasm")]
    {
        unreachable!("wasm branch returns above")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::timeseries::chunk::{
        points_from_column_block, TimeSeriesChunk, COLUMNAR_TS_COLUMN_ID, COLUMNAR_VALUE_COLUMN_ID,
    };

    fn sealed_columnar_chunk(n: usize) -> Vec<u8> {
        let mut chunk = TimeSeriesChunk::with_max_points("cpu.idle", Default::default(), n.max(1));
        for i in 0..n {
            assert!(chunk.append(
                1_700_000_000_000 + i as u64 * 1_000_000,
                95.0 + (i % 7) as f64 * 0.25
            ));
        }
        chunk.seal_columnar(7, 1).expect("seal columnar chunk")
    }

    #[test]
    fn scan_produces_results_through_the_column_batch_path() {
        let block = sealed_columnar_chunk(300);
        let batch =
            column_batch_from_block(&block, &[COLUMNAR_TS_COLUMN_ID, COLUMNAR_VALUE_COLUMN_ID])
                .expect("decode into ColumnBatch");
        assert_eq!(batch.len(), 300);
        assert_eq!(batch.schema.len(), 2);
        assert!(matches!(batch.columns[0], ColumnVector::Int64 { .. }));
        assert!(matches!(batch.columns[1], ColumnVector::Float64 { .. }));
    }

    #[test]
    fn batch_path_is_value_for_value_identical_to_the_row_path() {
        let block = sealed_columnar_chunk(257);
        let row_points = points_from_column_block(&block).expect("row path");
        let batch =
            column_batch_from_block(&block, &[COLUMNAR_TS_COLUMN_ID, COLUMNAR_VALUE_COLUMN_ID])
                .expect("batch path");

        assert_eq!(batch.len(), row_points.len());
        for (i, p) in row_points.iter().enumerate() {
            let ts = match &batch.columns[0] {
                ColumnVector::Int64 { data, .. } => data[i] as u64,
                _ => unreachable!(),
            };
            let val = match &batch.columns[1] {
                ColumnVector::Float64 { data, .. } => data[i],
                _ => unreachable!(),
            };
            assert_eq!(ts, p.timestamp_ns, "timestamp parity at row {i}");
            assert_eq!(val, p.value, "value parity at row {i}");
        }
    }

    #[test]
    fn projection_decodes_only_referenced_columns() {
        let block = sealed_columnar_chunk(128);
        let ts_only =
            column_batch_from_block(&block, &[COLUMNAR_TS_COLUMN_ID]).expect("ts-only projection");
        assert_eq!(ts_only.schema.len(), 1);
        assert_eq!(ts_only.columns.len(), 1);
        assert_eq!(ts_only.schema.index_of("col_0"), Some(0));
        assert_eq!(ts_only.schema.index_of("col_1"), None);

        let val_only = column_batch_from_block(&block, &[COLUMNAR_VALUE_COLUMN_ID])
            .expect("value-only projection");
        assert_eq!(val_only.schema.len(), 1);
        assert!(matches!(val_only.columns[0], ColumnVector::Float64 { .. }));
    }

    #[test]
    fn missing_column_is_an_error() {
        let block = sealed_columnar_chunk(16);
        assert_eq!(
            column_batch_from_block(&block, &[42]).unwrap_err(),
            ColumnarScanError::MissingColumn(42)
        );
    }

    #[test]
    fn measured_row_vs_batch_decode_comparison() {
        use std::time::Instant;

        let n = 50_000;
        let block = sealed_columnar_chunk(n);
        let projection = [COLUMNAR_TS_COLUMN_ID, COLUMNAR_VALUE_COLUMN_ID];

        let _ = points_from_column_block(&block).unwrap();
        let _ = column_batch_from_block(&block, &projection).unwrap();

        let reps = 20;
        let t_row = Instant::now();
        let mut row_rows = 0usize;
        for _ in 0..reps {
            row_rows = points_from_column_block(&block).unwrap().len();
        }
        let row_elapsed = t_row.elapsed();

        let t_batch = Instant::now();
        let mut batch_rows = 0usize;
        for _ in 0..reps {
            batch_rows = column_batch_from_block(&block, &projection).unwrap().len();
        }
        let batch_elapsed = t_batch.elapsed();

        assert_eq!(row_rows, n);
        assert_eq!(batch_rows, n);

        let row_ns = row_elapsed.as_nanos() as f64 / reps as f64;
        let batch_ns = batch_elapsed.as_nanos() as f64 / reps as f64;
        eprintln!(
            "[#856 Phase 2 gate] columnar decode of {n} rows ({reps} reps): \
             row-path {row_ns:.0} ns/scan, batch-path {batch_ns:.0} ns/scan, \
             ratio {:.2}x (batch/row)",
            batch_ns / row_ns
        );
    }

    #[test]
    fn morsel_scan_and_aggregate_blocks_matches_single_threaded() {
        use super::super::operators::aggregate::{AggregateOp, AggregateSpec};
        use super::super::operators::filter::{Literal, Predicate};
        use crate::utils::hardware_envelope::MorselExecutionPlan;

        let owned_blocks: Vec<Vec<u8>> = (0..8).map(|_| sealed_columnar_chunk(2_048)).collect();
        let block_refs: Vec<&[u8]> = owned_blocks.iter().map(Vec::as_slice).collect();
        let projection = [COLUMNAR_TS_COLUMN_ID, COLUMNAR_VALUE_COLUMN_ID];
        let specs = [
            AggregateSpec {
                column: 0,
                op: AggregateOp::Count,
            },
            AggregateSpec {
                column: 1,
                op: AggregateOp::Sum,
            },
            AggregateSpec {
                column: 1,
                op: AggregateOp::Avg,
            },
            AggregateSpec {
                column: 1,
                op: AggregateOp::Min,
            },
            AggregateSpec {
                column: 1,
                op: AggregateOp::Max,
            },
        ];
        let pred = Predicate::GtEq {
            column: 1,
            value: Literal::Float64(95.5),
        };

        let (seq_rows, seq_stats) = morsel_scan_and_aggregate_blocks(
            &block_refs,
            &projection,
            &[1],
            &specs,
            Some(&pred),
            MorselExecutionPlan::single_threaded(),
        )
        .expect("single-threaded block scan ok");
        assert!(seq_stats.fell_back_single_threaded);
        assert_eq!(seq_stats.total_rows, 8 * 2_048);

        let (par_rows, par_stats) = morsel_scan_and_aggregate_blocks(
            &block_refs,
            &projection,
            &[1],
            &specs,
            Some(&pred),
            MorselExecutionPlan::new(4, 2_048, 8_192),
        )
        .expect("parallel block scan ok");
        assert!(!par_stats.fell_back_single_threaded);
        assert_eq!(par_stats.workers_used, 4);
        assert_eq!(par_stats.total_rows, seq_stats.total_rows);
        assert_eq!(seq_rows.len(), par_rows.len());
        for (s, p) in seq_rows.iter().zip(par_rows.iter()) {
            assert_eq!(s.key, p.key);
            for (sr, pr) in s.results.iter().zip(p.results.iter()) {
                assert_eq!(sr.count, pr.count);
                assert_eq!(sr.value.to_bits(), pr.value.to_bits());
            }
        }
    }

    #[test]
    fn lazy_decoding_skips_payload_columns_on_empty_blocks_and_matches_eager() {
        use super::super::operators::filter::{batch_filter, Literal};

        let block = sealed_columnar_chunk(1_024);
        let projection = [COLUMNAR_TS_COLUMN_ID, COLUMNAR_VALUE_COLUMN_ID];

        let empty_pred = Predicate::Lt {
            column: 0,
            value: Literal::Int64(1_000),
        };
        let (empty_batch, empty_stats) =
            column_batch_from_block_lazy(&block, &projection, Some(&empty_pred))
                .expect("lazy scan empty");
        assert!(empty_batch.is_empty());
        assert_eq!(empty_batch.schema.len(), 2);
        assert_eq!(empty_stats.blocks_pruned_empty, 1);
        assert_eq!(empty_stats.predicate_columns_decoded, 1);
        assert_eq!(empty_stats.payload_columns_decoded, 0);
        assert_eq!(empty_stats.payload_columns_skipped, 1);
        assert_eq!(empty_stats.rows_scanned, 1_024);
        assert_eq!(empty_stats.rows_surviving, 0);

        let selective_pred = Predicate::GtEq {
            column: 1,
            value: Literal::Float64(96.25),
        };
        let (lazy_batch, lazy_stats) =
            column_batch_from_block_lazy(&block, &projection, Some(&selective_pred))
                .expect("lazy scan selective");
        let eager_full = column_batch_from_block(&block, &projection).expect("eager decode");
        let eager_filtered = batch_filter(&eager_full, &selective_pred);
        assert_eq!(lazy_batch.len(), eager_filtered.len());
        assert_eq!(lazy_stats.rows_surviving, eager_filtered.len());
        assert_eq!(lazy_stats.predicate_columns_decoded, 1);
        assert_eq!(lazy_stats.payload_columns_decoded, 1);
        for row in 0..lazy_batch.len() {
            assert_eq!(lazy_batch.value(row, 0), eager_filtered.value(row, 0));
            assert_eq!(lazy_batch.value(row, 1), eager_filtered.value(row, 1));
        }
    }

    #[test]
    fn columnar_top_k_blocks_occludes_dominated_rdcc_blocks_without_decoding() {
        use super::super::operators::top_k::{batch_top_k_with_zones, SortKeySpec};

        let band_order: [u64; 10] = [5, 8, 1, 9, 0, 7, 3, 6, 2, 4];
        let mut owned_blocks = Vec::new();
        for &band in &band_order {
            let mut chunk = TimeSeriesChunk::with_max_points("cpu", Default::default(), 2_048);
            for i in 0..2_048u64 {
                let ts = 1_700_000_000_000 + (band * 10_000 + i) * 1_000;
                assert!(chunk.append(ts, (band as f64) * 10.0 + (i % 7) as f64));
            }
            owned_blocks.push(chunk.seal_columnar(band, 1).expect("seal block"));
        }
        let block_refs: Vec<&[u8]> = owned_blocks.iter().map(Vec::as_slice).collect();
        let projection = [COLUMNAR_TS_COLUMN_ID, COLUMNAR_VALUE_COLUMN_ID];

        let spec = TopKSpec::new(vec![SortKeySpec::desc(0)], 15);
        let (actual, topk_stats, lazy_stats) =
            columnar_top_k_blocks(&block_refs, &projection, None, &spec)
                .expect("columnar top-k ok");
        assert_eq!(topk_stats.chunks_total, 10);
        assert_eq!(
            topk_stats.chunks_occluded, 9,
            "9 of 10 RDCC blocks must be occluded via GranuleIndex without decompressing!"
        );
        assert_eq!(topk_stats.chunks_scanned, 1);
        assert_eq!(lazy_stats.blocks_scanned, 1);
        assert_eq!(actual.len(), 15);

        let eager_batches: Vec<ColumnBatch> = block_refs
            .iter()
            .map(|b| column_batch_from_block(b, &projection).unwrap())
            .collect();
        let (expected, _) = batch_top_k_with_zones(&eager_batches, None, None, &spec);
        assert_eq!(actual.len(), expected.len());
        for row in 0..expected.len() {
            assert_eq!(actual.value(row, 0), expected.value(row, 0));
            assert_eq!(actual.value(row, 1), expected.value(row, 1));
        }
    }
}
