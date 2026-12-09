//! Scalar TurboQuant index composition.
//!
//! Owns the blocked-by-32 [`BlockedCodeStorage`] plus compact per-vector
//! identity metadata (entity ids, dimensions, and 64-bit value fingerprints —
//! no duplicate uncompressed FP32 vector copy in RAM). Search routes through
//! [`Codec::score_many`], which dispatches to the scalar
//! [`super::scoring::PerBlockScorer`] today and will admit SIMD kernels in
//! later slices without further changes here.

use super::codec::{Codec, EncodedVector};
use super::storage::{BlockedCodeStorage, BLOCK_LANES};
use crate::storage::engine::distance::DistanceMetric;
use crate::storage::EntityId;
use std::cmp::Ordering;
use std::collections::HashMap;

#[derive(Debug, Clone)]
pub struct TurboSearchResult {
    pub entity_id: EntityId,
    pub score: f32,
}

#[derive(Debug)]
pub struct TurboQuantIndex {
    codec: Codec,
    storage: BlockedCodeStorage,
    ids: Vec<EntityId>,
    positions: HashMap<EntityId, usize>,
    handles: Vec<EncodedVector>,
    fingerprints: Vec<u64>,
    dims: Vec<u32>,
}

fn fingerprint_vector(vector: &[f32]) -> u64 {
    let mut hasher = blake3::Hasher::new();
    hasher.update(&(vector.len() as u64).to_le_bytes());
    let mut chunk = [0u8; 256];
    for floats in vector.chunks(64) {
        for (idx, value) in floats.iter().enumerate() {
            chunk[idx * 4..(idx + 1) * 4].copy_from_slice(&value.to_bits().to_le_bytes());
        }
        hasher.update(&chunk[..floats.len() * 4]);
    }
    let digest = hasher.finalize();
    let bytes = digest.as_bytes();
    u64::from_le_bytes([
        bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
    ])
}

impl TurboQuantIndex {
    pub fn new(dim: usize, seed: u64) -> Self {
        let codec = Codec::new(dim, seed);
        let storage = BlockedCodeStorage::new(codec.n_byte_groups());
        Self {
            codec,
            storage,
            ids: Vec::new(),
            positions: HashMap::new(),
            handles: Vec::new(),
            fingerprints: Vec::new(),
            dims: Vec::new(),
        }
    }

    pub fn insert(&mut self, entity_id: EntityId, vector: Vec<f32>) {
        self.insert_slice(entity_id, &vector);
    }

    pub fn insert_slice(&mut self, entity_id: EntityId, vector: &[f32]) {
        let fingerprint = fingerprint_vector(vector);
        let dim = u32::try_from(vector.len()).unwrap_or(u32::MAX);
        if let Some(&pos) = self.positions.get(&entity_id) {
            // Reconciliation commonly sees the same vector in the snapshot,
            // entity store and WAL. Only re-encode if its value has changed.
            if self.fingerprints[pos] != fingerprint || self.dims[pos] != dim {
                self.handles[pos] = self.codec.encode_into(&mut self.storage, vector);
                self.fingerprints[pos] = fingerprint;
                self.dims[pos] = dim;
            }
            return;
        }
        let handle = self.codec.encode_into(&mut self.storage, vector);
        self.positions.insert(entity_id, self.ids.len());
        self.ids.push(entity_id);
        self.handles.push(handle);
        self.fingerprints.push(fingerprint);
        self.dims.push(dim);
    }

    pub fn search(
        &self,
        query: &[f32],
        k: usize,
        metric: DistanceMetric,
    ) -> Vec<TurboSearchResult> {
        match self.search_checked(query, k, metric, |_| Ok::<(), std::convert::Infallible>(())) {
            Ok(results) => results,
            Err(never) => match never {},
        }
    }

    pub(crate) fn search_checked<E>(
        &self,
        query: &[f32],
        k: usize,
        metric: DistanceMetric,
        mut check: impl FnMut(u64) -> Result<(), E>,
    ) -> Result<Vec<TurboSearchResult>, E> {
        if query.len() != self.codec.dim() {
            return Ok(Vec::new());
        }

        let scores = self
            .codec
            .score_many_checked(query, &self.storage, metric, &mut check)?;
        let query_dim = u32::try_from(query.len()).unwrap_or(u32::MAX);
        let mut results = self
            .ids
            .iter()
            .zip(&self.handles)
            .zip(&self.dims)
            .filter(|((_, _), &dim)| dim == query_dim)
            .map(|((entity_id, handle), _)| {
                check(1)?;
                let idx = handle.block_idx as usize * BLOCK_LANES + handle.lane as usize;
                Ok(TurboSearchResult {
                    entity_id: *entity_id,
                    score: scores[idx],
                })
            })
            .collect::<Result<Vec<_>, E>>()?;
        check(0)?;
        let cmp = |left: &TurboSearchResult, right: &TurboSearchResult| {
            right
                .score
                .partial_cmp(&left.score)
                .unwrap_or(Ordering::Equal)
                .then_with(|| left.entity_id.raw().cmp(&right.entity_id.raw()))
        };
        if k == 0 {
            results.clear();
        } else if k < results.len() {
            // Partition in O(N) and sort only the top-k prefix in O(k log k)
            // instead of sorting all N scored vectors in O(N log N).
            results.select_nth_unstable_by(k - 1, cmp);
            results.truncate(k);
            results.sort_unstable_by(cmp);
        } else {
            results.sort_unstable_by(cmp);
        }
        check(0)?;
        Ok(results)
    }

    /// Encode `vector` to the packed-codes + LE f32-norm byte layout
    /// that the TurboExtent persists. Used by the INSERT path
    /// (#693) so the extent and the in-memory `BlockedCodeStorage`
    /// see the same bytes for the same vector.
    pub fn encode_for_extent(&self, vector: &[f32]) -> Vec<u8> {
        let (mut packed, scale) = self.codec.encode_packed(vector);
        packed.extend_from_slice(&scale.to_le_bytes());
        packed
    }

    pub fn len(&self) -> usize {
        self.ids.len()
    }

    pub fn is_empty(&self) -> bool {
        self.ids.is_empty()
    }

    pub fn dim(&self) -> usize {
        self.codec.dim()
    }

    /// Entity ids in insertion order — the order `insert` saw, which is also
    /// the order block/lane placement was chosen. Used by the `.tv` snapshot
    /// writer (#674) to resolve persisted raw vectors from storage without
    /// duplicating raw FP32 vectors inside the quantized in-memory index.
    pub fn persisted_ids(&self) -> &[EntityId] {
        &self.ids
    }

    /// Resident memory footprint of this quantized index (struct + quantized
    /// code blocks + identity/handle/fingerprint tables, excluding the
    /// rotation matrix shared in `Codec`).
    pub fn estimated_memory_bytes(&self) -> usize {
        std::mem::size_of::<Self>()
            + self.storage.heap_bytes()
            + self.ids.capacity() * std::mem::size_of::<EntityId>()
            + self.handles.capacity() * std::mem::size_of::<EncodedVector>()
            + self.fingerprints.capacity() * std::mem::size_of::<u64>()
            + self.dims.capacity() * std::mem::size_of::<u32>()
            + self.positions.capacity()
                * (std::mem::size_of::<EntityId>() + std::mem::size_of::<usize>() + 1)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scalar_index_returns_exact_top_k_for_unit_vectors() {
        let mut index = TurboQuantIndex::new(2, 1);
        index.insert(EntityId::new(1), vec![1.0, 0.0]);
        index.insert(EntityId::new(2), vec![0.0, 1.0]);
        index.insert(EntityId::new(3), vec![0.8, 0.2]);
        let results = index.search(&[1.0, 0.0], 2, DistanceMetric::Cosine);
        assert_eq!(results[0].entity_id, EntityId::new(1));
        assert_eq!(results[1].entity_id, EntityId::new(3));
    }

    #[test]
    fn replacing_a_vector_updates_its_search_code() {
        let mut index = TurboQuantIndex::new(2, 1);
        index.insert(EntityId::new(1), vec![0.0, 1.0]);
        index.insert(EntityId::new(2), vec![0.0, 1.0]);
        index.insert(EntityId::new(1), vec![1.0, 0.0]);
        index.insert(EntityId::new(1), vec![1.0, 0.0]);
        assert_eq!(index.len(), 2);
        let results = index.search(&[1.0, 0.0], 2, DistanceMetric::Cosine);
        assert_eq!(results[0].entity_id, EntityId::new(1));
        assert!(results[0].score > results[1].score);
    }

    #[test]
    fn quantized_index_does_not_retain_raw_fp32_vectors_in_ram() {
        const N: usize = 1024;
        const DIM: usize = 128;
        let mut index = TurboQuantIndex::new(DIM, 7);
        for i in 0..N {
            let v: Vec<f32> = (0..DIM)
                .map(|d| (((i * 31 + d * 17) % 101) as f32) / 100.0 - 0.5)
                .collect();
            index.insert(EntityId::new(i as u64 + 1), v);
        }
        let raw_fp32_bytes = N * DIM * std::mem::size_of::<f32>();
        let index_bytes = index.estimated_memory_bytes();
        assert!(
            index_bytes * 3 < raw_fp32_bytes,
            "expected quantized index ({index_bytes} B) to stay below 1/3 of raw FP32 ({raw_fp32_bytes} B)"
        );
    }
}
