use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering as AtomicOrdering};

use super::distance::{cmp_f32, DistanceMetric, DistanceResult, ReverseDistanceResult};
use super::simd_distance::PreparedQuery;

pub type NodeId = u64;

#[derive(Debug, Clone)]
pub struct HnswConfig {
    pub m: usize,
    pub m_max0: usize,
    pub ef_construction: usize,
    pub ef_search: usize,
    pub ml: f64,
    pub metric: DistanceMetric,
}

impl Default for HnswConfig {
    fn default() -> Self {
        let m = 16;
        Self {
            m,
            m_max0: m * 2,
            ef_construction: 100,
            ef_search: 50,
            ml: 1.0 / (m as f64).ln(),
            metric: DistanceMetric::L2,
        }
    }
}

impl HnswConfig {
    pub fn with_m(m: usize) -> Self {
        Self {
            m,
            m_max0: m * 2,
            ml: 1.0 / (m as f64).ln(),
            ..Default::default()
        }
    }

    pub fn with_metric(mut self, metric: DistanceMetric) -> Self {
        self.metric = metric;
        self
    }

    pub fn with_ef_construction(mut self, ef: usize) -> Self {
        self.ef_construction = ef;
        self
    }

    pub fn with_ef_search(mut self, ef: usize) -> Self {
        self.ef_search = ef;
        self
    }
}

#[derive(Debug, Clone)]
struct HnswNode {
    id: NodeId,
    vector: Vec<f32>,
    max_layer: usize,
    connections: Vec<Vec<NodeId>>,
}

impl HnswNode {
    fn new(id: NodeId, vector: Vec<f32>, max_layer: usize) -> Self {
        let mut connections = Vec::with_capacity(max_layer + 1);
        for _ in 0..=max_layer {
            connections.push(Vec::new());
        }
        Self {
            id,
            vector,
            max_layer,
            connections,
        }
    }
}

pub struct HnswIndex {
    config: HnswConfig,
    nodes: HashMap<NodeId, HnswNode>,
    entry_point: Option<NodeId>,
    max_layer: usize,
    dimension: usize,
    next_id: AtomicU64,
    rng_state: u64,
}

impl HnswIndex {
    pub fn new(dimension: usize, config: HnswConfig) -> Self {
        Self {
            config,
            nodes: HashMap::new(),
            entry_point: None,
            max_layer: 0,
            dimension,
            next_id: AtomicU64::new(0),
            rng_state: 0x853c49e6748fea9b,
        }
    }

    pub fn with_dimension(dimension: usize) -> Self {
        Self::new(dimension, HnswConfig::default())
    }

    pub fn len(&self) -> usize {
        self.nodes.len()
    }

    pub fn is_empty(&self) -> bool {
        self.nodes.is_empty()
    }

    pub fn get_vector(&self, id: NodeId) -> Option<&[f32]> {
        self.nodes.get(&id).map(|n| n.vector.as_slice())
    }

    pub fn insert(&mut self, vector: Vec<f32>) -> NodeId {
        let id = self.next_id.fetch_add(1, AtomicOrdering::SeqCst);
        self.insert_with_id(id, vector);
        id
    }

    pub fn insert_with_id(&mut self, id: NodeId, vector: Vec<f32>) {
        assert_eq!(
            vector.len(),
            self.dimension,
            "Vector dimension mismatch: expected {}, got {}",
            self.dimension,
            vector.len()
        );

        let node_layer = self.random_layer();

        let node = HnswNode::new(id, vector, node_layer);

        if self.entry_point.is_none() {
            self.nodes.insert(id, node);
            self.entry_point = Some(id);
            self.max_layer = node_layer;
            return;
        }

        let entry_point = self.entry_point.unwrap();

        let vector = node.vector.clone();
        self.nodes.insert(id, node);
        let query = PreparedQuery::new(&vector, self.config.metric);

        let mut current = entry_point;

        for layer in (node_layer + 1..=self.max_layer).rev() {
            current = self.search_layer_single(&query, current, layer);
        }

        for layer in (0..=node_layer.min(self.max_layer)).rev() {
            let neighbors = self.search_layer(&query, current, self.config.ef_construction, layer);

            let m = if layer == 0 {
                self.config.m_max0
            } else {
                self.config.m
            };
            let selected: Vec<NodeId> = neighbors.into_iter().take(m).map(|r| r.id).collect();

            if let Some(node) = self.nodes.get_mut(&id) {
                node.connections[layer] = selected.clone();
            }

            for &neighbor_id in &selected {
                self.add_connection(neighbor_id, id, layer);
            }

            if let Some(&first) = selected.first() {
                current = first;
            }
        }

        if node_layer > self.max_layer {
            self.entry_point = Some(id);
            self.max_layer = node_layer;
        }
    }

    pub fn search(&self, query: &[f32], k: usize) -> Vec<DistanceResult> {
        self.search_with_ef(query, k, self.config.ef_search)
    }

    pub fn search_with_ef(&self, query: &[f32], k: usize, ef: usize) -> Vec<DistanceResult> {
        if self.entry_point.is_none() {
            return Vec::new();
        }

        let query = PreparedQuery::new(query, self.config.metric);
        let entry_point = self.entry_point.unwrap();
        let mut current = entry_point;

        for layer in (1..=self.max_layer).rev() {
            current = self.search_layer_single(&query, current, layer);
        }

        let candidates = self.search_layer(&query, current, ef.max(k), 0);

        candidates.into_iter().take(k).collect()
    }

    pub fn search_filtered(
        &self,
        query: &[f32],
        k: usize,
        filter: &HashSet<NodeId>,
    ) -> Vec<DistanceResult> {
        self.search_filtered_with_ef(query, k, filter, self.config.ef_search)
    }

    pub fn search_filtered_with_ef(
        &self,
        query: &[f32],
        k: usize,
        filter: &HashSet<NodeId>,
        ef: usize,
    ) -> Vec<DistanceResult> {
        if self.entry_point.is_none() || filter.is_empty() {
            return Vec::new();
        }

        let query = PreparedQuery::new(query, self.config.metric);
        let entry_point = self.entry_point.unwrap();
        let mut current = entry_point;

        for layer in (1..=self.max_layer).rev() {
            current = self.search_layer_single(&query, current, layer);
        }

        let expanded_ef = (ef * 2).max(k * 4);
        let candidates = self.search_layer(&query, current, expanded_ef, 0);

        candidates
            .into_iter()
            .filter(|r| filter.contains(&r.id))
            .take(k)
            .collect()
    }

    fn random_layer(&mut self) -> usize {
        self.rng_state ^= self.rng_state << 13;
        self.rng_state ^= self.rng_state >> 7;
        self.rng_state ^= self.rng_state << 17;

        let uniform = (self.rng_state as f64) / (u64::MAX as f64);

        (-uniform.ln() * self.config.ml).floor() as usize
    }

    fn search_layer_single(
        &self,
        query: &PreparedQuery<'_>,
        entry: NodeId,
        layer: usize,
    ) -> NodeId {
        let mut current = entry;
        let mut current_dist = self.compute_distance(query, current);

        loop {
            let mut changed = false;

            if let Some(node) = self.nodes.get(&current) {
                if layer < node.connections.len() {
                    for &neighbor in &node.connections[layer] {
                        let dist = self.compute_distance(query, neighbor);
                        if dist < current_dist {
                            current_dist = dist;
                            current = neighbor;
                            changed = true;
                        }
                    }
                }
            }

            if !changed {
                break;
            }
        }

        current
    }

    fn search_layer(
        &self,
        query: &PreparedQuery<'_>,
        entry: NodeId,
        ef: usize,
        layer: usize,
    ) -> Vec<DistanceResult> {
        let entry_dist = self.compute_distance(query, entry);

        let mut candidates: BinaryHeap<Reverse<DistanceResult>> = BinaryHeap::new();
        candidates.push(Reverse(DistanceResult::new(entry, entry_dist)));

        let mut results: BinaryHeap<ReverseDistanceResult> = BinaryHeap::new();
        results.push(ReverseDistanceResult(DistanceResult::new(
            entry, entry_dist,
        )));

        let mut visited: HashSet<NodeId> = HashSet::new();
        visited.insert(entry);

        while let Some(Reverse(current)) = candidates.pop() {
            let furthest_dist = results.peek().map(|r| r.0.distance).unwrap_or(f32::MAX);

            if current.distance > furthest_dist {
                break;
            }

            if let Some(node) = self.nodes.get(&current.id) {
                if layer < node.connections.len() {
                    for &neighbor_id in &node.connections[layer] {
                        if visited.contains(&neighbor_id) {
                            continue;
                        }
                        visited.insert(neighbor_id);

                        let dist = self.compute_distance(query, neighbor_id);
                        let furthest_dist =
                            results.peek().map(|r| r.0.distance).unwrap_or(f32::MAX);

                        if dist < furthest_dist || results.len() < ef {
                            candidates.push(Reverse(DistanceResult::new(neighbor_id, dist)));
                            results.push(ReverseDistanceResult(DistanceResult::new(
                                neighbor_id,
                                dist,
                            )));

                            while results.len() > ef {
                                results.pop();
                            }
                        }
                    }
                }
            }
        }

        let mut result_vec: Vec<DistanceResult> = results.into_iter().map(|r| r.0).collect();
        result_vec.sort_by(|a, b| cmp_f32(a.distance, b.distance).then_with(|| a.id.cmp(&b.id)));
        result_vec
    }

    fn add_connection(&mut self, from: NodeId, to: NodeId, layer: usize) {
        let max_connections = if layer == 0 {
            self.config.m_max0
        } else {
            self.config.m
        };

        if let Some(node) = self.nodes.get_mut(&from) {
            while node.connections.len() <= layer {
                node.connections.push(Vec::new());
            }

            if !node.connections[layer].contains(&to) {
                node.connections[layer].push(to);

                if node.connections[layer].len() > max_connections {
                    self.prune_connections(from, layer, max_connections);
                }
            }
        }
    }

    fn prune_connections(&mut self, node_id: NodeId, layer: usize, max_connections: usize) {
        let Some(node) = self.nodes.get(&node_id) else {
            return;
        };
        let query = PreparedQuery::new(&node.vector, self.config.metric);
        let mut scored: Vec<DistanceResult> = node.connections[layer]
            .iter()
            .map(|&neighbor_id| {
                let dist = self.compute_distance(&query, neighbor_id);
                DistanceResult::new(neighbor_id, dist)
            })
            .collect();

        scored.sort_by(|a, b| cmp_f32(a.distance, b.distance).then_with(|| a.id.cmp(&b.id)));

        let kept: Vec<NodeId> = scored
            .into_iter()
            .take(max_connections)
            .map(|r| r.id)
            .collect();

        if let Some(node) = self.nodes.get_mut(&node_id) {
            node.connections[layer] = kept;
        }
    }

    fn compute_distance(&self, query: &PreparedQuery<'_>, node_id: NodeId) -> f32 {
        match self.nodes.get(&node_id) {
            Some(node) => query.distance(&node.vector),
            None => f32::MAX,
        }
    }

    pub fn insert_batch(&mut self, vectors: Vec<Vec<f32>>) -> Vec<NodeId> {
        vectors.into_iter().map(|v| self.insert(v)).collect()
    }

    pub fn insert_batch_with_ids(&mut self, items: Vec<(NodeId, Vec<f32>)>) {
        for (id, vector) in items {
            self.insert_with_id(id, vector);
        }
    }

    pub fn delete(&mut self, id: NodeId) -> bool {
        if self.nodes.remove(&id).is_none() {
            return false;
        }

        if self.entry_point == Some(id) {
            self.entry_point = self.nodes.keys().next().copied();

            if let Some(ep) = self.entry_point {
                self.max_layer = self.nodes.get(&ep).map(|n| n.max_layer).unwrap_or(0);
            } else {
                self.max_layer = 0;
            }
        }

        for node in self.nodes.values_mut() {
            for layer_connections in node.connections.iter_mut() {
                layer_connections.retain(|&neighbor| neighbor != id);
            }
        }

        true
    }

    pub fn contains(&self, id: NodeId) -> bool {
        self.nodes.contains_key(&id)
    }

    pub fn search_adaptive(&self, query: &[f32], k: usize) -> Vec<DistanceResult> {
        let n = self.nodes.len();
        let adaptive_ef = if n < 100 {
            k.max(10)
        } else if n < 10000 {
            k.max(50)
        } else if n < 100000 {
            k.max(100)
        } else {
            k.max(200)
        };

        self.search_with_ef(query, k, adaptive_ef)
    }

    pub fn stats(&self) -> HnswStats {
        let mut layer_counts = vec![0usize; self.max_layer + 1];
        let mut total_connections = 0usize;
        let mut max_connections = 0usize;
        let mut min_connections = usize::MAX;

        for node in self.nodes.values() {
            for (layer, layer_count) in layer_counts.iter_mut().enumerate().take(node.max_layer + 1)
            {
                *layer_count += 1;
                let conns = node.connections.get(layer).map(|c| c.len()).unwrap_or(0);
                total_connections += conns;
                max_connections = max_connections.max(conns);
                if conns > 0 {
                    min_connections = min_connections.min(conns);
                }
            }
        }

        if self.nodes.is_empty() {
            min_connections = 0;
        }

        HnswStats {
            node_count: self.nodes.len(),
            dimension: self.dimension,
            max_layer: self.max_layer,
            layer_counts,
            total_connections,
            avg_connections: if self.nodes.is_empty() {
                0.0
            } else {
                total_connections as f64 / self.nodes.len() as f64
            },
            max_connections,
            min_connections,
            entry_point: self.entry_point,
        }
    }

    pub fn to_bytes(&self) -> Vec<u8> {
        let metric = match self.config.metric {
            DistanceMetric::L2 => 0,
            DistanceMetric::Cosine => 1,
            DistanceMetric::InnerProduct => 2,
        };
        let nodes = self
            .nodes
            .values()
            .map(|node| reddb_file::HnswNodeFrame {
                id: node.id,
                max_layer: node.max_layer as u32,
                vector: node.vector.clone(),
                connections: node.connections.clone(),
            })
            .collect();
        let frame = reddb_file::HnswIndexFrame {
            dimension: self.dimension as u32,
            m: self.config.m as u32,
            m_max0: self.config.m_max0 as u32,
            ef_construction: self.config.ef_construction as u32,
            ef_search: self.config.ef_search as u32,
            ml: self.config.ml,
            metric,
            max_layer: self.max_layer as u32,
            entry_point: self.entry_point,
            nodes,
        };
        reddb_file::encode_hnsw_index_frame(&frame)
    }

    pub fn from_bytes(bytes: &[u8]) -> Result<Self, String> {
        let frame = reddb_file::decode_hnsw_index_frame(bytes).map_err(|e| e.to_string())?;

        let metric = match frame.metric {
            0 => DistanceMetric::L2,
            1 => DistanceMetric::Cosine,
            2 => DistanceMetric::InnerProduct,
            _ => return Err("Invalid distance metric".to_string()),
        };

        let config = HnswConfig {
            m: frame.m as usize,
            m_max0: frame.m_max0 as usize,
            ef_construction: frame.ef_construction as usize,
            ef_search: frame.ef_search as usize,
            ml: frame.ml,
            metric,
        };

        let mut nodes = HashMap::new();
        let mut max_id = 0u64;
        for node in frame.nodes {
            max_id = max_id.max(node.id);
            nodes.insert(
                node.id,
                HnswNode {
                    id: node.id,
                    max_layer: node.max_layer as usize,
                    vector: node.vector,
                    connections: node.connections,
                },
            );
        }

        Ok(Self {
            config,
            nodes,
            entry_point: frame.entry_point,
            max_layer: frame.max_layer as usize,
            dimension: frame.dimension as usize,
            next_id: AtomicU64::new(max_id + 1),
            rng_state: 12345,
        })
    }
}

#[derive(Debug, Clone)]
pub struct HnswStats {
    pub node_count: usize,
    pub dimension: usize,
    pub max_layer: usize,
    pub layer_counts: Vec<usize>,
    pub total_connections: usize,
    pub avg_connections: f64,
    pub max_connections: usize,
    pub min_connections: usize,
    pub entry_point: Option<NodeId>,
}

#[derive(Debug, Clone)]
pub struct Bitset {
    bits: Vec<u64>,
    len: usize,
}

impl Bitset {
    pub fn with_capacity(n: usize) -> Self {
        let num_words = n.div_ceil(64);
        Self {
            bits: vec![0; num_words],
            len: n,
        }
    }

    pub fn all(n: usize) -> Self {
        let num_words = n.div_ceil(64);
        let mut bits = vec![u64::MAX; num_words];

        if !n.is_multiple_of(64) {
            let last_idx = num_words - 1;
            let valid_bits = n % 64;
            bits[last_idx] = (1u64 << valid_bits) - 1;
        }

        Self { bits, len: n }
    }

    pub fn set(&mut self, idx: usize) {
        if idx < self.len {
            let word = idx / 64;
            let bit = idx % 64;
            self.bits[word] |= 1u64 << bit;
        }
    }

    pub fn clear(&mut self, idx: usize) {
        if idx < self.len {
            let word = idx / 64;
            let bit = idx % 64;
            self.bits[word] &= !(1u64 << bit);
        }
    }

    pub fn is_set(&self, idx: usize) -> bool {
        if idx >= self.len {
            return false;
        }
        let word = idx / 64;
        let bit = idx % 64;
        (self.bits[word] & (1u64 << bit)) != 0
    }

    pub fn to_hashset(&self) -> HashSet<NodeId> {
        let mut set = HashSet::new();
        for i in 0..self.len {
            if self.is_set(i) {
                set.insert(i as NodeId);
            }
        }
        set
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn random_vector(dim: usize, seed: u64) -> Vec<f32> {
        let mut state = seed;
        (0..dim)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                (state as f32) / (u64::MAX as f32)
            })
            .collect()
    }

    #[test]
    fn test_empty_index() {
        let index = HnswIndex::with_dimension(128);
        assert!(index.is_empty());
        assert_eq!(index.len(), 0);

        let results = index.search(&vec![0.0; 128], 10);
        assert!(results.is_empty());
    }

    #[test]
    fn test_single_insert() {
        let mut index = HnswIndex::with_dimension(3);
        let id = index.insert(vec![1.0, 2.0, 3.0]);

        assert_eq!(index.len(), 1);
        assert!(!index.is_empty());
        assert!(index.get_vector(id).is_some());
    }

    #[test]
    fn test_exact_match() {
        let mut index = HnswIndex::with_dimension(3);
        index.insert(vec![1.0, 0.0, 0.0]);
        index.insert(vec![0.0, 1.0, 0.0]);
        index.insert(vec![0.0, 0.0, 1.0]);

        let results = index.search(&[1.0, 0.0, 0.0], 1);
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].distance, 0.0);
    }

    #[test]
    fn test_nearest_neighbor() {
        let mut index = HnswIndex::with_dimension(2);
        index.insert_with_id(0, vec![0.0, 0.0]);
        index.insert_with_id(1, vec![1.0, 0.0]);
        index.insert_with_id(2, vec![2.0, 0.0]);
        index.insert_with_id(3, vec![3.0, 0.0]);

        let results = index.search(&[0.9, 0.0], 1);
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].id, 1);
    }

    #[test]
    fn test_k_nearest() {
        let mut index = HnswIndex::with_dimension(2);
        for i in 0..10 {
            index.insert_with_id(i, vec![i as f32, 0.0]);
        }

        let results = index.search(&[4.5, 0.0], 3);
        assert_eq!(results.len(), 3);

        let ids: HashSet<_> = results.iter().map(|r| r.id).collect();
        assert!(ids.contains(&4));
        assert!(ids.contains(&5));
    }

    #[test]
    fn test_filtered_search() {
        let mut index = HnswIndex::with_dimension(2);
        for i in 0..10 {
            index.insert_with_id(i, vec![i as f32, 0.0]);
        }

        let filter: HashSet<NodeId> = [0, 2, 4, 6, 8].iter().copied().collect();

        let results = index.search_filtered(&[5.0, 0.0], 2, &filter);

        assert_eq!(results.len(), 2);
        let ids: HashSet<_> = results.iter().map(|r| r.id).collect();
        assert!(ids.contains(&4));
        assert!(ids.contains(&6));
    }

    #[test]
    fn test_cosine_distance() {
        let config = HnswConfig::default().with_metric(DistanceMetric::Cosine);
        let mut index = HnswIndex::new(3, config);

        index.insert_with_id(0, vec![1.0, 0.0, 0.0]);
        index.insert_with_id(1, vec![0.0, 1.0, 0.0]);
        index.insert_with_id(2, vec![0.707, 0.707, 0.0]);

        let results = index.search(&[0.707, 0.707, 0.0], 1);
        assert_eq!(results[0].id, 2);
    }

    #[test]
    fn cosine_search_keeps_scores_across_filters_and_reload() {
        let mut index = HnswIndex::new(
            33,
            HnswConfig::default().with_metric(DistanceMetric::Cosine),
        );
        for id in 1..=64 {
            index.insert_with_id(id, random_vector(33, id));
        }
        let query = random_vector(33, 17);
        let allowed = (1..=64).filter(|id| id % 2 == 1).collect();
        let scores = |index: &HnswIndex| {
            let hits = index.search_filtered(&query, 8, &allowed);
            assert_eq!(hits.len(), 8);
            hits.into_iter()
                .map(|hit| {
                    assert!(allowed.contains(&hit.id));
                    let candidate = index.get_vector(hit.id).expect("stored vector");
                    let expected = super::super::distance::cosine_distance_simd(&query, candidate);
                    assert_eq!(hit.distance.to_bits(), expected.to_bits());
                    (hit.id, hit.distance.to_bits())
                })
                .collect::<Vec<_>>()
        };
        let restored = HnswIndex::from_bytes(&index.to_bytes()).expect("reload index");
        assert_eq!(scores(&index), scores(&restored));
    }

    #[test]
    fn test_many_vectors() {
        let dim = 64;
        let n: usize = 1000;

        let mut index = HnswIndex::with_dimension(dim);

        for i in 0..n {
            let vector = random_vector(dim, i as u64);
            index.insert_with_id(i as u64, vector);
        }

        assert_eq!(index.len(), n);

        let query = random_vector(dim, 12345);
        let results = index.search(&query, 10);
        assert_eq!(results.len(), 10);

        for i in 1..results.len() {
            assert!(results[i].distance >= results[i - 1].distance);
        }
    }

    #[test]
    fn test_bitset() {
        let mut bs = Bitset::with_capacity(100);

        bs.set(0);
        bs.set(50);
        bs.set(99);

        assert!(bs.is_set(0));
        assert!(bs.is_set(50));
        assert!(bs.is_set(99));
        assert!(!bs.is_set(1));
        assert!(!bs.is_set(64));

        bs.clear(50);
        assert!(!bs.is_set(50));
    }

    #[test]
    fn test_bitset_all() {
        let bs = Bitset::all(100);

        for i in 0..100 {
            assert!(bs.is_set(i));
        }
        assert!(!bs.is_set(100));
    }
}
