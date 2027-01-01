use super::*;

pub(super) const MAX_REUSED_ZSTD_BATCH_BYTES: usize = 1024 * 1024;

pub(super) const MAX_RETAINED_MIRROR_SCRATCH_BYTES: usize = 256 * 1024;

pub(super) const MAX_RETAINED_ZSTD_CTX_BYTES: usize = 512 * 1024;

pub(super) const MIRROR_ENCODER_IDLE_RELEASE: Duration = Duration::from_secs(30);

pub(super) const MIRROR_SHARE_BUCKETS: usize = 32;

pub(super) const MIRROR_SHARE_WAYS: usize = 4;

pub(super) const MIRROR_SHARE_SLOTS: usize = MIRROR_SHARE_BUCKETS * MIRROR_SHARE_WAYS;

pub(super) const MIRROR_SHARE_CACHE_MAX_BYTES: usize = 2 * 1024 * 1024;

pub(super) const MIRROR_SHARE_INFLIGHT_WAIT_CAP: Duration = Duration::from_millis(2);

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct MirrorFrameMetricsSnapshot {
    pub frames_total: u64,
    pub tiny_bypass_total: u64,
    pub oversize_fallback_total: u64,
    pub single_frag_borrowed_total: u64,
    pub zstd_ctx_creations_total: u64,
    pub zstd_ctx_reused_total: u64,
    pub zstd_ctx_evictions_total: u64,
    pub scratch_evictions_total: u64,
    pub share_candidates_total: u64,
    pub share_exact_overlap_hits_total: u64,
    pub share_misses_total: u64,
    pub share_divergent_mismatches_total: u64,
    pub share_evictions_total: u64,
}

#[derive(Default)]
pub(super) struct MirrorFrameMetrics {
    pub(super) frames_total: AtomicU64,
    pub(super) tiny_bypass_total: AtomicU64,
    pub(super) oversize_fallback_total: AtomicU64,
    pub(super) single_frag_borrowed_total: AtomicU64,
    pub(super) zstd_ctx_creations_total: AtomicU64,
    pub(super) zstd_ctx_reused_total: AtomicU64,
    pub(super) zstd_ctx_evictions_total: AtomicU64,
    pub(super) scratch_evictions_total: AtomicU64,
    pub(super) share_candidates_total: AtomicU64,
    pub(super) share_exact_overlap_hits_total: AtomicU64,
    pub(super) share_misses_total: AtomicU64,
    pub(super) share_divergent_mismatches_total: AtomicU64,
    pub(super) share_evictions_total: AtomicU64,
}

impl MirrorFrameMetrics {
    pub(super) fn snapshot(&self) -> MirrorFrameMetricsSnapshot {
        MirrorFrameMetricsSnapshot {
            frames_total: self.frames_total.load(Ordering::Relaxed),
            tiny_bypass_total: self.tiny_bypass_total.load(Ordering::Relaxed),
            oversize_fallback_total: self.oversize_fallback_total.load(Ordering::Relaxed),
            single_frag_borrowed_total: self.single_frag_borrowed_total.load(Ordering::Relaxed),
            zstd_ctx_creations_total: self.zstd_ctx_creations_total.load(Ordering::Relaxed),
            zstd_ctx_reused_total: self.zstd_ctx_reused_total.load(Ordering::Relaxed),
            zstd_ctx_evictions_total: self.zstd_ctx_evictions_total.load(Ordering::Relaxed),
            scratch_evictions_total: self.scratch_evictions_total.load(Ordering::Relaxed),
            share_candidates_total: self.share_candidates_total.load(Ordering::Relaxed),
            share_exact_overlap_hits_total: self
                .share_exact_overlap_hits_total
                .load(Ordering::Relaxed),
            share_misses_total: self.share_misses_total.load(Ordering::Relaxed),
            share_divergent_mismatches_total: self
                .share_divergent_mismatches_total
                .load(Ordering::Relaxed),
            share_evictions_total: self.share_evictions_total.load(Ordering::Relaxed),
        }
    }
}

#[derive(Default)]
pub(super) struct MirrorFrameEncoder {
    pub(super) zstd: Option<zstd::bulk::Compressor<'static>>,
    pub(super) raw_scratch: Vec<u8>,
}

impl MirrorFrameEncoder {
    pub(super) fn has_retained_state(&self) -> bool {
        self.zstd.is_some() || self.raw_scratch.capacity() > 0
    }
    pub(super) fn release_idle_buffers(&mut self) {
        self.zstd = None;
        self.raw_scratch = Vec::new();
    }
    pub(super) fn encode_batch(
        &mut self,
        record_count: u32,
        fragments: &[Arc<Vec<u8>>],
        raw_len: usize,
        metrics: &MirrorFrameMetrics,
    ) -> Vec<u8> {
        if raw_len < DEFAULT_CHANGE_BATCH_COMPRESS_THRESHOLD {
            metrics.tiny_bypass_total.fetch_add(1, Ordering::Relaxed);
            let mut out = Vec::with_capacity(10 + raw_len);
            out.extend_from_slice(&CHANGE_BATCH_MAGIC);
            out.push(CHANGE_BATCH_VERSION);
            out.push(CHANGE_BATCH_CODEC_RAW);
            out.extend_from_slice(&record_count.to_le_bytes());
            for frag in fragments {
                out.extend_from_slice(frag);
            }
            return out;
        }
        if raw_len > MAX_REUSED_ZSTD_BATCH_BYTES {
            metrics
                .oversize_fallback_total
                .fetch_add(1, Ordering::Relaxed);
            let slices: Vec<&[u8]> = fragments.iter().map(|f| f.as_slice()).collect();
            return frame_change_record_fragments(
                record_count,
                &slices,
                DEFAULT_CHANGE_BATCH_COMPRESS_THRESHOLD,
            );
        }
        let input: &[u8] = if fragments.len() == 1 {
            metrics
                .single_frag_borrowed_total
                .fetch_add(1, Ordering::Relaxed);
            fragments[0].as_slice()
        } else {
            self.raw_scratch.clear();
            if self.raw_scratch.capacity() < raw_len {
                self.raw_scratch.reserve(raw_len);
            }
            for frag in fragments {
                self.raw_scratch.extend_from_slice(frag);
            }
            self.raw_scratch.as_slice()
        };
        if self.zstd.is_none() {
            if let Ok(compressor) = zstd::bulk::Compressor::new(1) {
                self.zstd = Some(compressor);
                metrics
                    .zstd_ctx_creations_total
                    .fetch_add(1, Ordering::Relaxed);
            }
        } else {
            metrics
                .zstd_ctx_reused_total
                .fetch_add(1, Ordering::Relaxed);
        }
        let compressed = self.zstd.as_mut().and_then(|c| c.compress(input).ok());
        let out = match compressed {
            Some(ref z) if z.len() + 4 < raw_len - (raw_len / 7) => {
                let mut out = Vec::with_capacity(14 + z.len());
                out.extend_from_slice(&CHANGE_BATCH_MAGIC);
                out.push(CHANGE_BATCH_VERSION);
                out.push(CHANGE_BATCH_CODEC_ZSTD);
                out.extend_from_slice(&record_count.to_le_bytes());
                out.extend_from_slice(&(raw_len as u32).to_le_bytes());
                out.extend_from_slice(z);
                out
            }
            _ => {
                let mut out = Vec::with_capacity(10 + raw_len);
                out.extend_from_slice(&CHANGE_BATCH_MAGIC);
                out.push(CHANGE_BATCH_VERSION);
                out.push(CHANGE_BATCH_CODEC_RAW);
                out.extend_from_slice(&record_count.to_le_bytes());
                out.extend_from_slice(input);
                out
            }
        };
        self.raw_scratch.clear();
        if self.raw_scratch.capacity() > MAX_RETAINED_MIRROR_SCRATCH_BYTES {
            self.raw_scratch = Vec::new();
            metrics
                .scratch_evictions_total
                .fetch_add(1, Ordering::Relaxed);
        }
        if let Some(c) = self.zstd.as_mut() {
            if c.context_mut().sizeof() > MAX_RETAINED_ZSTD_CTX_BYTES {
                self.zstd = None;
                metrics
                    .zstd_ctx_evictions_total
                    .fetch_add(1, Ordering::Relaxed);
            }
        }
        out
    }
}

pub(super) struct MirrorFrameShareKey<'a> {
    pub(super) collection: &'a str,
    pub(super) range_id: u64,
    pub(super) term: u64,
    pub(super) ownership_epoch: u64,
    pub(super) total_records: u32,
    pub(super) fragments: &'a [Arc<Vec<u8>>],
}

#[inline]
pub(super) fn mirror_fnv1a_bytes(mut h: u64, bytes: &[u8]) -> u64 {
    for &b in bytes {
        h ^= b as u64;
        h = h.wrapping_mul(0x0000_0100_0000_01B3);
    }
    h
}

#[inline]
pub(super) fn mirror_fnv1a_u64(h: u64, v: u64) -> u64 {
    mirror_fnv1a_bytes(h, &v.to_le_bytes())
}

pub(super) fn mirror_fnv1a_str(s: &str) -> u64 {
    mirror_fnv1a_bytes(0xcbf2_9ce4_8422_2325, s.as_bytes())
}

pub(super) fn mirror_range_bucket(collection: &str, range_id: u64) -> usize {
    let h = mirror_fnv1a_u64(mirror_fnv1a_str(collection), range_id);
    ((h ^ (h >> 32)) as usize) % MIRROR_SHARE_BUCKETS
}

pub(super) fn mirror_share_key_hash(key: &MirrorFrameShareKey<'_>) -> u64 {
    let mut h = mirror_fnv1a_str(key.collection);
    h = mirror_fnv1a_u64(h, key.range_id);
    h = mirror_fnv1a_u64(h, key.term);
    h = mirror_fnv1a_u64(h, key.ownership_epoch);
    h = mirror_fnv1a_u64(h, key.total_records as u64);
    h = mirror_fnv1a_u64(h, key.fragments.len() as u64);
    for frag in key.fragments {
        h = mirror_fnv1a_u64(h, Arc::as_ptr(frag) as usize as u64);
    }
    h
}

pub(super) enum SharedMirrorFrameState {
    InFlight {
        tx: tokio::sync::watch::Sender<Option<Arc<Vec<u8>>>>,
        claimed_waiters: u8,
    },
    Ready {
        encoded: Vec<u8>,
        remaining_uses: u8,
    },
}

pub(super) struct SharedMirrorFrameEntry {
    pub(super) key_hash: u64,
    pub(super) collection: String,
    pub(super) range_id: u64,
    pub(super) term: u64,
    pub(super) ownership_epoch: u64,
    pub(super) total_records: u32,
    pub(super) fragments: Vec<Arc<Vec<u8>>>,
    pub(super) raw_len: usize,
    pub(super) accounted_bytes: usize,
    pub(super) expected_consumers: u8,
    publisher_peer_hash: u64,
    pub(super) inserted_seq: u64,
    pub(super) state: SharedMirrorFrameState,
}

impl SharedMirrorFrameEntry {
    pub(super) fn matches(&self, key: &MirrorFrameShareKey<'_>) -> bool {
        self.range_id == key.range_id
            && self.term == key.term
            && self.ownership_epoch == key.ownership_epoch
            && self.total_records == key.total_records
            && self.collection == key.collection
            && self.fragments.len() == key.fragments.len()
            && self
                .fragments
                .iter()
                .zip(key.fragments.iter())
                .all(|(a, b)| Arc::ptr_eq(a, b))
    }
}

pub(super) struct MirrorFrameShareCacheInner {
    pub(super) slots: Box<[Option<SharedMirrorFrameEntry>; MIRROR_SHARE_SLOTS]>,
    pub(super) total_accounted_bytes: usize,
    pub(super) next_seq: u64,
}

impl Default for MirrorFrameShareCacheInner {
    fn default() -> Self {
        let vec: Vec<Option<SharedMirrorFrameEntry>> =
            (0..MIRROR_SHARE_SLOTS).map(|_| None).collect();
        let slots: Box<[Option<SharedMirrorFrameEntry>; MIRROR_SHARE_SLOTS]> = vec
            .into_boxed_slice()
            .try_into()
            .ok()
            .expect("fixed mirror share cache slot count");
        Self {
            slots,
            total_accounted_bytes: 0,
            next_seq: 0,
        }
    }
}

pub(super) struct MirrorShareClaim<'a> {
    pub(super) cache: &'a MirrorFrameShareCache,
    pub(super) slot_idx: usize,
    pub(super) claim_seq: u64,
    pub(super) completed: bool,
}

impl<'a> MirrorShareClaim<'a> {
    pub(super) fn finish(mut self, encoded: &[u8]) {
        self.completed = true;
        self.cache
            .complete_claim(self.slot_idx, self.claim_seq, encoded);
    }
}

impl Drop for MirrorShareClaim<'_> {
    fn drop(&mut self) {
        if !self.completed {
            self.cache.abort_claim(self.slot_idx, self.claim_seq);
        }
    }
}

pub(super) enum ShareProbe<'a> {
    Hit(Vec<u8>),
    WaitInFlight(tokio::sync::watch::Receiver<Option<Arc<Vec<u8>>>>),
    Claimed(MirrorShareClaim<'a>),
    Skip,
}

pub(super) struct MirrorFrameShareCache {
    pub(super) inner: Mutex<MirrorFrameShareCacheInner>,
    pub(super) metrics: MirrorFrameMetrics,
}

impl MirrorFrameShareCache {
    pub(super) fn new() -> Self {
        Self {
            inner: Mutex::new(MirrorFrameShareCacheInner::default()),
            metrics: MirrorFrameMetrics::default(),
        }
    }
    pub(super) fn clear(&self) {
        let mut inner = self.inner.lock();
        for slot in inner.slots.iter_mut() {
            *slot = None;
        }
        inner.total_accounted_bytes = 0;
    }
    pub(super) fn metrics_snapshot(&self) -> MirrorFrameMetricsSnapshot {
        self.metrics.snapshot()
    }
    pub(super) fn evict_for_budget(
        inner: &mut MirrorFrameShareCacheInner,
        needed_bytes: usize,
        protected_idx: Option<usize>,
        metrics: &MirrorFrameMetrics,
    ) {
        while inner.total_accounted_bytes.saturating_add(needed_bytes)
            > MIRROR_SHARE_CACHE_MAX_BYTES
        {
            let oldest_ready = inner
                .slots
                .iter()
                .enumerate()
                .filter(|(i, _)| Some(*i) != protected_idx)
                .filter_map(|(i, s)| match s.as_ref() {
                    Some(e) if matches!(e.state, SharedMirrorFrameState::Ready { .. }) => {
                        Some((i, e.inserted_seq))
                    }
                    _ => None,
                })
                .min_by_key(|&(_, seq)| seq)
                .map(|(i, _)| i);
            let victim = oldest_ready.or_else(|| {
                inner
                    .slots
                    .iter()
                    .enumerate()
                    .filter(|(i, _)| Some(*i) != protected_idx)
                    .filter_map(|(i, s)| s.as_ref().map(|e| (i, e.inserted_seq)))
                    .min_by_key(|&(_, seq)| seq)
                    .map(|(i, _)| i)
            });
            let Some(evict_idx) = victim else {
                break;
            };
            if let Some(evicted) = inner.slots[evict_idx].take() {
                inner.total_accounted_bytes = inner
                    .total_accounted_bytes
                    .saturating_sub(evicted.accounted_bytes);
                metrics
                    .share_evictions_total
                    .fetch_add(1, Ordering::Relaxed);
            }
        }
    }
    pub(super) fn probe_or_claim<'a>(
        &'a self,
        key: &MirrorFrameShareKey<'_>,
        key_hash: u64,
        peer_hash: u64,
        raw_len: usize,
        expected_peers: u8,
    ) -> ShareProbe<'a> {
        let expected_consumers = expected_peers.saturating_sub(1);
        if expected_consumers == 0 || raw_len > MIRROR_SHARE_CACHE_MAX_BYTES {
            return ShareProbe::Skip;
        }
        let bucket = mirror_range_bucket(key.collection, key.range_id);
        let base = bucket * MIRROR_SHARE_WAYS;
        let mut inner = self.inner.lock();
        let mut divergent_same_range = false;
        for idx in base..base + MIRROR_SHARE_WAYS {
            if let Some(entry) = inner.slots[idx].as_mut() {
                if entry.key_hash == key_hash && entry.matches(key) {
                    if entry.publisher_peer_hash == peer_hash {
                        continue;
                    }
                    match &mut entry.state {
                        SharedMirrorFrameState::Ready {
                            encoded,
                            remaining_uses,
                        } => {
                            if *remaining_uses <= 1 {
                                let entry = inner.slots[idx].take().expect("slot present");
                                inner.total_accounted_bytes = inner
                                    .total_accounted_bytes
                                    .saturating_sub(entry.accounted_bytes);
                                self.metrics
                                    .share_exact_overlap_hits_total
                                    .fetch_add(1, Ordering::Relaxed);
                                let SharedMirrorFrameState::Ready { encoded, .. } = entry.state
                                else {
                                    unreachable!();
                                };
                                return ShareProbe::Hit(encoded);
                            }
                            *remaining_uses -= 1;
                            let out = encoded.clone();
                            self.metrics
                                .share_exact_overlap_hits_total
                                .fetch_add(1, Ordering::Relaxed);
                            return ShareProbe::Hit(out);
                        }
                        SharedMirrorFrameState::InFlight {
                            tx,
                            claimed_waiters,
                        } => {
                            if *claimed_waiters < entry.expected_consumers {
                                *claimed_waiters += 1;
                                return ShareProbe::WaitInFlight(tx.subscribe());
                            }
                            return ShareProbe::Skip;
                        }
                    }
                } else if entry.range_id == key.range_id && entry.collection == key.collection {
                    divergent_same_range = true;
                }
            }
        }
        self.metrics
            .share_misses_total
            .fetch_add(1, Ordering::Relaxed);
        if divergent_same_range {
            self.metrics
                .share_divergent_mismatches_total
                .fetch_add(1, Ordering::Relaxed);
        }
        Self::evict_for_budget(&mut inner, raw_len, None, &self.metrics);
        let mut target_idx = None;
        let mut oldest_ready = (usize::MAX, u64::MAX);
        let mut oldest_any = (base, u64::MAX);
        for idx in base..base + MIRROR_SHARE_WAYS {
            match inner.slots[idx].as_ref() {
                None => {
                    target_idx = Some(idx);
                    break;
                }
                Some(entry) => {
                    if matches!(entry.state, SharedMirrorFrameState::Ready { .. })
                        && entry.inserted_seq < oldest_ready.1
                    {
                        oldest_ready = (idx, entry.inserted_seq);
                    }
                    if entry.inserted_seq < oldest_any.1 {
                        oldest_any = (idx, entry.inserted_seq);
                    }
                }
            }
        }
        let target_idx = match target_idx {
            Some(idx) => idx,
            None => {
                let evict_idx = if oldest_ready.0 != usize::MAX {
                    oldest_ready.0
                } else {
                    oldest_any.0
                };
                if let Some(evicted) = inner.slots[evict_idx].take() {
                    inner.total_accounted_bytes = inner
                        .total_accounted_bytes
                        .saturating_sub(evicted.accounted_bytes);
                    self.metrics
                        .share_evictions_total
                        .fetch_add(1, Ordering::Relaxed);
                }
                evict_idx
            }
        };
        inner.next_seq = inner.next_seq.wrapping_add(1);
        let claim_seq = inner.next_seq;
        let (tx, _rx) = tokio::sync::watch::channel(None);
        inner.total_accounted_bytes = inner.total_accounted_bytes.saturating_add(raw_len);
        inner.slots[target_idx] = Some(SharedMirrorFrameEntry {
            key_hash,
            collection: key.collection.to_string(),
            range_id: key.range_id,
            term: key.term,
            ownership_epoch: key.ownership_epoch,
            total_records: key.total_records,
            fragments: key.fragments.to_vec(),
            raw_len,
            accounted_bytes: raw_len,
            expected_consumers,
            publisher_peer_hash: peer_hash,
            inserted_seq: claim_seq,
            state: SharedMirrorFrameState::InFlight {
                tx,
                claimed_waiters: 0,
            },
        });
        ShareProbe::Claimed(MirrorShareClaim {
            cache: self,
            slot_idx: target_idx,
            claim_seq,
            completed: false,
        })
    }
    pub(super) fn complete_claim(&self, slot_idx: usize, claim_seq: u64, encoded: &[u8]) {
        let mut inner = self.inner.lock();
        let Some(entry) = inner.slots[slot_idx].as_ref() else {
            return;
        };
        if entry.inserted_seq != claim_seq {
            return;
        }
        let Some(mut entry) = inner.slots[slot_idx].take() else {
            return;
        };
        inner.total_accounted_bytes = inner
            .total_accounted_bytes
            .saturating_sub(entry.accounted_bytes);
        let SharedMirrorFrameState::InFlight {
            tx,
            claimed_waiters,
        } = entry.state
        else {
            return;
        };
        if claimed_waiters > 0 {
            let _ = tx.send(Some(Arc::new(encoded.to_vec())));
        }
        let leftover = entry.expected_consumers.saturating_sub(claimed_waiters);
        if leftover == 0 {
            return;
        }
        let new_accounted = entry.raw_len.saturating_add(encoded.len());
        if new_accounted > MIRROR_SHARE_CACHE_MAX_BYTES {
            return;
        }
        Self::evict_for_budget(&mut inner, new_accounted, Some(slot_idx), &self.metrics);
        entry.accounted_bytes = new_accounted;
        entry.state = SharedMirrorFrameState::Ready {
            encoded: encoded.to_vec(),
            remaining_uses: leftover,
        };
        inner.total_accounted_bytes = inner.total_accounted_bytes.saturating_add(new_accounted);
        inner.slots[slot_idx] = Some(entry);
    }
    pub(super) fn abort_claim(&self, slot_idx: usize, claim_seq: u64) {
        let mut inner = self.inner.lock();
        let matches = inner.slots[slot_idx]
            .as_ref()
            .is_some_and(|e| e.inserted_seq == claim_seq);
        if matches {
            if let Some(evicted) = inner.slots[slot_idx].take() {
                inner.total_accounted_bytes = inner
                    .total_accounted_bytes
                    .saturating_sub(evicted.accounted_bytes);
            }
        }
    }
}

pub(super) async fn frame_mirror_batch_parts_async(
    key: &MirrorFrameShareKey<'_>,
    expected_peers: u8,
    encoder: &mut MirrorFrameEncoder,
    share_cache: &MirrorFrameShareCache,
    peer_hash: u64,
) -> Vec<u8> {
    share_cache
        .metrics
        .frames_total
        .fetch_add(1, Ordering::Relaxed);
    let raw_len: usize = key.fragments.iter().map(|f| f.len()).sum();
    let eligible_for_share = expected_peers >= 2
        && (DEFAULT_CHANGE_BATCH_COMPRESS_THRESHOLD..=MAX_REUSED_ZSTD_BATCH_BYTES)
            .contains(&raw_len);
    if eligible_for_share {
        share_cache
            .metrics
            .share_candidates_total
            .fetch_add(1, Ordering::Relaxed);
        let key_hash = mirror_share_key_hash(key);
        match share_cache.probe_or_claim(key, key_hash, peer_hash, raw_len, expected_peers) {
            ShareProbe::Hit(shared) => return shared,
            ShareProbe::WaitInFlight(mut rx) => {
                let shared = {
                    let already = rx.borrow().clone();
                    if let Some(bytes) = already {
                        Some(bytes)
                    } else {
                        match tokio::time::timeout(MIRROR_SHARE_INFLIGHT_WAIT_CAP, rx.changed())
                            .await
                        {
                            Ok(Ok(())) | Ok(Err(_)) => rx.borrow().clone(),
                            Err(_) => None,
                        }
                    }
                };
                if let Some(bytes) = shared {
                    share_cache
                        .metrics
                        .share_exact_overlap_hits_total
                        .fetch_add(1, Ordering::Relaxed);
                    return (*bytes).clone();
                }
                share_cache
                    .metrics
                    .share_misses_total
                    .fetch_add(1, Ordering::Relaxed);
                return encoder.encode_batch(
                    key.total_records,
                    key.fragments,
                    raw_len,
                    &share_cache.metrics,
                );
            }
            ShareProbe::Claimed(claim) => {
                let binary = encoder.encode_batch(
                    key.total_records,
                    key.fragments,
                    raw_len,
                    &share_cache.metrics,
                );
                claim.finish(&binary);
                return binary;
            }
            ShareProbe::Skip => {}
        }
    }
    encoder.encode_batch(
        key.total_records,
        key.fragments,
        raw_len,
        &share_cache.metrics,
    )
}

#[cfg(test)]
pub(super) fn frame_mirror_batch_parts(
    key: &MirrorFrameShareKey<'_>,
    expected_peers: u8,
    encoder: &mut MirrorFrameEncoder,
    share_cache: &MirrorFrameShareCache,
    peer_hash: u64,
) -> Vec<u8> {
    share_cache
        .metrics
        .frames_total
        .fetch_add(1, Ordering::Relaxed);
    let raw_len: usize = key.fragments.iter().map(|f| f.len()).sum();
    let eligible_for_share = expected_peers >= 2
        && (DEFAULT_CHANGE_BATCH_COMPRESS_THRESHOLD..=MAX_REUSED_ZSTD_BATCH_BYTES)
            .contains(&raw_len);
    if eligible_for_share {
        share_cache
            .metrics
            .share_candidates_total
            .fetch_add(1, Ordering::Relaxed);
        let key_hash = mirror_share_key_hash(key);
        match share_cache.probe_or_claim(key, key_hash, peer_hash, raw_len, expected_peers) {
            ShareProbe::Hit(shared) => return shared,
            ShareProbe::Claimed(claim) => {
                let binary = encoder.encode_batch(
                    key.total_records,
                    key.fragments,
                    raw_len,
                    &share_cache.metrics,
                );
                claim.finish(&binary);
                return binary;
            }
            ShareProbe::WaitInFlight(_) | ShareProbe::Skip => {}
        }
    }
    encoder.encode_batch(
        key.total_records,
        key.fragments,
        raw_len,
        &share_cache.metrics,
    )
}

pub(super) fn snapshot_batch_payload_bytes(req: &ClusterRangeBatchRequest) -> u64 {
    let json_bytes: usize = req.change_records_json.iter().map(Vec::len).sum();
    let total = req
        .change_records_binary
        .len()
        .saturating_add(json_bytes)
        .saturating_add(req.op_dedup_snapshot.len());
    u64::try_from(total).unwrap_or(u64::MAX)
}

pub(super) struct SnapshotApplyGate {
    pub(super) active: Mutex<usize>,
    pub(super) active_count: AtomicUsize,
    pub(super) cv: Condvar,
    pub(super) limit: AtomicUsize,
}

pub(super) struct SnapshotApplyGuard<'a> {
    pub(super) gate: &'a SnapshotApplyGate,
}

impl SnapshotApplyGate {
    pub(super) fn new(limit: usize) -> Self {
        Self {
            active: Mutex::new(0),
            active_count: AtomicUsize::new(0),
            cv: Condvar::new(),
            limit: AtomicUsize::new(limit.max(1)),
        }
    }
    pub(super) fn active_count(&self) -> usize {
        self.active_count.load(Ordering::Acquire)
    }
    pub(super) fn set_limit(&self, limit: usize) {
        let clamped = limit.max(1);
        let prev = self.limit.swap(clamped, Ordering::AcqRel);
        if clamped > prev {
            let _guard = self.active.lock();
            self.cv.notify_all();
        }
    }
    pub(super) fn current_limit(&self) -> usize {
        self.limit.load(Ordering::Acquire)
    }
    pub(super) fn acquire(
        &self,
        timeout: Duration,
        stopped: impl Fn() -> bool,
    ) -> Option<SnapshotApplyGuard<'_>> {
        let deadline = Instant::now() + timeout;
        let mut active = self.active.lock();
        while *active >= self.limit.load(Ordering::Acquire) {
            if stopped() {
                return None;
            }
            if self.cv.wait_until(&mut active, deadline).timed_out()
                && *active >= self.limit.load(Ordering::Acquire)
            {
                return None;
            }
        }
        *active += 1;
        self.active_count.store(*active, Ordering::Release);
        Some(SnapshotApplyGuard { gate: self })
    }
    pub(super) fn wake_all(&self) {
        let _guard = self.active.lock();
        self.cv.notify_all();
    }
}

impl Drop for SnapshotApplyGuard<'_> {
    fn drop(&mut self) {
        let mut active = self.gate.active.lock();
        *active = active.saturating_sub(1);
        self.gate.active_count.store(*active, Ordering::Release);
        self.gate.cv.notify_one();
    }
}
