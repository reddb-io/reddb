use super::config::{BlobCacheConfig, L2Compression, L2PromotionPolicy};
use super::entry::{effective_expires_at_unix_ms, jitter_seed, Entry};
use super::l2::BlobCacheL2;
use super::l2_backend::BlobCacheL2Backend;
use super::l2_store::StoreBlobCacheL2;
use super::shard::{InsertOutcome, Lookup, Shard, ShardSweep};

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::hash::{Hash, Hasher};
#[cfg(test)]
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock, Weak};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use indexmap::Equivalent;
use parking_lot::RwLock;

use super::super::compressor::{CompressOpts, Compressed, L2BlobCompressor};
use super::super::extended_ttl::ExtendedTtlPolicy;
use super::super::promotion_pool::{
    AsyncPromotionPool, PoolOpts, PromotionExecutor, PromotionRequest,
};

#[cfg(test)]
thread_local! {
    static PROMOTION_DECODED_HOOK: std::cell::RefCell<Option<Box<dyn FnOnce()>>> = const { std::cell::RefCell::new(None) };
    static SWEEP_LOCKED_HOOK: std::cell::Cell<Option<Box<dyn FnOnce(usize)>>> = const { std::cell::Cell::new(None) };
    static PUT_PREPARED_HOOK: std::cell::RefCell<Option<Box<dyn FnOnce()>>> = const { std::cell::RefCell::new(None) };
    pub(super) static EFFECTIVE_EXPIRY_COMPUTE_CALLS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CacheError {
    BlobTooLarge {
        size: usize,
        max: usize,
    },
    MetadataTooLarge {
        keys: usize,
        bytes: usize,
        max_keys: usize,
        max_bytes: usize,
    },
    TooManyNamespaces {
        max: usize,
    },
    VersionMismatch {
        existing: u64,
        attempted: u64,
    },
    L2Full {
        size: u64,
        max: u64,
    },
    L2Io(String),
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(super) struct BlobCacheKey {
    pub(super) namespace: String,
    pub(super) key: String,
}

impl BlobCacheKey {
    pub(super) fn new(namespace: impl Into<String>, key: impl Into<String>) -> Self {
        Self {
            namespace: namespace.into(),
            key: key.into(),
        }
    }

    pub(super) fn borrowed<'a>(namespace: &'a str, key: &'a str) -> BlobCacheKeyRef<'a> {
        BlobCacheKeyRef { namespace, key }
    }
}

pub(super) struct BlobCacheKeyRef<'a> {
    pub(super) namespace: &'a str,
    pub(super) key: &'a str,
}

impl Hash for BlobCacheKeyRef<'_> {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.namespace.hash(state);
        self.key.hash(state);
    }
}

impl Equivalent<BlobCacheKey> for BlobCacheKeyRef<'_> {
    fn equivalent(&self, key: &BlobCacheKey) -> bool {
        self.namespace == key.namespace && self.key == key.key
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct ScopedLabel {
    namespace: String,
    label: String,
}

impl ScopedLabel {
    fn new(namespace: impl Into<String>, label: impl Into<String>) -> Self {
        Self {
            namespace: namespace.into(),
            label: label.into(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BlobCacheHit {
    pub(super) bytes: Arc<[u8]>,
    pub(super) content_metadata: Option<Arc<BTreeMap<String, String>>>,
    pub(super) version: Option<u64>,
    pub(super) expires_at_unix_ms: Option<u64>,
    pub(super) stale_window_remaining_ms: Option<u64>,
}

impl BlobCacheHit {
    pub(crate) fn new(
        bytes: Arc<[u8]>,
        content_metadata: Option<Arc<BTreeMap<String, String>>>,
        version: Option<u64>,
        expires_at_unix_ms: Option<u64>,
    ) -> Self {
        Self {
            bytes,
            content_metadata,
            version,
            expires_at_unix_ms,
            stale_window_remaining_ms: None,
        }
    }

    pub(crate) fn new_stale(
        bytes: Arc<[u8]>,
        content_metadata: Option<Arc<BTreeMap<String, String>>>,
        version: Option<u64>,
        expires_at_unix_ms: Option<u64>,
        window_remaining_ms: u64,
    ) -> Self {
        Self {
            bytes,
            content_metadata,
            version,
            expires_at_unix_ms,
            stale_window_remaining_ms: Some(window_remaining_ms),
        }
    }

    pub fn bytes(&self) -> &Arc<[u8]> {
        &self.bytes
    }

    pub fn value(&self) -> &[u8] {
        &self.bytes
    }

    pub fn content_metadata(&self) -> &BTreeMap<String, String> {
        static EMPTY: BTreeMap<String, String> = BTreeMap::new();
        self.content_metadata.as_deref().unwrap_or(&EMPTY)
    }

    pub fn version(&self) -> Option<u64> {
        self.version
    }

    pub fn expires_at_unix_ms(&self) -> Option<u64> {
        self.expires_at_unix_ms
    }

    pub fn remaining_ttl_ms_at(&self, now_ms: u64) -> Option<u64> {
        self.expires_at_unix_ms
            .map(|expires_at| expires_at.saturating_sub(now_ms))
    }

    pub fn is_stale(&self) -> bool {
        self.stale_window_remaining_ms.is_some()
    }

    pub fn stale_window_remaining_ms(&self) -> Option<u64> {
        self.stale_window_remaining_ms
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct BlobCachePut {
    pub bytes: Vec<u8>,
    pub content_metadata: BTreeMap<String, String>,
    pub tags: BTreeSet<String>,
    pub dependencies: BTreeSet<String>,
    pub policy: BlobCachePolicy,
}

impl BlobCachePut {
    pub fn new(bytes: impl Into<Vec<u8>>) -> Self {
        Self {
            bytes: bytes.into(),
            content_metadata: BTreeMap::new(),
            tags: BTreeSet::new(),
            dependencies: BTreeSet::new(),
            policy: BlobCachePolicy::default(),
        }
    }

    pub fn with_content_metadata(mut self, content_metadata: BTreeMap<String, String>) -> Self {
        self.content_metadata = content_metadata;
        self
    }

    pub fn with_tags(mut self, tags: impl IntoIterator<Item = impl Into<String>>) -> Self {
        self.tags = tags.into_iter().map(Into::into).collect();
        self
    }

    pub fn with_dependencies(
        mut self,
        dependencies: impl IntoIterator<Item = impl Into<String>>,
    ) -> Self {
        self.dependencies = dependencies.into_iter().map(Into::into).collect();
        self
    }

    pub fn with_policy(mut self, policy: BlobCachePolicy) -> Self {
        self.policy = policy;
        self
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum L1Admission {
    Always,
    Auto,
    Never,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CachePresence {
    Present,
    Absent,
    MaybePresent,
}

impl From<bool> for CachePresence {
    fn from(present: bool) -> Self {
        if present {
            CachePresence::Present
        } else {
            CachePresence::Absent
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BlobCachePolicy {
    ttl_ms: Option<u64>,
    expires_at_unix_ms: Option<u64>,
    max_blob_bytes: Option<usize>,
    l1_admission: L1Admission,
    priority: u8,
    version: Option<u64>,
    extended: ExtendedTtlPolicy,
}

impl Default for BlobCachePolicy {
    fn default() -> Self {
        Self {
            ttl_ms: None,
            expires_at_unix_ms: None,
            max_blob_bytes: None,
            l1_admission: L1Admission::Auto,
            priority: 128,
            version: None,
            extended: ExtendedTtlPolicy::off(),
        }
    }
}

impl BlobCachePolicy {
    pub fn ttl_ms(mut self, ttl_ms: u64) -> Self {
        self.ttl_ms = Some(ttl_ms);
        self
    }

    pub fn expires_at_unix_ms(mut self, expires_at_unix_ms: u64) -> Self {
        self.expires_at_unix_ms = Some(expires_at_unix_ms);
        self
    }

    pub fn max_blob_bytes(mut self, max_blob_bytes: usize) -> Self {
        self.max_blob_bytes = Some(max_blob_bytes);
        self
    }

    pub fn l1_admission(mut self, l1_admission: L1Admission) -> Self {
        self.l1_admission = l1_admission;
        self
    }

    pub fn priority(mut self, priority: u8) -> Self {
        self.priority = priority;
        self
    }

    pub fn version(mut self, version: u64) -> Self {
        self.version = Some(version);
        self
    }

    pub fn extended(mut self, extended: ExtendedTtlPolicy) -> Self {
        self.extended = extended;
        self
    }

    pub fn ttl_ms_value(&self) -> Option<u64> {
        self.ttl_ms
    }

    pub fn expires_at_unix_ms_value(&self) -> Option<u64> {
        self.expires_at_unix_ms
    }

    pub fn max_blob_bytes_value(&self) -> Option<usize> {
        self.max_blob_bytes
    }

    pub fn l1_admission_value(&self) -> L1Admission {
        self.l1_admission
    }

    pub fn priority_value(&self) -> u8 {
        self.priority
    }

    pub fn version_value(&self) -> Option<u64> {
        self.version
    }

    pub fn extended_value(&self) -> ExtendedTtlPolicy {
        self.extended
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct BlobCacheStats {
    pub(super) hits: u64,
    pub(super) misses: u64,
    pub(super) insertions: u64,
    pub(super) evictions: u64,
    pub(super) expirations: u64,
    pub(super) invalidations: u64,
    pub(super) namespace_flushes: u64,
    pub(super) version_mismatches: u64,
    pub(super) entries: usize,
    pub(super) bytes_in_use: usize,
    pub(super) l1_bytes_max: usize,
    pub(super) namespace_bytes_max: usize,
    pub(super) l2_bytes_in_use: u64,
    pub(super) l2_bytes_max: u64,
    pub(super) l2_full_rejections: u64,
    pub(super) l2_metadata_reads: u64,
    pub(super) l2_negative_skips: u64,
    pub(super) synopsis_metadata_reads: u64,
    pub(super) synopsis_bytes: u64,
    pub(super) namespaces: usize,
    pub(super) max_namespaces: usize,
    pub(super) promotion_queued: u64,
    pub(super) promotion_dropped: u64,
    pub(super) promotion_completed: u64,
    pub(super) promotion_queue_depth: usize,
    pub(super) l2_compression_original_bytes: u64,
    pub(super) l2_compression_stored_bytes: u64,
    pub(super) l2_compression_skipped_total: u64,
    pub(super) l2_bytes_saved_total: u64,
    pub(super) l1_stale_serves_total: u64,
    pub(super) l1_idle_evicts_total: u64,
}

impl BlobCacheStats {
    pub fn hits(&self) -> u64 {
        self.hits
    }

    pub fn misses(&self) -> u64 {
        self.misses
    }

    pub fn insertions(&self) -> u64 {
        self.insertions
    }

    pub fn evictions(&self) -> u64 {
        self.evictions
    }

    pub fn expirations(&self) -> u64 {
        self.expirations
    }

    pub fn invalidations(&self) -> u64 {
        self.invalidations
    }

    pub fn namespace_flushes(&self) -> u64 {
        self.namespace_flushes
    }

    pub fn version_mismatches(&self) -> u64 {
        self.version_mismatches
    }

    pub fn entries(&self) -> usize {
        self.entries
    }

    pub fn bytes_in_use(&self) -> u64 {
        self.bytes_in_use as u64
    }

    pub fn l1_bytes_max(&self) -> usize {
        self.l1_bytes_max
    }

    pub fn namespace_bytes_max(&self) -> usize {
        self.namespace_bytes_max
    }

    pub fn l2_bytes_in_use(&self) -> u64 {
        self.l2_bytes_in_use
    }

    pub fn l2_bytes_max(&self) -> u64 {
        self.l2_bytes_max
    }

    pub fn l2_full_rejections(&self) -> u64 {
        self.l2_full_rejections
    }

    pub fn l2_metadata_reads(&self) -> u64 {
        self.l2_metadata_reads
    }

    pub fn l2_negative_skips(&self) -> u64 {
        self.l2_negative_skips
    }

    pub fn synopsis_metadata_reads(&self) -> u64 {
        self.synopsis_metadata_reads
    }

    pub fn synopsis_bytes(&self) -> u64 {
        self.synopsis_bytes
    }

    pub fn namespaces(&self) -> usize {
        self.namespaces
    }

    pub fn max_namespaces(&self) -> usize {
        self.max_namespaces
    }

    pub fn promotion_queued(&self) -> u64 {
        self.promotion_queued
    }

    pub fn promotion_dropped(&self) -> u64 {
        self.promotion_dropped
    }

    pub fn promotion_completed(&self) -> u64 {
        self.promotion_completed
    }

    pub fn promotion_queue_depth(&self) -> usize {
        self.promotion_queue_depth
    }

    pub fn l2_compression_ratio_observed(&self) -> f64 {
        if self.l2_compression_stored_bytes == 0 {
            return 1.0;
        }
        self.l2_compression_original_bytes as f64 / self.l2_compression_stored_bytes as f64
    }

    pub fn l2_compression_skipped_total(&self) -> u64 {
        self.l2_compression_skipped_total
    }

    pub fn l2_bytes_saved_total(&self) -> u64 {
        self.l2_bytes_saved_total
    }

    pub fn l1_stale_serves_total(&self) -> u64 {
        self.l1_stale_serves_total
    }

    pub fn l1_idle_evicts_total(&self) -> u64 {
        self.l1_idle_evicts_total
    }
}

#[derive(Clone, Copy)]
enum IndexedKind {
    Tag,
    Dependency,
}

#[derive(Debug)]
struct AtomicStats {
    hits: AtomicU64,
    misses: AtomicU64,
    insertions: AtomicU64,
    evictions: AtomicU64,
    expirations: AtomicU64,
    invalidations: AtomicU64,
    namespace_flushes: AtomicU64,
    version_mismatches: AtomicU64,
    l2_full_rejections: AtomicU64,
    l1_stale_serves: AtomicU64,
    l1_idle_evicts: AtomicU64,
}

impl AtomicStats {
    fn new() -> Self {
        Self {
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
            insertions: AtomicU64::new(0),
            evictions: AtomicU64::new(0),
            expirations: AtomicU64::new(0),
            invalidations: AtomicU64::new(0),
            namespace_flushes: AtomicU64::new(0),
            version_mismatches: AtomicU64::new(0),
            l2_full_rejections: AtomicU64::new(0),
            l1_stale_serves: AtomicU64::new(0),
            l1_idle_evicts: AtomicU64::new(0),
        }
    }
}

pub struct BlobCache {
    config: BlobCacheConfig,
    internal_store: RwLock<Option<Arc<crate::storage::UnifiedStore>>>,
    shards: Vec<RwLock<Shard>>,
    namespaces: RwLock<HashSet<String>>,
    namespace_generations: RwLock<HashMap<String, u64>>,
    pending_namespace_fences: RwLock<HashSet<String>>,
    tag_index: RwLock<HashMap<ScopedLabel, HashSet<BlobCacheKey>>>,
    dependency_index: RwLock<HashMap<ScopedLabel, HashSet<BlobCacheKey>>>,
    l2: RwLock<Option<Arc<dyn BlobCacheL2Backend>>>,
    bytes_in_use: AtomicUsize,
    l1_target: AtomicUsize,
    namespace_bytes_in_use: RwLock<HashMap<String, usize>>,
    sweep_shard_cursor: AtomicUsize,
    namespace_flush_epoch: AtomicU64,
    namespace_reclaimed_epoch: AtomicU64,
    stats: AtomicStats,
    promotion_pool: OnceLock<Arc<AsyncPromotionPool>>,
}

const _: fn() = || {
    fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<BlobCache>();
};

impl BlobCache {
    pub fn new(config: BlobCacheConfig) -> Self {
        Self::try_new(config).expect("open blob-cache L2")
    }

    pub fn open_with_l2(config: BlobCacheConfig) -> Result<Self, CacheError> {
        Self::try_new(config)
    }

    pub fn open_with_internal_l2(
        config: BlobCacheConfig,
        store: Arc<crate::storage::UnifiedStore>,
    ) -> Result<Self, CacheError> {
        let l2 = (config.l2_bytes_max > 0)
            .then(|| StoreBlobCacheL2::open(Arc::clone(&store), config.l2_bytes_max))
            .transpose()?
            .map(|backend| Arc::new(backend) as Arc<dyn BlobCacheL2Backend>);
        let internal_store = l2.as_ref().map(|_| store);
        Self::with_backend(config, l2, internal_store)
    }

    fn try_new(config: BlobCacheConfig) -> Result<Self, CacheError> {
        let l2 = config
            .l2_path
            .clone()
            .map(|path| BlobCacheL2::open(path, config.l2_bytes_max))
            .transpose()?
            .map(|backend| Arc::new(backend) as Arc<dyn BlobCacheL2Backend>);
        Self::with_backend(config, l2, None)
    }

    fn with_backend(
        config: BlobCacheConfig,
        l2: Option<Arc<dyn BlobCacheL2Backend>>,
        internal_store: Option<Arc<crate::storage::UnifiedStore>>,
    ) -> Result<Self, CacheError> {
        let config = BlobCacheConfig {
            shard_count: config.shard_count.max(1),
            ..config
        };
        let shards = (0..config.shard_count)
            .map(|_| RwLock::new(Shard::new()))
            .collect();
        Ok(Self {
            l1_target: AtomicUsize::new(config.l1_bytes_max),
            config,
            internal_store: RwLock::new(internal_store),
            shards,
            namespaces: RwLock::new(HashSet::new()),
            namespace_generations: RwLock::new(HashMap::new()),
            pending_namespace_fences: RwLock::new(HashSet::new()),
            tag_index: RwLock::new(HashMap::new()),
            dependency_index: RwLock::new(HashMap::new()),
            l2: RwLock::new(l2),
            bytes_in_use: AtomicUsize::new(0),
            namespace_bytes_in_use: RwLock::new(HashMap::new()),
            sweep_shard_cursor: AtomicUsize::new(0),
            namespace_flush_epoch: AtomicU64::new(0),
            namespace_reclaimed_epoch: AtomicU64::new(0),
            stats: AtomicStats::new(),
            promotion_pool: OnceLock::new(),
        })
    }

    pub fn with_defaults() -> Self {
        Self::new(BlobCacheConfig::default())
    }

    pub fn l2_path(&self) -> Option<&std::path::Path> {
        self.config.l2_path.as_deref()
    }

    #[inline]
    fn l2_handle(&self) -> Option<Arc<dyn BlobCacheL2Backend>> {
        self.l2.read().as_ref().map(Arc::clone)
    }

    #[inline]
    fn internal_store_handle(&self) -> Option<Arc<crate::storage::UnifiedStore>> {
        self.internal_store.read().as_ref().map(Arc::clone)
    }

    pub(crate) fn detach_internal_l2(&self) {
        *self.l2.write() = None;
        *self.internal_store.write() = None;
        for shard in &self.shards {
            *shard.write() = Shard::new();
        }
        self.bytes_in_use.store(0, Ordering::Release);
        self.namespaces.write().clear();
        self.namespace_generations.write().clear();
        self.pending_namespace_fences.write().clear();
        self.tag_index.write().clear();
        self.dependency_index.write().clear();
        self.namespace_bytes_in_use.write().clear();
    }

    pub(crate) fn rebind_internal_l2(
        &self,
        store: Arc<crate::storage::UnifiedStore>,
    ) -> Result<(), CacheError> {
        let l2 = (self.config.l2_bytes_max > 0)
            .then(|| StoreBlobCacheL2::open(Arc::clone(&store), self.config.l2_bytes_max))
            .transpose()?
            .map(|backend| Arc::new(backend) as Arc<dyn BlobCacheL2Backend>);
        let internal_store = l2.as_ref().map(|_| store);
        *self.l2.write() = l2;
        *self.internal_store.write() = internal_store;
        Ok(())
    }

    pub fn put(
        &self,
        namespace: impl Into<String>,
        key: impl Into<String>,
        input: BlobCachePut,
    ) -> Result<(), CacheError> {
        self.put_at(namespace, key, input, unix_now_ms())
    }

    fn put_at(
        &self,
        namespace: impl Into<String>,
        key: impl Into<String>,
        input: BlobCachePut,
        now_ms: u64,
    ) -> Result<(), CacheError> {
        let namespace = namespace.into();
        let key = BlobCacheKey::new(namespace.clone(), key);
        self.validate_blob_size(input.bytes.len(), input.policy)?;
        self.validate_metadata(&input.content_metadata)?;
        let l2_backend = self.l2_handle();
        let compressed = if l2_backend.is_some() {
            Some(match self.config.l2_compression {
                L2Compression::Off => Compressed::Raw(input.bytes.clone()),
                L2Compression::On => {
                    let content_type = input
                        .content_metadata
                        .get("content-type")
                        .map(String::as_str);
                    L2BlobCompressor::compress(&input.bytes, content_type, &CompressOpts::default())
                        .map_err(|err| CacheError::L2Io(err.to_string()))?
                }
            })
        } else {
            None
        };
        let internal_store = self.internal_store_handle();
        let _publication = internal_store
            .as_ref()
            .map(|store| store.vault_publication_lock.lock());
        self.ensure_namespace(&namespace)?;
        let namespace_generation = self.current_generation(&namespace);
        let tags = input.tags.clone();
        let dependencies = input.dependencies.clone();

        let shard_idx = self.shard_index(&key);
        if l2_backend.is_some() {
            self.check_version(
                &self.shards[shard_idx].read(),
                &key,
                input.policy.version_value(),
                namespace_generation,
            )?;
        }
        let entry = Entry::new(
            input.bytes,
            input.content_metadata,
            input.tags,
            input.dependencies,
            input.policy,
            namespace_generation,
            now_ms,
            &namespace,
            &key.key,
        );
        let entry_charge = entry.l1_charge_bytes;
        #[cfg(test)]
        if let Some(hook) = PUT_PREPARED_HOOK.with(|slot| slot.borrow_mut().take()) {
            hook();
        }
        let mut shard = self.shards[shard_idx].write();
        self.check_version(
            &shard,
            &key,
            input.policy.version_value(),
            namespace_generation,
        )?;
        shard.clear_l2_hit_marker(&key);
        if let Some(l2) = l2_backend.as_ref() {
            let old_l2_size = l2.record_size(&key);
            let compressed = compressed.expect("L2 payload prepared before publication");
            match l2.put(&key, &entry, old_l2_size, compressed) {
                Ok(()) => {}
                Err(err @ CacheError::L2Full { .. }) => {
                    self.stats
                        .l2_full_rejections
                        .fetch_add(1, Ordering::Relaxed);
                    return Err(err);
                }
                Err(err) => return Err(err),
            }
        }
        let outcome = if matches!(input.policy.l1_admission_value(), L1Admission::Never) {
            let old_entry = shard.remove(&key);
            InsertOutcome {
                old_entry,
                admitted: false,
            }
        } else {
            shard.insert(key.clone(), entry)
        };
        let old_charge = outcome
            .old_entry
            .as_ref()
            .map_or(0, |entry| entry.l1_charge_bytes);
        let new_charge = if outcome.admitted { entry_charge } else { 0 };
        self.adjust_namespace_bytes(&namespace, old_charge, new_charge);
        if new_charge >= old_charge {
            self.bytes_in_use
                .fetch_add(new_charge - old_charge, Ordering::Relaxed);
        } else {
            self.bytes_in_use
                .fetch_sub(old_charge - new_charge, Ordering::Relaxed);
        }
        if let Some(old_entry) = outcome.old_entry.as_ref() {
            self.deindex_entry(&key, old_entry);
        }
        if outcome.admitted {
            self.index_entry(&key, &tags, &dependencies);
        }
        drop(shard);

        self.stats.insertions.fetch_add(1, Ordering::Relaxed);
        if outcome.admitted {
            self.evict_namespace_until_within_budget(&namespace, shard_idx);
            self.evict_until_within_budget(shard_idx);
        }
        Ok(())
    }

    pub fn get(&self, namespace: &str, key: &str) -> Option<BlobCacheHit> {
        self.get_at(namespace, key, unix_now_ms())
    }

    fn get_at(&self, namespace: &str, key: &str, now_ms: u64) -> Option<BlobCacheHit> {
        let namespace_generation = self.current_generation(namespace);
        let shard_idx = self.shard_index_parts(namespace, key);
        if let Some(hit) =
            self.shards[shard_idx]
                .read()
                .shared_hit(namespace, key, now_ms, namespace_generation)
        {
            self.stats.hits.fetch_add(1, Ordering::Relaxed);
            return Some(hit);
        }
        let mut shard = self.shards[shard_idx].write();
        match shard.get_by_parts(namespace, key, now_ms, namespace_generation) {
            Lookup::Hit(hit) => {
                self.stats.hits.fetch_add(1, Ordering::Relaxed);
                if hit.is_stale() {
                    self.stats.l1_stale_serves.fetch_add(1, Ordering::Relaxed);
                }
                Some(hit)
            }
            Lookup::Expired(entry) => {
                let cache_key = BlobCacheKey::new(namespace, key);
                self.record_removed_entry(&cache_key, &entry);
                drop(shard);
                if let Some(l2) = self.l2_handle() {
                    l2.delete_key(&cache_key);
                }
                self.stats.expirations.fetch_add(1, Ordering::Relaxed);
                self.stats.misses.fetch_add(1, Ordering::Relaxed);
                None
            }
            Lookup::IdleEvicted(entry) => {
                let cache_key = BlobCacheKey::new(namespace, key);
                self.record_removed_entry(&cache_key, &entry);
                drop(shard);
                if let Some(l2) = self.l2_handle() {
                    l2.delete_key(&cache_key);
                }
                self.stats.expirations.fetch_add(1, Ordering::Relaxed);
                self.stats.l1_idle_evicts.fetch_add(1, Ordering::Relaxed);
                self.stats.misses.fetch_add(1, Ordering::Relaxed);
                None
            }
            Lookup::Stale(entry) => {
                let cache_key = BlobCacheKey::new(namespace, key);
                self.record_removed_entry(&cache_key, &entry);
                drop(shard);
                self.stats.misses.fetch_add(1, Ordering::Relaxed);
                None
            }
            Lookup::Miss => {
                drop(shard);
                let cache_key = BlobCacheKey::new(namespace, key);
                if let Some(pool) = self.promotion_pool.get() {
                    if let Some(l2) = self.l2_handle() {
                        if let Some(entry) = l2.get(&cache_key, now_ms, namespace_generation) {
                            let hit = entry.hit();
                            if self.should_promote_l2_hit(&cache_key, shard_idx, &entry) {
                                drop(entry);
                                let request = PromotionRequest {
                                    namespace: cache_key.namespace.clone(),
                                    key: cache_key.key.clone(),
                                    bytes: Arc::clone(hit.bytes()),
                                    policy: BlobCachePolicy::default(),
                                };
                                let _ = pool.schedule(request);
                            }
                            self.stats.hits.fetch_add(1, Ordering::Relaxed);
                            return Some(hit);
                        }
                    }
                    self.stats.misses.fetch_add(1, Ordering::Relaxed);
                    return None;
                }
                if let Some(hit) =
                    self.rehydrate_l2_entry(&cache_key, now_ms, namespace_generation, shard_idx)
                {
                    self.stats.hits.fetch_add(1, Ordering::Relaxed);
                    return Some(hit);
                }
                self.stats.misses.fetch_add(1, Ordering::Relaxed);
                None
            }
            Lookup::Present => unreachable!("get cannot return presence-only lookup"),
        }
    }

    pub fn exists(&self, namespace: &str, key: &str) -> CachePresence {
        self.exists_at(namespace, key, unix_now_ms())
    }

    pub fn expire(&self, namespace: &str, key: &str, ttl_ms: u64) -> Result<bool, CacheError> {
        let now_ms = unix_now_ms();
        self.update_expiry(namespace, key, Some(now_ms.saturating_add(ttl_ms)), now_ms)
    }

    pub fn expire_at(
        &self,
        namespace: &str,
        key: &str,
        expires_at_unix_ms: u64,
    ) -> Result<bool, CacheError> {
        self.update_expiry(namespace, key, Some(expires_at_unix_ms), unix_now_ms())
    }

    pub fn persist(&self, namespace: &str, key: &str) -> Result<bool, CacheError> {
        self.update_expiry(namespace, key, None, unix_now_ms())
    }

    fn update_expiry(
        &self,
        namespace: &str,
        key: &str,
        expires_at_unix_ms: Option<u64>,
        now_ms: u64,
    ) -> Result<bool, CacheError> {
        let internal_store = self.internal_store_handle();
        let _publication = internal_store
            .as_ref()
            .map(|store| store.vault_publication_lock.lock());
        if !self.namespace_exists(namespace) {
            return Ok(false);
        }
        let cache_key = BlobCacheKey::new(namespace, key);
        let namespace_generation = self.current_generation(namespace);
        let shard_index = self.shard_index(&cache_key);
        let mut shard = self.shards[shard_index].write();
        let l1_live = shard.can_update_expiry(&cache_key, now_ms, namespace_generation);
        let l2_updated = match self.l2_handle() {
            Some(l2) => {
                l2.update_expiry(&cache_key, namespace_generation, now_ms, expires_at_unix_ms)?
            }
            None => false,
        };
        if l1_live {
            shard.update_expiry(&cache_key, expires_at_unix_ms, now_ms);
        }
        Ok(l1_live || l2_updated)
    }

    fn exists_at(&self, namespace: &str, key: &str, now_ms: u64) -> CachePresence {
        let namespace_generation = self.current_generation(namespace);
        let shard_idx = self.shard_index_parts(namespace, key);
        let mut shard = self.shards[shard_idx].write();
        match shard.contains_by_parts(namespace, key, now_ms, namespace_generation) {
            Lookup::Present => {
                self.stats.hits.fetch_add(1, Ordering::Relaxed);
                CachePresence::Present
            }
            Lookup::Expired(entry) => {
                let cache_key = BlobCacheKey::new(namespace, key);
                self.record_removed_entry(&cache_key, &entry);
                drop(shard);
                if let Some(l2) = self.l2_handle() {
                    l2.delete_key(&cache_key);
                }
                self.stats.expirations.fetch_add(1, Ordering::Relaxed);
                self.stats.misses.fetch_add(1, Ordering::Relaxed);
                CachePresence::Absent
            }
            Lookup::IdleEvicted(entry) => {
                let cache_key = BlobCacheKey::new(namespace, key);
                self.record_removed_entry(&cache_key, &entry);
                drop(shard);
                if let Some(l2) = self.l2_handle() {
                    l2.delete_key(&cache_key);
                }
                self.stats.expirations.fetch_add(1, Ordering::Relaxed);
                self.stats.l1_idle_evicts.fetch_add(1, Ordering::Relaxed);
                self.stats.misses.fetch_add(1, Ordering::Relaxed);
                CachePresence::Absent
            }
            Lookup::Stale(entry) => {
                let cache_key = BlobCacheKey::new(namespace, key);
                self.record_removed_entry(&cache_key, &entry);
                drop(shard);
                self.stats.misses.fetch_add(1, Ordering::Relaxed);
                CachePresence::Absent
            }
            Lookup::Miss => {
                drop(shard);
                let Some(l2) = self.l2_handle() else {
                    self.stats.misses.fetch_add(1, Ordering::Relaxed);
                    return CachePresence::Absent;
                };
                if l2.synopsis_may_contain(namespace, key) {
                    self.stats.hits.fetch_add(1, Ordering::Relaxed);
                    CachePresence::MaybePresent
                } else {
                    self.stats.misses.fetch_add(1, Ordering::Relaxed);
                    CachePresence::Absent
                }
            }
            Lookup::Hit(_) => unreachable!("exists cannot return a hit payload"),
        }
    }

    pub fn invalidate_key(&self, namespace: &str, key: &str) -> usize {
        let internal_store = self.internal_store_handle();
        let _publication = internal_store
            .as_ref()
            .map(|store| store.vault_publication_lock.lock());
        if !self.namespace_exists(namespace) {
            return 0;
        }
        let cache_key = BlobCacheKey::new(namespace, key);
        let shard_idx = self.shard_index(&cache_key);
        let mut shard = self.shards[shard_idx].write();
        let removed = shard.remove(&cache_key);

        if let Some(entry) = removed {
            self.record_invalidated_entry(&cache_key, &entry);
            drop(shard);
            1
        } else {
            drop(shard);
            self.l2_handle()
                .and_then(|l2| l2.delete_key(&cache_key))
                .map(|_| {
                    self.stats.invalidations.fetch_add(1, Ordering::Relaxed);
                    1
                })
                .unwrap_or(0)
        }
    }

    pub fn invalidate_prefix(&self, namespace: &str, prefix: &str) -> usize {
        let internal_store = self.internal_store_handle();
        let _publication = internal_store
            .as_ref()
            .map(|store| store.vault_publication_lock.lock());
        if !self.namespace_exists(namespace) {
            return 0;
        }

        let mut count = 0usize;
        for shard in &self.shards {
            let mut shard = shard.write();
            let keys = shard
                .keys_matching(|key| key.namespace == namespace && key.key.starts_with(prefix));
            for key in keys {
                if let Some(entry) = shard.remove(&key) {
                    self.record_invalidated_entry(&key, &entry);
                    count += 1;
                }
            }
        }

        let l2_count = self
            .l2_handle()
            .map_or(0, |l2| l2.delete_prefix(namespace, prefix));
        if l2_count > count {
            self.stats
                .invalidations
                .fetch_add((l2_count - count) as u64, Ordering::Relaxed);
        }
        count.max(l2_count)
    }

    pub fn invalidate_tags(&self, namespace: &str, tags: &[&str]) -> usize {
        self.invalidate_indexed_many(namespace, tags, IndexedKind::Tag)
    }

    pub fn invalidate_dependencies(&self, namespace: &str, dependencies: &[&str]) -> usize {
        self.invalidate_indexed_many(namespace, dependencies, IndexedKind::Dependency)
    }

    #[deprecated(
        since = "0.1.0",
        note = "use `invalidate_tags(namespace, &[tag])` for batched callers"
    )]
    pub fn invalidate_tag(&self, namespace: &str, tag: &str) -> usize {
        self.invalidate_indexed_many(namespace, &[tag], IndexedKind::Tag)
    }

    #[deprecated(
        since = "0.1.0",
        note = "use `invalidate_dependencies(namespace, &[dependency])` for batched callers"
    )]
    pub fn invalidate_dependency(&self, namespace: &str, dependency: &str) -> usize {
        self.invalidate_indexed_many(namespace, &[dependency], IndexedKind::Dependency)
    }

    pub fn invalidate_namespace(&self, namespace: &str) -> bool {
        match self.try_invalidate_namespace(namespace) {
            Ok(flushed) => flushed,
            Err(error) => {
                tracing::error!(
                    namespace,
                    ?error,
                    "failed to persist cache namespace generation"
                );
                false
            }
        }
    }

    pub(crate) fn invalidate_namespace_in_memory(&self, namespace: &str) {
        if !self.namespace_exists(namespace) {
            return;
        }
        let current = self.current_generation(namespace);
        let mut generations = self.namespace_generations.write();
        let generation = generations.entry(namespace.to_string()).or_insert(current);
        *generation = generation.saturating_add(1);
        self.pending_namespace_fences
            .write()
            .insert(namespace.to_string());
        self.namespace_flush_epoch.fetch_add(1, Ordering::Release);
    }

    pub(crate) fn try_invalidate_namespace(&self, namespace: &str) -> Result<bool, CacheError> {
        if !self.namespace_exists(namespace)
            && !self.pending_namespace_fences.read().contains(namespace)
        {
            return Ok(false);
        }
        let internal_store = self.internal_store_handle();
        let _publication = internal_store
            .as_ref()
            .map(|store| store.vault_publication_lock.lock());
        if !self.namespace_exists(namespace)
            && !self.pending_namespace_fences.read().contains(namespace)
        {
            return Ok(false);
        }
        let current = self.current_generation(namespace);
        let mut generations = self.namespace_generations.write();
        let generation = generations.entry(namespace.to_string()).or_insert(current);
        *generation = generation.saturating_add(1);
        self.namespace_flush_epoch.fetch_add(1, Ordering::Release);
        let persisted = if let Some(l2) = self.l2_handle() {
            l2.invalidate_namespace(namespace, *generation)
        } else {
            Ok(())
        };
        if persisted.is_ok() {
            self.pending_namespace_fences.write().remove(namespace);
        }
        self.stats.namespace_flushes.fetch_add(1, Ordering::Relaxed);
        persisted.map(|()| true)
    }

    pub fn ram_bytes_in_use(&self) -> u64 {
        let l1 = self.bytes_in_use.load(Ordering::Relaxed) as u64;
        let l2 = self
            .l2_handle()
            .map_or(0, |l2| l2.resident_metadata_bytes());
        l1.saturating_add(l2)
    }

    pub fn stats(&self) -> BlobCacheStats {
        let l2 = self.l2_handle();
        BlobCacheStats {
            hits: self.stats.hits.load(Ordering::Relaxed),
            misses: self.stats.misses.load(Ordering::Relaxed),
            insertions: self.stats.insertions.load(Ordering::Relaxed),
            evictions: self.stats.evictions.load(Ordering::Relaxed),
            expirations: self.stats.expirations.load(Ordering::Relaxed),
            invalidations: self.stats.invalidations.load(Ordering::Relaxed),
            namespace_flushes: self.stats.namespace_flushes.load(Ordering::Relaxed),
            version_mismatches: self.stats.version_mismatches.load(Ordering::Relaxed),
            entries: self.shards.iter().map(|shard| shard.read().len()).sum(),
            bytes_in_use: self.bytes_in_use.load(Ordering::Relaxed),
            l1_bytes_max: self.config.l1_bytes_max,
            namespace_bytes_max: self.config.namespace_bytes_max,
            l2_bytes_in_use: l2.as_ref().map_or(0, |l2| l2.stats_bytes_in_use()),
            l2_bytes_max: self.config.l2_bytes_max,
            l2_full_rejections: self.stats.l2_full_rejections.load(Ordering::Relaxed),
            l2_metadata_reads: l2.as_ref().map_or(0, |l2| l2.stats_metadata_reads()),
            l2_negative_skips: l2.as_ref().map_or(0, |l2| l2.stats_negative_skips()),
            synopsis_metadata_reads: l2
                .as_ref()
                .map_or(0, |l2| l2.stats_synopsis_metadata_reads()),
            synopsis_bytes: l2.as_ref().map_or(0, |l2| l2.stats_synopsis_bytes()),
            namespaces: self.namespaces.read().len(),
            max_namespaces: self.config.max_namespaces,
            promotion_queued: self
                .promotion_pool
                .get()
                .map_or(0, |p| p.metrics().queued_total),
            promotion_dropped: self
                .promotion_pool
                .get()
                .map_or(0, |p| p.metrics().dropped_total),
            promotion_completed: self
                .promotion_pool
                .get()
                .map_or(0, |p| p.metrics().completed_total),
            promotion_queue_depth: self
                .promotion_pool
                .get()
                .map_or(0, |p| p.metrics().queue_depth),
            l2_compression_original_bytes: l2
                .as_ref()
                .map_or(0, |l2| l2.stats_compression_original_bytes()),
            l2_compression_stored_bytes: l2
                .as_ref()
                .map_or(0, |l2| l2.stats_compression_stored_bytes()),
            l2_compression_skipped_total: l2
                .as_ref()
                .map_or(0, |l2| l2.stats_compression_skipped_total()),
            l2_bytes_saved_total: l2.as_ref().map_or(0, |l2| l2.stats_bytes_saved_total()),
            l1_stale_serves_total: self.stats.l1_stale_serves.load(Ordering::Relaxed),
            l1_idle_evicts_total: self.stats.l1_idle_evicts.load(Ordering::Relaxed),
        }
    }

    pub(crate) fn sweep_expired_l1(
        &self,
        entries_limit: Option<usize>,
        millis_limit: Option<u32>,
    ) -> BlobCacheSweepOutcome {
        let internal_store = self.internal_store_handle();
        let _publication = internal_store
            .as_ref()
            .map(|store| store.vault_publication_lock.lock());
        let started = Instant::now();
        let time_limit = millis_limit.map(|millis| Duration::from_millis(u64::from(millis)));
        let now_ms = unix_now_ms();
        let hard_entries_limit = entries_limit.unwrap_or(usize::MAX);
        let shard_count = self.shards.len();
        let first_shard = self.sweep_shard_cursor.fetch_add(1, Ordering::Relaxed) % shard_count;
        let flush_epoch = self.namespace_flush_epoch.load(Ordering::Acquire);
        let stale_cleanup_pending =
            self.namespace_reclaimed_epoch.load(Ordering::Acquire) < flush_epoch;
        let mut outcome = BlobCacheSweepOutcome::default();
        let mut completed_all_shards = true;

        for offset in 0..shard_count {
            if outcome.entries_scanned >= hard_entries_limit
                || time_limit.is_some_and(|limit| started.elapsed() >= limit)
            {
                completed_all_shards = false;
                break;
            }
            let shard_index = (first_shard + offset) % shard_count;
            let mut shard = self.shards[shard_index].write();
            #[cfg(test)]
            if let Some(locked) = SWEEP_LOCKED_HOOK.take() {
                locked(shard_index);
            }
            let sweep = shard.sweep_expired(
                now_ms,
                hard_entries_limit - outcome.entries_scanned,
                started,
                time_limit,
            );
            completed_all_shards &= sweep.completed_cycle;
            self.record_sweep(sweep, &mut outcome);

            if stale_cleanup_pending
                && outcome.entries_scanned < hard_entries_limit
                && time_limit.is_none_or(|limit| started.elapsed() < limit)
            {
                let namespace_generations = self.namespace_generations.read();
                let stale_sweep = shard.sweep_stale_generations(
                    &namespace_generations,
                    flush_epoch,
                    hard_entries_limit - outcome.entries_scanned,
                    started,
                    time_limit,
                );
                completed_all_shards &= stale_sweep.completed_cycle;
                self.record_sweep(stale_sweep, &mut outcome);
            }
            drop(shard);
        }

        if stale_cleanup_pending
            && self
                .shards
                .iter()
                .all(|shard| shard.read().stale_cleanup_completed(flush_epoch))
        {
            self.namespace_reclaimed_epoch
                .fetch_max(flush_epoch, Ordering::Release);
        }

        if outcome.expirations > 0 {
            let expirations = u64::try_from(outcome.expirations).unwrap_or(u64::MAX);
            self.stats
                .expirations
                .fetch_add(expirations, Ordering::Relaxed);
        }
        outcome.completed = completed_all_shards;
        outcome.elapsed_ms = u32::try_from(started.elapsed().as_millis()).unwrap_or(u32::MAX);
        outcome
    }

    pub(crate) fn sweep_expired_l2(
        &self,
        entries_limit: usize,
        millis_limit: Option<u32>,
    ) -> BlobCacheSweepOutcome {
        let internal_store = self.internal_store_handle();
        let _publication = internal_store
            .as_ref()
            .map(|store| store.vault_publication_lock.lock());
        let Some(l2) = self.l2_handle() else {
            return BlobCacheSweepOutcome {
                completed: true,
                ..BlobCacheSweepOutcome::default()
            };
        };
        let outcome = l2.sweep_expired(unix_now_ms(), entries_limit, millis_limit);
        if outcome.expirations > 0 {
            self.stats.expirations.fetch_add(
                u64::try_from(outcome.expirations).unwrap_or(u64::MAX),
                Ordering::Relaxed,
            );
        }
        outcome
    }

    fn record_sweep(&self, sweep: ShardSweep, outcome: &mut BlobCacheSweepOutcome) {
        let l2 = self.l2_handle();
        for (key, entry, _) in &sweep.removed {
            self.record_removed_entry(key, entry);
            if let Some(l2) = l2.as_ref() {
                l2.delete_key(key);
            }
        }
        outcome.entries_scanned += sweep.entries_scanned;
        for (namespace, scanned) in sweep.scanned_by_namespace {
            outcome
                .by_namespace
                .entry(namespace)
                .or_default()
                .entries_scanned += scanned;
        }
        for (key, entry, expired) in sweep.removed {
            let entry_charge_bytes = u64::try_from(entry.l1_charge_bytes).unwrap_or(u64::MAX);
            let namespace_stats = outcome
                .by_namespace
                .entry(key.namespace.clone())
                .or_default();
            namespace_stats.entries_evicted += 1;
            namespace_stats.bytes_reclaimed = namespace_stats
                .bytes_reclaimed
                .saturating_add(entry_charge_bytes);
            outcome.entries_evicted += 1;
            outcome.expirations += usize::from(expired);
            outcome.bytes_reclaimed = outcome.bytes_reclaimed.saturating_add(entry_charge_bytes);
        }
    }

    pub fn enable_async_promotion(self: &Arc<Self>, opts: PoolOpts) -> Arc<AsyncPromotionPool> {
        let weak: Weak<Self> = Arc::downgrade(self);
        let executor: PromotionExecutor = Arc::new(move |req| {
            let Some(cache) = weak.upgrade() else {
                return Ok(());
            };
            cache.promote_from_l2(&req)
        });
        let pool = AsyncPromotionPool::new_with_executor(opts, executor);
        match self.promotion_pool.set(Arc::clone(&pool)) {
            Ok(()) => pool,
            Err(losing_pool) => {
                losing_pool.shutdown();
                Arc::clone(
                    self.promotion_pool
                        .get()
                        .expect("OnceLock set+get inconsistency"),
                )
            }
        }
    }

    pub fn shutdown_async_promotion(&self) {
        if let Some(pool) = self.promotion_pool.get() {
            Arc::clone(pool).shutdown();
        }
    }

    #[cfg(test)]
    fn promotion_pool_handle(&self) -> Option<Arc<AsyncPromotionPool>> {
        self.promotion_pool.get().cloned()
    }

    #[cfg(test)]
    fn enable_async_promotion_with_executor(
        self: &Arc<Self>,
        opts: PoolOpts,
        executor: PromotionExecutor,
    ) -> Arc<AsyncPromotionPool> {
        let pool = AsyncPromotionPool::new_with_executor(opts, executor);
        let _ = self.promotion_pool.set(Arc::clone(&pool));
        pool
    }

    pub fn config(&self) -> &BlobCacheConfig {
        &self.config
    }

    #[cfg(test)]
    fn inject_l2_fault_after_blob_write_once(&self) {
        self.l2_handle()
            .expect("L2 enabled")
            .inject_fault_after_blob_write_once();
    }

    #[cfg(test)]
    fn inject_l2_synopsis_maybe_present(&self, namespace: &str, key: &str) {
        self.l2_handle()
            .expect("L2 enabled")
            .inject_synopsis_maybe_present(namespace, key);
    }

    #[cfg(test)]
    fn inject_l2_v1_entry(
        &self,
        namespace: &str,
        key: &str,
        payload: &[u8],
    ) -> Result<(), CacheError> {
        let l2 = self.l2_handle().expect("L2 enabled");
        let cache_key = BlobCacheKey::new(namespace, key);
        l2.inject_v1_entry(&cache_key, payload)
    }

    fn validate_blob_size(&self, size: usize, policy: BlobCachePolicy) -> Result<(), CacheError> {
        let max = policy
            .max_blob_bytes_value()
            .unwrap_or(self.config.l1_bytes_max);
        if size > max {
            Err(CacheError::BlobTooLarge { size, max })
        } else {
            Ok(())
        }
    }

    fn validate_metadata(&self, metadata: &BTreeMap<String, String>) -> Result<(), CacheError> {
        let keys = metadata.len();
        let bytes = metadata
            .iter()
            .map(|(key, value)| key.len() + value.len())
            .sum::<usize>();
        if keys > self.config.content_metadata_keys_max
            || bytes > self.config.content_metadata_bytes_max
        {
            Err(CacheError::MetadataTooLarge {
                keys,
                bytes,
                max_keys: self.config.content_metadata_keys_max,
                max_bytes: self.config.content_metadata_bytes_max,
            })
        } else {
            Ok(())
        }
    }

    fn rehydrate_l2_entry(
        &self,
        key: &BlobCacheKey,
        now_ms: u64,
        namespace_generation: u64,
        shard_idx: usize,
    ) -> Option<BlobCacheHit> {
        let l2 = self.l2_handle()?;
        let epoch = l2.publication_epoch();
        let entry = l2.get(key, now_ms, namespace_generation)?;
        let hit = entry.hit();
        if self.should_promote_l2_hit(key, shard_idx, &entry) {
            self.do_l1_promotion_sync(key, entry, shard_idx, &l2, epoch);
        }
        Some(hit)
    }

    fn fits_l1(&self, entry: &Entry) -> bool {
        entry.l1_charge_bytes
            <= self
                .l1_target
                .load(Ordering::Relaxed)
                .min(self.config.namespace_bytes_max)
    }

    fn should_promote_l2_hit(&self, key: &BlobCacheKey, shard_idx: usize, entry: &Entry) -> bool {
        if !self.fits_l1(entry) {
            return false;
        }
        match self.config.l2_promotion_policy {
            L2PromotionPolicy::Immediate => true,
            L2PromotionPolicy::OnSecondHit => self.shards[shard_idx]
                .write()
                .l2_hit_should_promote_on_second_hit(key),
        }
    }

    fn do_l1_promotion_sync(
        &self,
        key: &BlobCacheKey,
        entry: Entry,
        shard_idx: usize,
        source: &Arc<dyn BlobCacheL2Backend>,
        epoch: u64,
    ) {
        #[cfg(test)]
        if let Some(hook) = PROMOTION_DECODED_HOOK.with(|slot| slot.borrow_mut().take()) {
            hook();
        }
        let backend = self.l2.read();
        if backend
            .as_ref()
            .is_none_or(|current| !Arc::ptr_eq(current, source))
        {
            return;
        }
        let store = self.internal_store_handle();
        let publication = if let Some(store) = &store {
            let Some(guard) = store.vault_publication_lock.try_lock() else {
                return;
            };
            if source.publication_epoch() != epoch {
                return;
            }
            Some(guard)
        } else {
            None
        };
        let entry_charge = entry.l1_charge_bytes;
        let mut shard = self.shards[shard_idx].write();
        let outcome = shard.insert(key.clone(), entry);
        let old_charge = outcome
            .old_entry
            .as_ref()
            .map_or(0, |entry| entry.l1_charge_bytes);
        self.adjust_namespace_bytes(&key.namespace, old_charge, entry_charge);
        if entry_charge >= old_charge {
            self.bytes_in_use
                .fetch_add(entry_charge - old_charge, Ordering::Relaxed);
        } else {
            self.bytes_in_use
                .fetch_sub(old_charge - entry_charge, Ordering::Relaxed);
        }
        drop(shard);
        drop(publication);
        drop(backend);
        self.evict_namespace_until_within_budget(&key.namespace, shard_idx);
        self.evict_until_within_budget(shard_idx);
    }

    fn promote_from_l2(&self, req: &PromotionRequest) -> Result<(), String> {
        let l2 = self
            .l2_handle()
            .ok_or_else(|| "promotion executor invoked without L2 configured".to_string())?;
        let cache_key = BlobCacheKey::new(req.namespace.as_str(), req.key.as_str());
        let now_ms = unix_now_ms();
        let namespace_generation = self.current_generation(req.namespace.as_str());
        let epoch = l2.publication_epoch();
        if let Some(entry) = l2.get(&cache_key, now_ms, namespace_generation) {
            if !self.fits_l1(&entry) {
                return Ok(());
            }
            let shard_idx = self.shard_index(&cache_key);
            self.do_l1_promotion_sync(&cache_key, entry, shard_idx, &l2, epoch);
        }
        Ok(())
    }

    fn ensure_namespace(&self, namespace: &str) -> Result<(), CacheError> {
        {
            let namespaces = self.namespaces.read();
            if namespaces.contains(namespace) {
                return Ok(());
            }
        }
        let generation = self.current_generation(namespace);
        let mut namespaces = self.namespaces.write();
        if namespaces.contains(namespace) {
            return Ok(());
        }
        if namespaces.len() >= self.config.max_namespaces {
            return Err(CacheError::TooManyNamespaces {
                max: self.config.max_namespaces,
            });
        }
        namespaces.insert(namespace.to_string());
        self.namespace_generations
            .write()
            .entry(namespace.to_string())
            .or_insert(generation);
        self.namespace_bytes_in_use
            .write()
            .entry(namespace.to_string())
            .or_insert(0);
        Ok(())
    }

    pub(crate) fn namespace_exists(&self, namespace: &str) -> bool {
        self.namespaces.read().contains(namespace)
            || self
                .l2_handle()
                .is_some_and(|l2| l2.has_namespace(namespace))
    }

    pub(crate) fn current_generation(&self, namespace: &str) -> u64 {
        if let Some(generation) = self.namespace_generations.read().get(namespace).copied() {
            return generation;
        }
        let Some(generation) = self
            .l2_handle()
            .and_then(|l2| l2.namespace_generation(namespace))
        else {
            return self
                .namespace_generations
                .read()
                .get(namespace)
                .copied()
                .unwrap_or(0);
        };
        let mut generations = self.namespace_generations.write();
        if let Some(current) = generations.get(namespace) {
            *current
        } else if generations.len() < self.config.max_namespaces {
            *generations
                .entry(namespace.to_string())
                .or_insert(generation)
        } else {
            generation
        }
    }

    fn index_entry(
        &self,
        key: &BlobCacheKey,
        tags: &BTreeSet<String>,
        dependencies: &BTreeSet<String>,
    ) {
        if !tags.is_empty() {
            let mut index = self.tag_index.write();
            for tag in tags {
                index
                    .entry(ScopedLabel::new(key.namespace.as_str(), tag.as_str()))
                    .or_default()
                    .insert(key.clone());
            }
        }
        if !dependencies.is_empty() {
            let mut index = self.dependency_index.write();
            for dependency in dependencies {
                index
                    .entry(ScopedLabel::new(
                        key.namespace.as_str(),
                        dependency.as_str(),
                    ))
                    .or_default()
                    .insert(key.clone());
            }
        }
    }

    fn deindex_entry(&self, key: &BlobCacheKey, entry: &Entry) {
        Self::remove_indexed_labels(&self.tag_index, key, &entry.tags);
        Self::remove_indexed_labels(&self.dependency_index, key, &entry.dependencies);
    }

    fn remove_indexed_labels(
        index: &RwLock<HashMap<ScopedLabel, HashSet<BlobCacheKey>>>,
        key: &BlobCacheKey,
        labels: &BTreeSet<String>,
    ) {
        if labels.is_empty() {
            return;
        }
        let mut index = index.write();
        for label in labels {
            let scoped = ScopedLabel::new(key.namespace.as_str(), label.as_str());
            let should_remove = if let Some(keys) = index.get_mut(&scoped) {
                keys.remove(key);
                keys.is_empty()
            } else {
                false
            };
            if should_remove {
                index.remove(&scoped);
            }
        }
    }

    fn record_removed_entry(&self, key: &BlobCacheKey, entry: &Entry) {
        self.bytes_in_use
            .fetch_sub(entry.l1_charge_bytes, Ordering::Relaxed);
        self.adjust_namespace_bytes(&key.namespace, entry.l1_charge_bytes, 0);
        self.deindex_entry(key, entry);
    }

    fn record_invalidated_entry(&self, key: &BlobCacheKey, entry: &Entry) {
        self.record_removed_entry(key, entry);
        if let Some(l2) = self.l2_handle() {
            l2.delete_key(key);
        }
        self.stats.invalidations.fetch_add(1, Ordering::Relaxed);
    }

    fn invalidate_indexed_many(
        &self,
        namespace: &str,
        labels: &[&str],
        kind: IndexedKind,
    ) -> usize {
        let internal_store = self.internal_store_handle();
        let _publication = internal_store
            .as_ref()
            .map(|store| store.vault_publication_lock.lock());
        if labels.is_empty() || !self.namespace_exists(namespace) {
            return 0;
        }

        let mut candidates: HashMap<BlobCacheKey, HashSet<String>> = HashMap::new();
        {
            let index = match kind {
                IndexedKind::Tag => self.tag_index.read(),
                IndexedKind::Dependency => self.dependency_index.read(),
            };
            for label in labels {
                let scoped = ScopedLabel::new(namespace, *label);
                if let Some(keys) = index.get(&scoped) {
                    for key in keys {
                        candidates
                            .entry(key.clone())
                            .or_default()
                            .insert((*label).to_string());
                    }
                }
            }
        }

        let mut by_shard: HashMap<usize, Vec<(BlobCacheKey, HashSet<String>)>> = HashMap::new();
        for (key, matched_labels) in candidates {
            let shard_idx = self.shard_index(&key);
            by_shard
                .entry(shard_idx)
                .or_default()
                .push((key, matched_labels));
        }

        let mut count = 0usize;
        for (shard_idx, keys) in by_shard {
            let mut shard = self.shards[shard_idx].write();
            for (key, matched_labels) in keys {
                let still_matches = match kind {
                    IndexedKind::Tag => shard.entry_has_any_tag(&key, &matched_labels),
                    IndexedKind::Dependency => {
                        shard.entry_has_any_dependency(&key, &matched_labels)
                    }
                };
                if still_matches {
                    if let Some(entry) = shard.remove(&key) {
                        self.record_invalidated_entry(&key, &entry);
                        count += 1;
                    }
                }
            }
        }
        let l2_count = self
            .l2_handle()
            .map_or(0, |l2| l2.delete_namespace(namespace));
        if l2_count > 0 {
            self.stats
                .invalidations
                .fetch_add(l2_count as u64, Ordering::Relaxed);
        }
        count.saturating_add(l2_count)
    }

    fn shard_index(&self, key: &BlobCacheKey) -> usize {
        self.shard_index_parts(&key.namespace, &key.key)
    }

    fn shard_index_parts(&self, namespace: &str, key: &str) -> usize {
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        namespace.hash(&mut hasher);
        key.hash(&mut hasher);
        (hasher.finish() as usize) % self.shards.len()
    }

    fn check_version(
        &self,
        shard: &Shard,
        key: &BlobCacheKey,
        attempted: Option<u64>,
        namespace_generation: u64,
    ) -> Result<(), CacheError> {
        let Some(attempted) = attempted else {
            return Ok(());
        };
        let Some(existing) = shard.existing_version(key, namespace_generation) else {
            return Ok(());
        };
        if existing >= attempted {
            self.stats
                .version_mismatches
                .fetch_add(1, Ordering::Relaxed);
            Err(CacheError::VersionMismatch {
                existing,
                attempted,
            })
        } else {
            Ok(())
        }
    }

    pub(crate) fn retarget_l1(&self, bytes: usize) {
        let target = bytes.min(self.config.l1_bytes_max);
        self.l1_target.store(target, Ordering::Relaxed);
        self.evict_to_target(0, 256);
    }

    fn evict_until_within_budget(&self, preferred_start: usize) {
        self.evict_to_target(preferred_start, 2);
    }

    fn evict_to_target(&self, preferred_start: usize, mut remaining: usize) {
        loop {
            let used = self.bytes_in_use.load(Ordering::Relaxed);
            if used <= self.l1_target.load(Ordering::Relaxed)
                || (remaining == 0 && used <= self.config.l1_bytes_max)
            {
                break;
            }
            remaining = remaining.saturating_sub(1);
            let mut evicted = false;
            for offset in 0..self.shards.len() {
                let idx = (preferred_start + offset) % self.shards.len();
                let mut shard = self.shards[idx].write();
                if let Some((key, mut entry)) = shard.evict_one() {
                    self.stats.evictions.fetch_add(1, Ordering::Relaxed);
                    self.record_removed_entry(&key, &entry);
                    drop(shard);
                    const PAGEGIVE_EVICT_MIN_BYTES: usize = 64 * 1024;
                    if entry.bytes.len() >= PAGEGIVE_EVICT_MIN_BYTES {
                        if let Some(slice) = Arc::get_mut(&mut entry.bytes) {
                            let _ = reddb_file::advise_discardable_slice_pmd_safe(slice);
                        }
                    }
                    evicted = true;
                    break;
                }
            }
            if !evicted {
                break;
            }
        }
    }

    fn evict_namespace_until_within_budget(&self, namespace: &str, preferred_start: usize) {
        while self.namespace_bytes(namespace) > self.config.namespace_bytes_max {
            let mut evicted = false;
            for offset in 0..self.shards.len() {
                let idx = (preferred_start + offset) % self.shards.len();
                let mut shard = self.shards[idx].write();
                if let Some((key, entry)) = shard.remove_one_from_namespace(namespace) {
                    self.stats.evictions.fetch_add(1, Ordering::Relaxed);
                    self.record_removed_entry(&key, &entry);
                    drop(shard);
                    evicted = true;
                    break;
                }
            }
            if !evicted {
                break;
            }
        }
    }

    fn namespace_bytes(&self, namespace: &str) -> usize {
        self.namespace_bytes_in_use
            .read()
            .get(namespace)
            .copied()
            .unwrap_or(0)
    }

    fn adjust_namespace_bytes(&self, namespace: &str, old_charge: usize, new_charge: usize) {
        let mut usage = self.namespace_bytes_in_use.write();
        let bytes = usage.entry(namespace.to_string()).or_insert(0);
        *bytes = bytes.saturating_sub(old_charge).saturating_add(new_charge);
    }
}

#[derive(Debug, Default)]
pub(crate) struct BlobCacheSweepOutcome {
    pub(crate) entries_scanned: usize,
    pub(crate) entries_evicted: usize,
    pub(crate) expirations: usize,
    pub(crate) bytes_reclaimed: u64,
    pub(crate) elapsed_ms: u32,
    pub(crate) completed: bool,
    pub(crate) by_namespace: BTreeMap<String, BlobCacheNamespaceSweep>,
}

#[derive(Debug, Default)]
pub(crate) struct BlobCacheNamespaceSweep {
    pub(crate) entries_scanned: usize,
    pub(crate) entries_evicted: usize,
    pub(crate) bytes_reclaimed: u64,
}

fn unix_now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis() as u64)
        .unwrap_or(0)
}

impl Default for BlobCache {
    fn default() -> Self {
        Self::with_defaults()
    }
}

#[cfg(test)]
mod tests;
