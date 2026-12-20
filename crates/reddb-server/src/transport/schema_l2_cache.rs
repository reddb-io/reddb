//! Shared immutable `Arc` L2 catalog/schema descriptor cache with per-key
//! single-flight build locks (`Wave 5F-C`).
//!
//! Under a 1,000-connection reconnect storm (or after a DDL invalidation),
//! building table/schema descriptors independently per session duplicates
//! storage reads, allocations, and CPU work 1,000×.
//!
//! [`SharedSchemaL2Cache`] eliminates cold-start thundering herds while keeping
//! unrelated keys fully parallel:
//!
//! - **Lock-free-friendly read fast path:** concurrent readers clone a single
//!   shared immutable `Arc<V>` under a short `RwLock` read guard.
//! - **Per-key single-flight build lock:** only concurrent misses on the *same*
//!   key serialize behind that key's `Arc<Mutex<()>>`; distinct tables/keys
//!   build in full parallel.
//! - **Generation-safe DDL invalidation:** `invalidate_key` and
//!   `invalidate_all` never block behind an in-flight build and bump generation
//!   counters so a stale build never overwrites a newer DDL mutation.
//! - **Bounded footprint:** enforces a hard `max_entries` ceiling so metadata
//!   caches cannot grow unboundedly on multi-tenant hosts.

use std::collections::HashMap;
use std::hash::Hash;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use parking_lot::{Mutex, RwLock};

/// Default hard entry bound when constructed with [`SharedSchemaL2Cache::default`].
pub const DEFAULT_SCHEMA_L2_MAX_ENTRIES: usize = 4_096;

/// Point-in-time telemetry snapshot for [`SharedSchemaL2Cache`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SchemaL2CacheStats {
    pub entries: usize,
    pub max_entries: usize,
    pub hits: u64,
    pub misses: u64,
    pub singleflight_coalesced: u64,
    pub invalidations: u64,
    pub evictions: u64,
}

struct Entry<V> {
    value: Arc<V>,
    generation: u64,
}

struct CacheMap<K, V> {
    global_generation: u64,
    entries: HashMap<K, Entry<V>>,
}

/// Shared immutable `Arc<V>` L2 descriptor cache with per-key single-flight
/// build locks and generation-safe invalidation.
pub struct SharedSchemaL2Cache<K, V> {
    max_entries: usize,
    map: RwLock<CacheMap<K, V>>,
    key_locks: Mutex<HashMap<K, Arc<Mutex<()>>>>,
    hits: AtomicU64,
    misses: AtomicU64,
    singleflight_coalesced: AtomicU64,
    invalidations: AtomicU64,
    evictions: AtomicU64,
}

impl<K, V> Default for SharedSchemaL2Cache<K, V>
where
    K: Eq + Hash + Clone,
{
    fn default() -> Self {
        Self::new(DEFAULT_SCHEMA_L2_MAX_ENTRIES)
    }
}

impl<K, V> SharedSchemaL2Cache<K, V>
where
    K: Eq + Hash + Clone,
{
    /// Create a bounded L2 descriptor cache holding at most `max_entries`
    /// shared immutable `Arc<V>` entries (`max_entries >= 1`).
    pub fn new(max_entries: usize) -> Self {
        Self {
            max_entries: max_entries.max(1),
            map: RwLock::new(CacheMap {
                global_generation: 0,
                entries: HashMap::new(),
            }),
            key_locks: Mutex::new(HashMap::new()),
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
            singleflight_coalesced: AtomicU64::new(0),
            invalidations: AtomicU64::new(0),
            evictions: AtomicU64::new(0),
        }
    }

    /// Look up an already-cached descriptor without invoking a builder.
    pub fn get(&self, key: &K) -> Option<Arc<V>> {
        let guard = self.map.read();
        if let Some(entry) = guard.entries.get(key) {
            self.hits.fetch_add(1, Ordering::Relaxed);
            return Some(Arc::clone(&entry.value));
        }
        None
    }

    /// Return the shared immutable `Arc<V>` for `key`, building it at most once
    /// across concurrent reconnect-storm callers on the same key.
    pub fn get_or_build(&self, key: K, build: impl FnOnce() -> V) -> Arc<V> {
        let Ok(value) = self.try_get_or_build(key, || Ok::<V, std::convert::Infallible>(build()));
        value
    }

    /// Fallible variant of [`Self::get_or_build`]. Errors are never cached and
    /// release the per-key build lock immediately for the next caller.
    pub fn try_get_or_build<E>(
        &self,
        key: K,
        build: impl FnOnce() -> Result<V, E>,
    ) -> Result<Arc<V>, E> {
        if let Some(hit) = self.get(&key) {
            return Ok(hit);
        }

        // Acquire the per-key single-flight lock while keeping all other keys
        // completely unblocked.
        let key_lock = self.acquire_key_lock(&key);
        let _singleflight_guard = key_lock.lock();

        // Double-check after winning the per-key build lock: if a sibling
        // connection built and published the descriptor while we waited,
        // reuse its immutable `Arc<V>` immediately!
        let snapshot_gen = {
            let guard = self.map.read();
            if let Some(entry) = guard.entries.get(&key) {
                let value = Arc::clone(&entry.value);
                self.hits.fetch_add(1, Ordering::Relaxed);
                self.singleflight_coalesced.fetch_add(1, Ordering::Relaxed);
                drop(guard);
                drop(_singleflight_guard);
                self.prune_unused_key_lock(&key, &key_lock);
                return Ok(value);
            }
            guard.global_generation
        };

        self.misses.fetch_add(1, Ordering::Relaxed);
        let built = match build() {
            Ok(v) => Arc::new(v),
            Err(err) => {
                drop(_singleflight_guard);
                self.prune_unused_key_lock(&key, &key_lock);
                return Err(err);
            }
        };

        // Publish only if no invalidation raced with our build. If a DDL
        // invalidated the cache mid-build, return the freshly constructed `Arc`
        // to the caller without poisoning the cache with a pre-DDL snapshot.
        {
            let mut guard = self.map.write();
            if guard.global_generation == snapshot_gen {
                if !guard.entries.contains_key(&key) && guard.entries.len() >= self.max_entries {
                    if let Some(evict_key) = guard
                        .entries
                        .iter()
                        .min_by_key(|(_, e)| e.generation)
                        .map(|(k, _)| k.clone())
                    {
                        guard.entries.remove(&evict_key);
                        self.evictions.fetch_add(1, Ordering::Relaxed);
                    }
                }
                guard.entries.insert(
                    key.clone(),
                    Entry {
                        value: Arc::clone(&built),
                        generation: snapshot_gen,
                    },
                );
            }
        }

        drop(_singleflight_guard);
        self.prune_unused_key_lock(&key, &key_lock);
        Ok(built)
    }

    /// Invalidate one key (e.g., `ALTER TABLE` / `DROP TABLE` / `CREATE INDEX`).
    /// Never blocks behind an in-flight per-key build.
    pub fn invalidate_key(&self, key: &K) -> bool {
        let mut guard = self.map.write();
        guard.global_generation = guard.global_generation.wrapping_add(1);
        self.invalidations.fetch_add(1, Ordering::Relaxed);
        guard.entries.remove(key).is_some()
    }

    /// Invalidate every cached descriptor (e.g., snapshot restore or bulk DDL).
    pub fn invalidate_all(&self) {
        let mut guard = self.map.write();
        guard.global_generation = guard.global_generation.wrapping_add(1);
        guard.entries.clear();
        self.invalidations.fetch_add(1, Ordering::Relaxed);
    }

    /// Point-in-time observability snapshot.
    pub fn stats(&self) -> SchemaL2CacheStats {
        let entries = self.map.read().entries.len();
        SchemaL2CacheStats {
            entries,
            max_entries: self.max_entries,
            hits: self.hits.load(Ordering::Relaxed),
            misses: self.misses.load(Ordering::Relaxed),
            singleflight_coalesced: self.singleflight_coalesced.load(Ordering::Relaxed),
            invalidations: self.invalidations.load(Ordering::Relaxed),
            evictions: self.evictions.load(Ordering::Relaxed),
        }
    }

    fn acquire_key_lock(&self, key: &K) -> Arc<Mutex<()>> {
        let mut locks = self.key_locks.lock();
        Arc::clone(
            locks
                .entry(key.clone())
                .or_insert_with(|| Arc::new(Mutex::new(()))),
        )
    }

    fn prune_unused_key_lock(&self, key: &K, held: &Arc<Mutex<()>>) {
        let mut locks = self.key_locks.lock();
        // Only remove if the map holds the sole other strong reference
        // (`strong_count == 2`: map entry + our local `held` handle).
        if let Some(existing) = locks.get(key) {
            if Arc::ptr_eq(existing, held) && Arc::strong_count(existing) == 2 {
                locks.remove(key);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;
    use std::sync::Barrier;

    #[test]
    fn singleflight_coalesces_128_concurrent_reconnect_sessions_to_one_build() {
        let cache = Arc::new(SharedSchemaL2Cache::<String, String>::new(64));
        let builds = Arc::new(AtomicUsize::new(0));
        let barrier = Arc::new(Barrier::new(128));

        let mut handles = Vec::with_capacity(128);
        for _ in 0..128 {
            let c = Arc::clone(&cache);
            let b = Arc::clone(&builds);
            let bar = Arc::clone(&barrier);
            handles.push(std::thread::spawn(move || {
                bar.wait();
                c.get_or_build("orders".to_string(), || {
                    b.fetch_add(1, Ordering::SeqCst);
                    std::thread::sleep(std::time::Duration::from_millis(15));
                    "orders_v1_descriptor".to_string()
                })
            }));
        }

        let results: Vec<Arc<String>> = handles.into_iter().map(|h| h.join().unwrap()).collect();
        assert_eq!(builds.load(Ordering::SeqCst), 1, "must build exactly once");
        for ptr in &results {
            assert!(
                Arc::ptr_eq(&results[0], ptr),
                "all 128 sessions must share ONE immutable Arc descriptor"
            );
        }
        let stats = cache.stats();
        assert_eq!(stats.misses, 1);
        assert_eq!(stats.entries, 1);
        assert!(stats.hits >= 127);
    }

    #[test]
    fn distinct_keys_build_in_parallel_without_cross_key_blocking() {
        let cache = Arc::new(SharedSchemaL2Cache::<String, usize>::new(64));
        let both_building = Arc::new(Barrier::new(2));

        let c1 = Arc::clone(&cache);
        let b1 = Arc::clone(&both_building);
        let t1 = std::thread::spawn(move || {
            c1.get_or_build("table_a".into(), || {
                b1.wait();
                1
            })
        });

        let c2 = Arc::clone(&cache);
        let b2 = Arc::clone(&both_building);
        let t2 = std::thread::spawn(move || {
            c2.get_or_build("table_b".into(), || {
                b2.wait();
                2
            })
        });

        assert_eq!(*t1.join().unwrap(), 1);
        assert_eq!(*t2.join().unwrap(), 2);
        assert_eq!(cache.stats().entries, 2);
    }

    #[test]
    fn concurrent_invalidation_prevents_stale_build_publication() {
        let cache = Arc::new(SharedSchemaL2Cache::<String, u32>::new(16));
        let entered = Arc::new(Barrier::new(2));
        let release = Arc::new(Barrier::new(2));

        let c_builder = Arc::clone(&cache);
        let e_b = Arc::clone(&entered);
        let r_b = Arc::clone(&release);
        let t = std::thread::spawn(move || {
            c_builder.get_or_build("users".into(), || {
                e_b.wait();
                r_b.wait();
                1 // stale pre-DDL version
            })
        });

        entered.wait();
        cache.invalidate_key(&"users".into());
        release.wait();

        assert_eq!(*t.join().unwrap(), 1);
        // Stale build must NOT have been cached after invalidation!
        assert!(cache.get(&"users".into()).is_none());
        let fresh = cache.get_or_build("users".into(), || 2);
        assert_eq!(*fresh, 2);
        assert_eq!(*cache.get(&"users".into()).unwrap(), 2);
    }

    #[test]
    fn enforces_max_entries_eviction_and_does_not_cache_errors() {
        let cache = SharedSchemaL2Cache::<usize, usize>::new(2);
        assert!(cache
            .try_get_or_build(1, || Err::<usize, &str>("boom"))
            .is_err());
        assert!(cache.get(&1).is_none());

        assert_eq!(*cache.get_or_build(1, || 10), 10);
        assert_eq!(*cache.get_or_build(2, || 20), 20);
        assert_eq!(*cache.get_or_build(3, || 30), 30);
        let stats = cache.stats();
        assert_eq!(stats.entries, 2);
        assert_eq!(stats.evictions, 1);
    }
}
