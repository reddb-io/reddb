use super::super::{
    METRIC_CACHE_BLOB_L1_BYTES_IN_USE, METRIC_CACHE_BLOB_L2_BYTES_IN_USE,
    METRIC_CACHE_BLOB_L2_FULL_REJECTIONS_TOTAL, METRIC_CACHE_BLOB_SYNOPSIS_BYTES,
    METRIC_CACHE_BLOB_SYNOPSIS_METADATA_READS_TOTAL, METRIC_CACHE_VERSION_MISMATCH_TOTAL,
};
use super::*;

fn small_cache(bytes: usize) -> BlobCache {
    BlobCache::new(
        BlobCacheConfig::default()
            .with_l1_bytes_max(bytes.saturating_add(32 * 1024))
            .with_shard_count(1)
            .with_max_namespaces(4),
    )
}

fn sized_cache(l1: usize, ns_max: Option<usize>, shards: usize, max_ns: usize) -> BlobCache {
    let mut cfg = BlobCacheConfig::default()
        .with_l1_bytes_max(l1)
        .with_shard_count(shards)
        .with_max_namespaces(max_ns);
    if let Some(ns) = ns_max {
        cfg = cfg.with_namespace_bytes_max(ns);
    }
    BlobCache::new(cfg)
}

fn base_charge(payload: usize, ns: &str, key: &str) -> usize {
    Entry::estimate_l1_charge_bytes(
        payload,
        ns,
        key,
        &BTreeMap::new(),
        &BTreeSet::new(),
        &BTreeSet::new(),
    )
}

fn on_put_prepared(f: impl FnOnce() + 'static) {
    PUT_PREPARED_HOOK.with(|slot| *slot.borrow_mut() = Some(Box::new(f)));
}

fn put(cache: &BlobCache, ns: &str, k: &str, bytes: &[u8]) {
    cache.put(ns, k, BlobCachePut::new(bytes.to_vec())).unwrap();
}

fn put_pol(cache: &BlobCache, ns: &str, k: &str, bytes: &[u8], pol: BlobCachePolicy) {
    cache
        .put(ns, k, BlobCachePut::new(bytes.to_vec()).with_policy(pol))
        .unwrap();
}

fn put_l2_only(cache: &BlobCache, ns: &str, k: &str, bytes: &[u8]) {
    put_pol(
        cache,
        ns,
        k,
        bytes,
        BlobCachePolicy::default().l1_admission(L1Admission::Never),
    );
}

fn put_at_pol(cache: &BlobCache, ns: &str, k: &str, bytes: &[u8], pol: BlobCachePolicy, at: u64) {
    cache
        .put_at(ns, k, BlobCachePut::new(bytes.to_vec()).with_policy(pol), at)
        .unwrap();
}

fn ext_policy(ttl: u64, idle: Option<u64>, stale: Option<u64>, jitter_pct: u8) -> BlobCachePolicy {
    BlobCachePolicy::default()
        .ttl_ms(ttl)
        .extended(ExtendedTtlPolicy {
            idle_ttl_ms: idle,
            stale_serve_ms: stale,
            jitter_pct,
        })
}

fn l2_path(name: &str) -> PathBuf {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    std::env::temp_dir().join(format!(
        "reddb-blob-cache-{name}-{}-{nanos}.rdb",
        std::process::id()
    ))
}

fn remove_l2(path: &Path) {
    // Derive sidecar paths via authoritative reddb-file helpers.
    let control = reddb_file::blob_cache_control_path(path);
    for sidecar in [
        path.to_path_buf(),
        reddb_file::layout::pager_dwb_path(path),
        reddb_file::blob_cache_double_write_path(path),
        reddb_file::blob_cache_control_temp_path(&control),
        control,
    ] {
        let _ = std::fs::remove_file(sidecar);
    }
}

struct L2Guard(PathBuf);
impl L2Guard {
    fn new(name: &str) -> Self {
        Self(l2_path(name))
    }
}
impl Drop for L2Guard {
    fn drop(&mut self) {
        remove_l2(&self.0);
    }
}

fn l2_cache(path: &Path) -> BlobCache {
    l2_cache_with_promotion_policy(path, L2PromotionPolicy::OnSecondHit)
}

fn l2_cache_with_promotion_policy(path: &Path, promotion_policy: L2PromotionPolicy) -> BlobCache {
    BlobCache::open_with_l2(
        BlobCacheConfig::default()
            .with_l1_bytes_max(1_024)
            .with_shard_count(1)
            .with_max_namespaces(4)
            .with_l2_path(path)
            .with_l2_promotion_policy(promotion_policy),
    )
    .expect("l2_cache test helper")
}

fn l2_cache_with_compression(path: &Path, mode: L2Compression) -> BlobCache {
    BlobCache::open_with_l2(
        BlobCacheConfig::default()
            .with_l1_bytes_max(64 * 1024)
            .with_shard_count(1)
            .with_max_namespaces(4)
            .with_l2_path(path)
            .with_l2_compression(mode),
    )
    .expect("l2_cache_with_compression test helper")
}

fn evict_l1_with_fillers(cache: &BlobCache) {
    for i in 0..40 {
        put(cache, "ns", &format!("filler{i}"), &[0u8; 16]);
    }
}

#[test]
fn hot_hit_does_not_require_exclusive_shard_access() {
    let cache = Arc::new(small_cache(1024));
    cache
        .put_at("shared", "key", BlobCachePut::new(vec![7; 32]), 100)
        .expect("seed cache");
    let (sent, received) = std::sync::mpsc::channel();
    let shard = cache.shards[0].read();
    let reader = Arc::clone(&cache);
    let worker = std::thread::spawn(move || {
        let hit = reader.get_at("shared", "key", 101).expect("hot hit");
        sent.send(hit.bytes().to_vec()).expect("send hit");
    });
    let result = received.recv_timeout(std::time::Duration::from_secs(5));
    drop(shard);
    worker.join().expect("reader completed");
    assert_eq!(result.expect("hot hit shares read lock"), vec![7; 32]);
}

#[test]
fn internal_l2_put_enters_store_publication_before_cache_locks() {
    let directory = tempfile::tempdir().expect("cache fixture");
    let runtime = crate::RedDBRuntime::with_options(crate::RedDBOptions::persistent(
        directory.path().join("internal-l2-lock-order.rdb"),
    ))
    .expect("runtime");
    let store = runtime.db().store();
    let observed = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let (hook_store, hook_observed) = (Arc::clone(&store), Arc::clone(&observed));
    on_put_prepared(move || {
        hook_observed.store(
            hook_store
                .vault_publication_lock
                .is_owned_by_current_thread(),
            Ordering::Relaxed,
        );
    });
    put(&runtime.result_blob_cache(), "lock-order", "key", &[1; 32]);
    assert!(
        observed.load(Ordering::Relaxed),
        "internal L2 put reached cache locks before the store publication fence"
    );
}

#[test]
fn prepared_put_rechecks_version_before_publishing_either_tier() {
    let directory = tempfile::tempdir().expect("cache fixture");
    let path = directory.path().join("cache.rdb");
    let cache = Arc::new(l2_cache(&path));
    let newer = Arc::clone(&cache);
    on_put_prepared(move || {
        put_pol(
            &newer,
            "race",
            "key",
            &[2; 32],
            BlobCachePolicy::default().version(2),
        );
    });
    assert!(matches!(
        cache.put(
            "race",
            "key",
            BlobCachePut::new(vec![1; 32]).with_policy(BlobCachePolicy::default().version(1))
        ),
        Err(CacheError::VersionMismatch {
            existing: 2,
            attempted: 1
        })
    ));
    assert_eq!(cache.get("race", "key").expect("newer L1").bytes().as_ref(), &[2; 32]);
    drop(cache);
    let reopened = l2_cache(&path);
    assert_eq!(
        reopened.get("race", "key").expect("newer durable L2").bytes().as_ref(),
        &[2; 32]
    );
}

#[test]
fn prepared_put_cannot_resurrect_a_flushed_namespace() {
    let cache = Arc::new(small_cache(1024));
    let invalidator = Arc::clone(&cache);
    on_put_prepared(move || assert!(invalidator.invalidate_namespace("race")));
    put(&cache, "race", "key", &[1; 32]);
    assert!(cache.get("race", "key").is_none());
}

#[test]
fn put_get_exists_missing_and_namespace_isolation() {
    let cache = small_cache(128);
    put(&cache, "images", "hero", &[1, 2, 3]);
    assert_eq!(cache.exists("images", "hero"), CachePresence::Present);
    assert_eq!(&*cache.get("images", "hero").expect("hit").bytes, &[1, 2, 3]);
    let s = cache.stats();
    assert_eq!((s.hits, s.misses, s.insertions, s.entries), (2, 0, 1, 1));
    assert!(s.bytes_in_use >= 3);
    assert_eq!(s.l1_bytes_max, 128 + 32 * 1024);

    let miss_cache = small_cache(128);
    assert!(miss_cache.get("images", "missing").is_none());
    assert_eq!(miss_cache.exists("images", "missing"), CachePresence::Absent);
    assert_eq!((miss_cache.stats().hits, miss_cache.stats().misses), (0, 2));

    let empty_ns = small_cache(128);
    for i in 0..1000 {
        assert!(empty_ns.get(&format!("missing-{i}"), "key").is_none());
    }
    assert!(empty_ns.namespace_generations.read().is_empty());

    let iso = small_cache(128);
    put(&iso, "a", "same", b"a");
    put(&iso, "b", "same", b"b");
    assert_eq!(&*iso.get("a", "same").unwrap().bytes, b"a");
    assert_eq!(&*iso.get("b", "same").unwrap().bytes, b"b");
    assert_eq!(iso.stats().namespaces, 2);
}

#[test]
fn byte_capacity_sieve_tiny_keys_and_namespace_budgets() {
    let charge3 = base_charge(3, "n", "a");
    let cache = sized_cache(charge3 * 2, None, 1, 4);
    put(&cache, "n", "a", &[1, 1, 1]);
    put(&cache, "n", "b", &[2, 2, 2]);
    let _ = cache.get("n", "a");
    put(&cache, "n", "c", &[3, 3, 3]);
    assert!(cache.get("n", "c").is_some(), "new entry remains cached");
    let s = cache.stats();
    assert_eq!((s.entries, s.bytes_in_use), (2, charge3 * 2));
    assert!(s.evictions >= 1);

    let charge0 = base_charge(0, "n", "a");
    let tiny = sized_cache(charge0 * 2, Some(charge0 * 2), 1, 4);
    for key in ["a", "b", "c"] {
        put(&tiny, "n", key, &[]);
    }
    let ts = tiny.stats();
    assert_eq!(ts.entries(), 2);
    assert!(ts.bytes_in_use() <= u64::try_from(charge0 * 2).unwrap_or(u64::MAX));
    assert!(ts.evictions() >= 1);

    let charge1 = base_charge(1, "a", "1");
    let ns_cap = sized_cache(charge1 * 4, Some(charge1 * 2), 1, 4);
    for key in ["1", "2", "3"] {
        put(&ns_cap, "a", key, &[1]);
    }
    put(&ns_cap, "b", "1", &[2]);
    assert!(ns_cap.namespace_bytes("a") <= charge1 * 2);
    assert_eq!(ns_cap.get("b", "1").expect("other ns survives").value(), &[2]);
    assert_eq!(ns_cap.stats().entries(), 3);
}

#[test]
fn concurrent_tiny_writes_settle_within_global_and_namespace_budgets() {
    let budget = base_charge(0, "n", "thread-0-key-000") * 16;
    let cache = Arc::new(sized_cache(budget, Some(budget), 8, 4));
    let writers: Vec<_> = (0..8)
        .map(|t| {
            let cache = Arc::clone(&cache);
            std::thread::spawn(move || {
                for k in 0..250 {
                    put(&cache, "n", &format!("thread-{t}-key-{k:03}"), &[]);
                }
            })
        })
        .collect();
    for w in writers {
        w.join().expect("cache writer");
    }
    let stats = cache.stats();
    assert!(stats.bytes_in_use() <= u64::try_from(budget).unwrap_or(u64::MAX));
    assert!(cache.namespace_bytes("n") <= budget);
    assert!(stats.entries() > 0);
}

#[test]
fn namespace_cap_blob_cap_and_content_metadata_limits() {
    let ns1 = sized_cache(64 * 1024, None, 1, 1);
    put(&ns1, "a", "k", &[1]);
    assert_eq!(
        ns1.put("b", "k", BlobCachePut::new(vec![1])).unwrap_err(),
        CacheError::TooManyNamespaces { max: 1 }
    );

    let small4 = sized_cache(4, None, 1, 4);
    assert_eq!(
        small4.put("n", "large", BlobCachePut::new(vec![0; 5])).unwrap_err(),
        CacheError::BlobTooLarge { size: 5, max: 4 }
    );

    let cache = BlobCache::new(
        BlobCacheConfig::default()
            .with_l1_bytes_max(64 * 1024)
            .with_shard_count(1)
            .with_content_metadata_limits(2, 64),
    );
    let metadata = BTreeMap::from([
        ("content-type".to_string(), "text/plain".to_string()),
        ("etag".to_string(), "v1".to_string()),
    ]);
    cache
        .put(
            "http",
            "home",
            BlobCachePut::new(b"ok".to_vec()).with_content_metadata(metadata.clone()),
        )
        .unwrap();
    assert_eq!(cache.get("http", "home").unwrap().content_metadata(), &metadata);

    for (key, bad_meta) in [
        (
            "too_many",
            BTreeMap::from([
                ("a".into(), "1".into()),
                ("b".into(), "2".into()),
                ("c".into(), "3".into()),
            ]),
        ),
        ("too_large", BTreeMap::from([("long".into(), "x".repeat(64))])),
    ] {
        let err = cache
            .put("http", key, BlobCachePut::new(b"ok".to_vec()).with_content_metadata(bad_meta))
            .expect_err("metadata limit rejected");
        assert!(matches!(err, CacheError::MetadataTooLarge { .. }));
    }
}

#[test]
fn hot_hits_share_metadata_without_allocations_and_keep_old_versions_alive() {
    use crate::storage::no_malloc_hot_paths::measure_allocations;
    let cache = small_cache(1024);
    let metadata = BTreeMap::from([("etag".to_string(), "a".repeat(256))]);
    cache
        .put("http", "home", BlobCachePut::new(vec![1]).with_content_metadata(metadata.clone()))
        .expect("put");
    let old = cache.get("http", "home").expect("hit");
    let second = cache.get("http", "home").expect("second hit");
    assert!(std::ptr::eq(old.content_metadata(), second.content_metadata()));
    let (_, allocations) = measure_allocations(|| {
        for _ in 0..1000 {
            assert_eq!(cache.get("http", "home").expect("hot hit").content_metadata(), &metadata);
        }
    });
    assert_eq!(allocations.allocs, 0, "{allocations:?}");
    cache
        .put(
            "http",
            "home",
            BlobCachePut::new(vec![2])
                .with_content_metadata(BTreeMap::from([("etag".into(), "new".into())])),
        )
        .expect("replace");
    let new = cache.get("http", "home").expect("replacement");
    assert!(!std::ptr::eq(old.content_metadata(), new.content_metadata()));
    cache.invalidate_key("http", "home");
    assert_eq!(old.content_metadata(), &metadata);
    assert_eq!(old.value(), &[1]);
    assert_eq!(new.content_metadata().get("etag").map(String::as_str), Some("new"));
}

#[test]
fn ttl_and_absolute_expiry_boundaries() {
    let cache = small_cache(128);
    put_at_pol(&cache, "n", "ttl", b"ok", BlobCachePolicy::default().ttl_ms(10), 1_000);
    assert!(cache.get_at("n", "ttl", 1_009).is_some());
    assert!(cache.get_at("n", "ttl", 1_010).is_none());
    assert_eq!(cache.exists_at("n", "ttl", 1_011), CachePresence::Absent);
    let s = cache.stats();
    assert_eq!((s.expirations, s.misses, s.entries, s.bytes_in_use), (1, 2, 0, 0));

    let abs = small_cache(128);
    put_at_pol(&abs, "n", "abs", b"ok", BlobCachePolicy::default().expires_at_unix_ms(500), 100);
    assert!(abs.get_at("n", "abs", 499).is_some());
    assert!(abs.get_at("n", "abs", 500).is_none());
    assert_eq!(abs.stats().expirations, 1);

    let earliest = small_cache(128);
    put_at_pol(
        &earliest,
        "n",
        "earliest",
        b"ok",
        BlobCachePolicy::default().ttl_ms(100).expires_at_unix_ms(1_050),
        1_000,
    );
    assert!(earliest.get_at("n", "earliest", 1_049).is_some());
    assert!(earliest.get_at("n", "earliest", 1_050).is_none());
}

#[test]
fn expiry_update_and_persist_l1_and_l2() {
    let cache = small_cache(128);
    cache
        .put("n", "session", BlobCachePut::new(b"value".to_vec()).with_tags(["auth"]))
        .expect("cache fixture put");
    assert!(cache.expire("n", "session", 60_000).expect("expiry update"));
    let hit = cache.get("n", "session").expect("live after expiry update");
    assert_eq!(hit.value(), b"value");
    assert!(hit.remaining_ttl_ms_at(unix_now_ms()).is_some());
    assert!(cache.persist("n", "session").expect("remove expiry"));
    assert_eq!(cache.get("n", "session").expect("live after persist").expires_at_unix_ms(), None);
    assert_eq!(cache.invalidate_tags("n", &["auth"]), 1, "tags survive TTL changes");
    assert!(!cache.expire("n", "missing", 10).expect("missing is clean miss"));

    let guard = L2Guard::new("expiry-update");
    let l2 = l2_cache(&guard.0);
    put_l2_only(&l2, "n", "cold", b"value");
    assert!(l2.expire("n", "cold", 60_000).expect("L2 expiry update"));
    assert!(l2.get("n", "cold").expect("L2 readable").remaining_ttl_ms_at(unix_now_ms()).is_some());
    assert!(l2.persist("n", "cold").expect("remove L2 expiry"));
    assert_eq!(l2.get("n", "cold").expect("L2 persists").expires_at_unix_ms(), None);
}

#[test]
fn per_entry_cap_admission_modes_and_priority_eviction() {
    let cache = small_cache(128);
    assert_eq!(
        cache
            .put("n", "large", BlobCachePut::new(vec![1, 2, 3]).with_policy(BlobCachePolicy::default().max_blob_bytes(2)))
            .unwrap_err(),
        CacheError::BlobTooLarge { size: 3, max: 2 }
    );
    assert_eq!(cache.stats().insertions, 0);

    put_l2_only(&cache, "n", "skip", b"ok");
    assert!(cache.get("n", "skip").is_none());
    let s = cache.stats();
    assert_eq!((s.insertions, s.entries, s.bytes_in_use), (1, 0, 0));

    put_pol(&cache, "n", "always", b"a", BlobCachePolicy::default().l1_admission(L1Admission::Always));
    put_pol(&cache, "n", "auto", b"b", BlobCachePolicy::default().l1_admission(L1Admission::Auto));
    assert_eq!(&*cache.get("n", "always").unwrap().bytes, b"a");
    assert_eq!(&*cache.get("n", "auto").unwrap().bytes, b"b");

    let charge = base_charge(3, "n", "high");
    let prio = sized_cache(charge * 2, None, 1, 4);
    put_pol(&prio, "n", "low", &[1, 1, 1], BlobCachePolicy::default().priority(1));
    put_pol(&prio, "n", "high", &[2, 2, 2], BlobCachePolicy::default().priority(250));
    put(&prio, "n", "new", &[3, 3, 3]);
    assert!(prio.get("n", "high").is_some());
    assert!(prio.get("n", "low").is_none());
    let ps = prio.stats();
    assert_eq!(ps.entries, 2);
    assert!(ps.bytes_in_use <= charge * 2);
    assert!(ps.evictions >= 1);
}

#[test]
fn l2_second_hit_promotion_and_eviction_under_pressure() {
    let guard1 = L2Guard::new("second-hit-promotion");
    let cache = l2_cache(&guard1.0);
    put_l2_only(&cache, "ns", "hot", b"hello");
    assert_eq!(cache.stats().entries(), 0);
    assert_eq!(cache.get("ns", "hot").expect("1st L2 hit").value(), b"hello");
    assert_eq!((cache.stats().entries(), cache.stats().l2_metadata_reads()), (0, 1));
    assert_eq!(cache.get("ns", "hot").expect("2nd L2 hit").value(), b"hello");
    assert_eq!((cache.stats().entries(), cache.stats().l2_metadata_reads()), (1, 2));
    assert_eq!(cache.get("ns", "hot").expect("promoted L1 hit").value(), b"hello");
    assert_eq!(cache.stats().l2_metadata_reads(), 2, "promoted hit must not read L2 again");

    let guard2 = L2Guard::new("evict-not-fail");
    let l2 = BlobCache::open_with_l2(
        BlobCacheConfig::default()
            .with_l1_bytes_max(16)
            .with_l2_bytes_max(6)
            .with_l2_path(&guard2.0)
            .with_shard_count(1)
            .with_max_namespaces(4),
    )
    .expect("l2 cache");
    for key in ["a", "b", "c"] {
        put_l2_only(&l2, "ns", key, &[key.as_bytes()[0]; 3]);
    }
    let stats = l2.stats();
    assert_eq!(stats.l2_full_rejections(), 0);
    assert!(stats.l2_bytes_in_use() <= stats.l2_bytes_max());
    assert_eq!(l2.get("ns", "c").expect("newest survives").value(), b"ccc");
}

#[test]
fn cas_version_monotonicity_missing_and_unconditional_overwrite() {
    let c1 = small_cache(128);
    put_pol(&c1, "n", "cas", b"v1", BlobCachePolicy::default().version(1));
    put_pol(&c1, "n", "cas", b"v2", BlobCachePolicy::default().version(2));
    let hit = c1.get("n", "cas").unwrap();
    assert_eq!((&*hit.bytes, hit.version), (&b"v2"[..], Some(2)));

    let c2 = small_cache(128);
    put_pol(&c2, "n", "cas", b"v2", BlobCachePolicy::default().version(2));
    for (payload, attempted) in [(b"equal".as_slice(), 2), (b"lower".as_slice(), 1)] {
        let err = c2
            .put("n", "cas", BlobCachePut::new(payload.to_vec()).with_policy(BlobCachePolicy::default().version(attempted)))
            .expect_err("non-increasing version rejected");
        assert_eq!(err, CacheError::VersionMismatch { existing: 2, attempted });
    }
    let hit = c2.get("n", "cas").unwrap();
    assert_eq!((&*hit.bytes, hit.version), (&b"v2"[..], Some(2)));
    assert_eq!((c2.stats().insertions, c2.stats().version_mismatches), (1, 2));

    let c3 = small_cache(128);
    put_pol(&c3, "n", "missing", b"v7", BlobCachePolicy::default().version(7));
    let h3 = c3.get("n", "missing").unwrap();
    assert_eq!((&*h3.bytes, h3.version), (&b"v7"[..], Some(7)));

    let c4 = small_cache(128);
    put_pol(&c4, "n", "cas", b"v9", BlobCachePolicy::default().version(9));
    put(&c4, "n", "cas", b"plain");
    let h4 = c4.get("n", "cas").unwrap();
    assert_eq!((&*h4.bytes, h4.version), (&b"plain"[..], None));
}

#[test]
fn invalidation_key_prefix_tags_dependencies_and_node_locality() {
    let c1 = small_cache(128);
    put(&c1, "n", "a", b"a");
    put(&c1, "n", "b", b"b");
    assert_eq!((c1.invalidate_key("n", "a"), c1.invalidate_key("n", "a")), (1, 0));
    assert!(c1.get("n", "a").is_none());
    assert_eq!(&*c1.get("n", "b").unwrap().bytes, b"b");
    assert_eq!((c1.stats().invalidations, c1.stats().entries), (1, 1));
    assert!(c1.stats().bytes_in_use >= 1);

    let c2 = small_cache(128);
    for (ns, k, v) in [("n", "user:1", b"1"), ("n", "user:2", b"2"), ("n", "post:1", b"3"), ("other", "user:1", b"4")] {
        put(&c2, ns, k, v);
    }
    assert_eq!(c2.invalidate_prefix("n", "user:"), 2);
    assert!(c2.get("n", "user:1").is_none() && c2.get("n", "user:2").is_none());
    assert!(c2.get("n", "post:1").is_some() && c2.get("other", "user:1").is_some());
    assert_eq!(c2.stats().invalidations, 2);

    let c3 = small_cache(128);
    c3.put("n", "tagged", BlobCachePut::new(b"a".to_vec()).with_tags(["hot", "tenant:1"])).unwrap();
    c3.put("n", "dependent", BlobCachePut::new(b"b".to_vec()).with_dependencies(["row:42"])).unwrap();
    put(&c3, "n", "plain", b"c");
    assert_eq!(c3.invalidate_tags("n", &["hot"]), 1);
    assert!(c3.get("n", "tagged").is_none());
    assert_eq!(c3.invalidate_dependencies("n", &["row:42"]), 1);
    assert!(c3.get("n", "dependent").is_none());
    assert!(c3.get("n", "plain").is_some());
    assert_eq!(c3.stats().invalidations, 2);

    let c4 = small_cache(128);
    c4.put("n", "tagged", BlobCachePut::new(b"a".to_vec()).with_tags(["warm"])).unwrap();
    let before = c4.stats();
    assert_eq!(c4.invalidate_prefix("missing", "x"), 0);
    assert_eq!(c4.invalidate_tags("n", &["cold"]), 0);
    assert_eq!(c4.invalidate_dependencies("n", &["row:missing"]), 0);
    assert_eq!(c4.stats(), before);

    let (primary, replica) = (small_cache(128), small_cache(128));
    put(&primary, "n", "k", b"primary");
    put(&replica, "n", "k", b"replica");
    assert_eq!(primary.invalidate_key("n", "k"), 1);
    assert!(primary.get("n", "k").is_none());
    assert_eq!(&*replica.get("n", "k").unwrap().bytes, b"replica");
}

#[test]
fn namespace_flush_generation_fencing_reclamation_and_versions() {
    let cache = small_cache(128);
    put(&cache, "n", "a", b"a");
    put(&cache, "n", "b", b"b");
    assert_eq!(cache.stats().entries, 2);
    assert!(cache.invalidate_namespace("n"));
    assert_eq!((cache.stats().namespace_flushes, cache.stats().entries), (1, 2));
    assert!(cache.get("n", "a").is_none());
    assert_eq!(cache.exists("n", "b"), CachePresence::Absent);
    put(&cache, "n", "c", b"c");
    assert_eq!(&*cache.get("n", "c").unwrap().bytes, b"c");

    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("fenced-cache.rdb");
    put(&l2_cache(&path), "n", "a", b"a");
    {
        let fenced = l2_cache(&path);
        fenced.invalidate_namespace_in_memory("n");
        assert!(fenced.get("n", "a").is_none());
        assert!(fenced.invalidate_namespace("n"));
        put(&fenced, "n", "b", b"b");
    }
    let reopened = l2_cache(&path);
    assert!(reopened.get("n", "a").is_none());
    assert_eq!(&*reopened.get("n", "b").expect("survives restart").bytes, b"b");

    let sweep_cache = small_cache(128);
    for key in ["a", "b", "c"] {
        put(&sweep_cache, "n", key, key.as_bytes());
    }
    assert!(sweep_cache.invalidate_namespace("n"));
    for _ in 0..2 {
        let sweep = sweep_cache.sweep_expired_l1(Some(1), None);
        assert_eq!((sweep.entries_scanned, sweep.completed), (1, false));
    }
    let final_sweep = sweep_cache.sweep_expired_l1(Some(1), None);
    assert_eq!((final_sweep.entries_scanned, final_sweep.completed), (1, true));
    assert_eq!(sweep_cache.stats().entries, 0);
    let idle = sweep_cache.sweep_expired_l1(Some(1), None);
    assert_eq!((idle.entries_scanned, idle.completed), (0, true));

    let ver = small_cache(128);
    put_pol(&ver, "n", "cas", b"old", BlobCachePolicy::default().version(9));
    assert!(ver.invalidate_namespace("n"));
    put_pol(&ver, "n", "cas", b"new", BlobCachePolicy::default().version(1));
    let hit = ver.get("n", "cas").unwrap();
    assert_eq!((&*hit.bytes, hit.version, ver.stats().version_mismatches), (&b"new"[..], Some(1), 0));
}

#[test]
fn l2_reopen_expiry_invalidation_cap_and_fault_recovery() {
    let g1 = L2Guard::new("reopen");
    {
        let c = l2_cache(&g1.0);
        put_l2_only(&c, "n", "k", b"durable");
        assert!(c.get("n", "k").is_some());
    }
    {
        let c = l2_cache(&g1.0);
        assert_eq!(&*c.get("n", "k").expect("rehydrates from L2").bytes, b"durable");
        assert_eq!(c.stats().l2_bytes_in_use, 7);
    }

    let g2 = L2Guard::new("expired");
    put_at_pol(&l2_cache(&g2.0), "n", "ttl", b"old", BlobCachePolicy::default().ttl_ms(10), 1_000);
    {
        let c = l2_cache(&g2.0);
        assert!(c.get_at("n", "ttl", 1_010).is_none());
        assert_eq!(c.stats().l2_bytes_in_use, 0);
    }

    let g3 = L2Guard::new("invalidated");
    {
        let c = l2_cache(&g3.0);
        put(&c, "n", "k", b"gone");
        assert_eq!(c.invalidate_key("n", "k"), 1);
    }
    assert!(l2_cache(&g3.0).get("n", "k").is_none());

    let g4 = L2Guard::new("full");
    {
        let c = BlobCache::open_with_l2(
            BlobCacheConfig::default()
                .with_l1_bytes_max(64 * 1024)
                .with_shard_count(1)
                .with_l2_bytes_max(2)
                .with_l2_path(&g4.0),
        )
        .expect("open l2");
        assert_eq!(
            c.put("n", "large", BlobCachePut::new(vec![1, 2, 3])).unwrap_err(),
            CacheError::L2Full { size: 3, max: 2 }
        );
        assert_eq!(c.stats().l2_full_rejections, 1);
    }

    let g5 = L2Guard::new("fault");
    {
        let c = l2_cache(&g5.0);
        c.inject_l2_fault_after_blob_write_once();
        let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            put(&c, "n", "partial", b"partial");
        }));
        assert!(res.is_err(), "fault hook should panic mid-write");
    }
    {
        let c = l2_cache(&g5.0);
        assert!(c.get("n", "partial").is_none());
        assert_eq!(c.stats().l2_bytes_in_use, 0);
    }
}

#[test]
fn l2_synopsis_negative_skip_maybe_present_stale_bits_and_rebuild() {
    let g1 = L2Guard::new("synopsis-negative");
    {
        let c = l2_cache(&g1.0);
        assert!(c.get("n", "missing").is_none());
        assert_eq!((c.stats().l2_negative_skips, c.stats().l2_metadata_reads), (1, 0));
    }

    let g2 = L2Guard::new("synopsis-maybe");
    {
        let c = l2_cache(&g2.0);
        c.inject_l2_synopsis_maybe_present("n", "ghost");
        assert!(c.get("n", "ghost").is_none());
        assert_eq!((c.stats().l2_negative_skips, c.stats().l2_metadata_reads), (0, 1));
    }

    let g3 = L2Guard::new("synopsis-delete");
    {
        let c = l2_cache(&g3.0);
        put_l2_only(&c, "n", "deleted", b"gone");
        assert_eq!(c.invalidate_key("n", "deleted"), 1);
        assert_eq!(c.exists("n", "deleted"), CachePresence::MaybePresent);
        assert!(c.get("n", "deleted").is_none());
        assert_eq!((c.stats().l2_metadata_reads, c.stats().synopsis_metadata_reads), (1, 1));
    }

    let g4 = L2Guard::new("synopsis-expiry");
    {
        let c = l2_cache(&g4.0);
        put_at_pol(
            &c,
            "n",
            "expired",
            b"old",
            BlobCachePolicy::default().ttl_ms(10).l1_admission(L1Admission::Never),
            1_000,
        );
        assert_eq!(c.exists_at("n", "expired", 1_010), CachePresence::MaybePresent);
        assert!(c.get_at("n", "expired", 1_010).is_none());
        assert_eq!((c.stats().l2_metadata_reads, c.stats().l2_bytes_in_use), (1, 0));
    }

    let g5 = L2Guard::new("synopsis-rebuild");
    put_l2_only(&l2_cache(&g5.0), "n", "known", b"known");
    {
        let c = l2_cache(&g5.0);
        assert_eq!(&*c.get("n", "known").unwrap().bytes, b"known");
        assert_eq!((c.stats().l2_negative_skips, c.stats().l2_metadata_reads), (0, 1));
    }
}

#[test]
fn deleted_l2_entries_never_return_present_under_repeated_stale_synopsis() {
    let guard = L2Guard::new("synopsis-deleted-many");
    let cache = l2_cache(&guard.0);
    for i in 0..1_000 {
        let key = format!("k{i}");
        put_l2_only(&cache, "n", &key, &[1]);
        assert_eq!(cache.invalidate_key("n", &key), 1);
        assert!(matches!(
            cache.exists("n", &key),
            CachePresence::MaybePresent | CachePresence::Absent
        ));
        assert!(cache.get("n", &key).is_none());
    }
    assert_eq!(cache.stats().l2_metadata_reads, 1_000);
}

#[test]
fn metric_names_presence_batched_invalidations_and_api_getters() {
    for (actual, expected) in [
        (METRIC_CACHE_BLOB_L1_BYTES_IN_USE, "cache_blob_l1_bytes_in_use"),
        (METRIC_CACHE_VERSION_MISMATCH_TOTAL, "cache_version_mismatch_total"),
        (METRIC_CACHE_BLOB_L2_BYTES_IN_USE, "reddb_cache_blob_l2_bytes_in_use"),
        (METRIC_CACHE_BLOB_L2_FULL_REJECTIONS_TOTAL, "reddb_cache_blob_l2_full_rejections_total"),
        (METRIC_CACHE_BLOB_SYNOPSIS_METADATA_READS_TOTAL, "cache_blob_synopsis_metadata_reads_total"),
        (METRIC_CACHE_BLOB_SYNOPSIS_BYTES, "cache_blob_synopsis_bytes"),
    ] {
        assert_eq!(actual, expected);
    }

    assert_eq!(CachePresence::from(true), CachePresence::Present);
    assert_eq!(CachePresence::from(false), CachePresence::Absent);
    let _ = CachePresence::MaybePresent;

    let c = small_cache(128);
    put(&c, "n", "k", b"v");
    assert_eq!(c.exists("n", "k"), CachePresence::Present);
    assert_eq!(c.exists("n", "missing"), CachePresence::Absent);
    assert_eq!(c.exists("missing", "k"), CachePresence::Absent);

    let tags = small_cache(256);
    for (k, v, tag) in [("a", b"a", "red"), ("b", b"b", "green"), ("c", b"c", "blue")] {
        tags.put("n", k, BlobCachePut::new(v.to_vec()).with_tags([tag])).unwrap();
    }
    assert_eq!(tags.invalidate_tags("n", &["red", "green"]), 2);
    assert!(tags.get("n", "a").is_none() && tags.get("n", "b").is_none() && tags.get("n", "c").is_some());
    assert_eq!(tags.stats().invalidations(), 2);

    let deps = small_cache(256);
    deps.put("n", "shared", BlobCachePut::new(b"x".to_vec()).with_dependencies(["row:1", "row:2"])).unwrap();
    assert_eq!(deps.invalidate_dependencies("n", &["row:1", "row:2"]), 1);
    assert!(deps.get("n", "shared").is_none());

    let empty = small_cache(128);
    empty.put("n", "a", BlobCachePut::new(b"a".to_vec()).with_tags(["x"])).unwrap();
    assert_eq!((empty.invalidate_tags("n", &[]), empty.invalidate_dependencies("n", &[])), (0, 0));
    assert!(empty.get("n", "a").is_some());

    let cfg = BlobCacheConfig::builder()
        .l1_bytes_max(64 * 1024)
        .max_namespaces(2)
        .shard_count(1)
        .build();
    assert_eq!((cfg.l1_bytes_max(), cfg.max_namespaces(), cfg.shard_count()), (64 * 1024, 2, 1));
    let built = BlobCache::new(cfg);
    put(&built, "n", "k", b"v");
    assert_eq!(built.exists("n", "k"), CachePresence::Present);

    let sc = small_cache(128);
    put(&sc, "n", "k", b"abc");
    let _ = sc.get("n", "k");
    let _ = sc.get("n", "missing");
    let s = sc.stats();
    assert_eq!(s.hits(), s.hits);
    assert_eq!(s.misses(), s.misses);
    assert_eq!(s.insertions(), s.insertions);
    assert_eq!(s.evictions(), s.evictions);
    assert_eq!(s.expirations(), s.expirations);
    assert_eq!(s.invalidations(), s.invalidations);
    assert_eq!(s.namespace_flushes(), s.namespace_flushes);
    assert_eq!(s.version_mismatches(), s.version_mismatches);
    assert_eq!(s.entries(), s.entries);
    assert_eq!(s.bytes_in_use(), s.bytes_in_use as u64);
    assert_eq!(s.l1_bytes_max(), s.l1_bytes_max);
    assert_eq!(s.namespace_bytes_max(), s.namespace_bytes_max);
    assert_eq!(s.l2_bytes_in_use(), s.l2_bytes_in_use);
    assert_eq!(s.l2_bytes_max(), s.l2_bytes_max);
    assert_eq!(s.l2_full_rejections(), s.l2_full_rejections);
    assert_eq!(s.l2_metadata_reads(), s.l2_metadata_reads);
    assert_eq!(s.l2_negative_skips(), s.l2_negative_skips);
    assert_eq!(s.synopsis_metadata_reads(), s.synopsis_metadata_reads);
    assert_eq!(s.synopsis_bytes(), s.synopsis_bytes);
    assert_eq!(s.namespaces(), s.namespaces);
    assert_eq!(s.max_namespaces(), s.max_namespaces);
    assert_eq!(s.promotion_queued(), s.promotion_queued);
    assert_eq!(s.promotion_dropped(), s.promotion_dropped);
    assert_eq!(s.promotion_completed(), s.promotion_completed);
    assert_eq!(s.promotion_queue_depth(), s.promotion_queue_depth);

    let hc = small_cache(128);
    let metadata = BTreeMap::from([("ct".to_string(), "t".to_string())]);
    hc.put(
        "n",
        "k",
        BlobCachePut::new(b"hello".to_vec())
            .with_content_metadata(metadata.clone())
            .with_policy(BlobCachePolicy::default().version(7)),
    )
    .unwrap();
    let hit = hc.get("n", "k").expect("hit");
    assert_eq!((hit.value(), &**hit.bytes(), hit.content_metadata(), hit.version()), (&b"hello"[..], &b"hello"[..], &metadata, Some(7)));

    let pol = BlobCachePolicy::default()
        .ttl_ms(60)
        .expires_at_unix_ms(1_000)
        .max_blob_bytes(512)
        .l1_admission(L1Admission::Always)
        .priority(7)
        .version(42);
    assert_eq!(
        (
            pol.ttl_ms_value(),
            pol.expires_at_unix_ms_value(),
            pol.max_blob_bytes_value(),
            pol.l1_admission_value(),
            pol.priority_value(),
            pol.version_value()
        ),
        (Some(60), Some(1_000), Some(512), L1Admission::Always, 7, Some(42))
    );

    let shared = Arc::new(small_cache(128));
    put(&shared, "n", "k", b"v");
    let worker_cache = Arc::clone(&shared);
    let observed = std::thread::spawn(move || {
        assert_eq!(worker_cache.exists("n", "k"), CachePresence::Present);
        worker_cache.get("n", "k").map(|h| h.value().to_vec())
    })
    .join()
    .expect("worker thread");
    assert_eq!(observed.as_deref(), Some(b"v".as_slice()));
}

// -- Async promotion wiring (issue #193) --------------------------------

fn slow_executor(
    delay: std::time::Duration,
    counter: Arc<std::sync::atomic::AtomicUsize>,
) -> PromotionExecutor {
    Arc::new(move |_req| {
        std::thread::sleep(delay);
        counter.fetch_add(1, Ordering::Relaxed);
        Ok(())
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn l2_hit_with_async_on_returns_immediately() {
    let guard = L2Guard::new("async-on");
    let cache = Arc::new(l2_cache_with_promotion_policy(&guard.0, L2PromotionPolicy::Immediate));
    put(&cache, "ns", "k", b"hello");
    evict_l1_with_fillers(&cache);

    let executed = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    cache.enable_async_promotion_with_executor(
        PoolOpts { queue_capacity: 16, worker_count: 1 },
        slow_executor(std::time::Duration::from_millis(50), Arc::clone(&executed)),
    );

    let start = std::time::Instant::now();
    let hit = cache.get("ns", "k").expect("L2 hit");
    let elapsed = start.elapsed();
    assert_eq!(&*hit.bytes, b"hello");
    assert!(
        elapsed < std::time::Duration::from_millis(20),
        "hot path should not block on slow executor; elapsed={elapsed:?}"
    );

    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
    while executed.load(Ordering::Relaxed) == 0 && std::time::Instant::now() < deadline {
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    assert!(executed.load(Ordering::Relaxed) >= 1, "worker did not run");
    cache.shutdown_async_promotion();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn l2_hit_with_async_off_uses_legacy_sync_path() {
    let guard = L2Guard::new("async-off");
    let cache = Arc::new(l2_cache_with_promotion_policy(&guard.0, L2PromotionPolicy::Immediate));
    put(&cache, "ns", "k", b"hello");
    evict_l1_with_fillers(&cache);
    assert!(cache.promotion_pool_handle().is_none());
    assert_eq!(&*cache.get("ns", "k").expect("L2 hit").bytes, b"hello");
    let s = cache.stats();
    assert_eq!(
        (s.promotion_queued(), s.promotion_completed(), s.promotion_dropped(), s.promotion_queue_depth()),
        (0, 0, 0, 0)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn drop_on_saturation_never_loses_correctness() {
    let guard = L2Guard::new("async-saturate");
    let cache = Arc::new(l2_cache_with_promotion_policy(&guard.0, L2PromotionPolicy::Immediate));
    for i in 0..32 {
        put(&cache, "ns", &format!("k{i}"), &[i as u8; 4]);
    }
    evict_l1_with_fillers(&cache);
    let blocked = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    cache.enable_async_promotion_with_executor(
        PoolOpts { queue_capacity: 1, worker_count: 1 },
        slow_executor(std::time::Duration::from_millis(500), Arc::clone(&blocked)),
    );
    for i in 0..32 {
        assert_eq!(&*cache.get("ns", &format!("k{i}")).expect("L2 hit").bytes, &[i as u8; 4]);
    }
    assert!(cache.stats().promotion_dropped() > 0, "expected drop under saturation");
    cache.shutdown_async_promotion();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shutdown_drains_pool_within_budget() {
    let guard = L2Guard::new("async-shutdown");
    let cache = Arc::new(l2_cache_with_promotion_policy(&guard.0, L2PromotionPolicy::Immediate));
    for i in 0..20 {
        put(&cache, "ns", &format!("k{i}"), &[i as u8; 4]);
    }
    evict_l1_with_fillers(&cache);
    let executed = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    cache.enable_async_promotion_with_executor(
        PoolOpts { queue_capacity: 64, worker_count: 2 },
        slow_executor(std::time::Duration::from_millis(1), Arc::clone(&executed)),
    );
    for i in 0..20 {
        let _ = cache.get("ns", &format!("k{i}"));
    }
    cache.shutdown_async_promotion();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(3);
    loop {
        let s = cache.stats();
        if s.promotion_completed() + s.promotion_dropped() >= 20 {
            break;
        }
        assert!(std::time::Instant::now() <= deadline, "shutdown did not drain: {s:?}");
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn no_arc_cycle_executor_holds_only_weak_reference() {
    let guard = L2Guard::new("async-noarccycle");
    let cache = Arc::new(l2_cache(&guard.0));
    let pool = cache.enable_async_promotion(PoolOpts { queue_capacity: 4, worker_count: 1 });
    let canary: Weak<BlobCache> = Arc::downgrade(&cache);
    assert!(canary.upgrade().is_some());
    drop(cache);
    assert!(canary.upgrade().is_none(), "BlobCache leaked via executor closure");
    Arc::clone(&pool).shutdown();
}

// -- L2 compression wiring (#192) ---------------------------------------

fn lorem_4kb() -> Vec<u8> {
    let unit = b"Lorem ipsum dolor sit amet, consectetur adipiscing elit. \
                 Sed do eiusmod tempor incididunt ut labore et dolore magna aliqua. \
                 Ut enim ad minim veniam, quis nostrud exercitation ullamco laboris \
                 nisi ut aliquip ex ea commodo consequat. ";
    let mut out = Vec::with_capacity(4096 + unit.len());
    while out.len() < 4096 {
        out.extend_from_slice(unit);
    }
    out.truncate(4096);
    out
}

fn pseudo_random(seed: u64, len: usize) -> Vec<u8> {
    let mut state = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15).wrapping_add(1);
    (0..len)
        .map(|_| {
            state = state
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            (state >> 33) as u8
        })
        .collect()
}

#[test]
fn l2_compression_round_trips_policies_and_v1_compat() {
    let payload = lorem_4kb();
    {
        let g = L2Guard::new("compression-text");
        let c = l2_cache_with_compression(&g.0, L2Compression::On);
        put_l2_only(&c, "n", "doc", &payload);
        assert_eq!(&*c.get("n", "doc").expect("L2 hit").bytes, &payload[..]);
        let s = c.stats();
        assert!(s.l2_bytes_in_use < payload.len() as u64);
        assert_eq!(s.l2_compression_skipped_total(), 0);
        assert!(s.l2_compression_ratio_observed() > 1.0 && s.l2_bytes_saved_total() > 0);
    }
    {
        let g = L2Guard::new("compression-off");
        let c = l2_cache_with_compression(&g.0, L2Compression::Off);
        put_l2_only(&c, "n", "doc", &payload);
        assert_eq!(&*c.get("n", "doc").expect("L2 hit").bytes, &payload[..]);
        let s = c.stats();
        assert_eq!(
            (s.l2_bytes_in_use, s.l2_compression_skipped_total(), s.l2_bytes_saved_total()),
            (payload.len() as u64, 1, 0)
        );
        assert_eq!(s.l2_compression_ratio_observed(), 1.0);
    }
    {
        let g = L2Guard::new("compression-image-ct");
        let c = l2_cache_with_compression(&g.0, L2Compression::On);
        let zeros = vec![0u8; 4096];
        c.put(
            "n",
            "img",
            BlobCachePut::new(zeros.clone())
                .with_content_metadata(BTreeMap::from([("content-type".into(), "image/png".into())]))
                .with_policy(BlobCachePolicy::default().l1_admission(L1Admission::Never)),
        )
        .expect("put");
        assert_eq!(&*c.get("n", "img").expect("L2 hit").bytes, &zeros[..]);
        let s = c.stats();
        assert_eq!((s.l2_bytes_in_use, s.l2_compression_skipped_total(), s.l2_bytes_saved_total()), (4096, 1, 0));
    }
    {
        let g = L2Guard::new("compression-entropy");
        let c = l2_cache_with_compression(&g.0, L2Compression::On);
        let noise = pseudo_random(0xCAFE_F00D, 8 * 1024);
        put_l2_only(&c, "n", "noise", &noise);
        assert_eq!(&*c.get("n", "noise").expect("L2 hit").bytes, &noise[..]);
        assert_eq!((c.stats().l2_bytes_in_use, c.stats().l2_compression_skipped_total()), (8192, 1));
    }
    {
        let g = L2Guard::new("compression-v1-compat");
        let c = l2_cache_with_compression(&g.0, L2Compression::On);
        let legacy = b"legacy-payload-pre-issue-192".to_vec();
        c.inject_l2_v1_entry("n", "legacy", &legacy).expect("inject v1");
        assert_eq!(&*c.get("n", "legacy").expect("L2 hit").bytes, &legacy[..]);
    }
}

#[test]
fn l2_compression_budget_amplification_and_metrics() {
    let payload = lorem_4kb();
    let raw_total = (payload.len() * 10) as u64;
    let budget = raw_total / 4;
    {
        let g = L2Guard::new("compression-budget");
        let c = BlobCache::open_with_l2(
            BlobCacheConfig::default()
                .with_l1_bytes_max(64 * 1024)
                .with_shard_count(1)
                .with_max_namespaces(4)
                .with_l2_bytes_max(budget)
                .with_l2_path(&g.0)
                .with_l2_compression(L2Compression::On),
        )
        .expect("open l2");
        for i in 0..10 {
            put_l2_only(&c, "n", &format!("doc{i}"), &payload);
        }
        let s = c.stats();
        assert_eq!(s.l2_full_rejections(), 0);
        assert!(s.l2_bytes_in_use <= budget && s.l2_bytes_in_use < raw_total / 2);
    }
    {
        let g = L2Guard::new("compression-metrics");
        let c = l2_cache_with_compression(&g.0, L2Compression::On);
        for i in 0..10 {
            put_l2_only(&c, "n", &format!("text{i}"), &payload);
        }
        for i in 0..5 {
            put_l2_only(&c, "n", &format!("bin{i}"), &pseudo_random(0x1234_5678 ^ i as u64, 4 * 1024));
        }
        let s = c.stats();
        assert_eq!(s.l2_compression_skipped_total(), 5);
        assert!(s.l2_compression_ratio_observed() > 1.0 && s.l2_bytes_saved_total() > 0);
    }
}

// -- Extended TTL wiring (#194) -----------------------------------------

#[test]
fn extended_ttl_idle_stale_and_hot_path_bypass() {
    let off = small_cache(128);
    put_at_pol(&off, "n", "k", b"ok", BlobCachePolicy::default().ttl_ms(50), 1_000);
    assert!(off.get_at("n", "k", 1_051).is_none());
    assert_eq!(
        (off.stats().expirations(), off.stats().l1_idle_evicts_total(), off.stats().l1_stale_serves_total()),
        (1, 0, 0)
    );

    let idle_evict = small_cache(128);
    put_at_pol(&idle_evict, "n", "k", b"ok", ext_policy(10_000, Some(100), None, 0), 1_000);
    assert!(idle_evict.get_at("n", "k", 1_200).is_none());
    assert_eq!((idle_evict.stats().l1_idle_evicts_total(), idle_evict.stats().expirations()), (1, 1));

    let idle_reset = small_cache(128);
    put_at_pol(&idle_reset, "n", "k", b"ok", ext_policy(10_000, Some(200), None, 0), 1_000);
    assert!(idle_reset.get_at("n", "k", 1_100).is_some());
    assert!(idle_reset.get_at("n", "k", 1_250).is_some());
    assert_eq!((idle_reset.stats().l1_idle_evicts_total(), idle_reset.stats().hits()), (0, 2));

    let stale = small_cache(128);
    put_at_pol(&stale, "n", "k", b"ok", ext_policy(50, None, Some(100), 0), 1_000);
    let hit = stale.get_at("n", "k", 1_060).expect("stale hit");
    assert!(hit.is_stale());
    assert_eq!(hit.stale_window_remaining_ms(), Some(90));
    assert_eq!(stale.stats().l1_stale_serves_total(), 1);

    let past_stale = small_cache(128);
    put_at_pol(&past_stale, "n", "k", b"ok", ext_policy(50, None, Some(100), 0), 1_000);
    assert!(past_stale.get_at("n", "k", 1_200).is_none());
    assert_eq!((past_stale.stats().l1_stale_serves_total(), past_stale.stats().expirations()), (0, 1));

    EFFECTIVE_EXPIRY_COMPUTE_CALLS.with(|c| c.set(0));
    let bypass = small_cache(128);
    put_at_pol(&bypass, "n", "k", b"ok", BlobCachePolicy::default().ttl_ms(10_000), 1_000);
    for t in [1_001u64, 1_500, 2_000, 5_000, 9_999] {
        let _ = bypass.get_at("n", "k", t);
    }
    assert_eq!(EFFECTIVE_EXPIRY_COMPUTE_CALLS.with(|c| c.get()), 0);
}

#[test]
fn extended_jitter_bounds_and_determinism() {
    let cache = sized_cache(1_024 * 1024, None, 1, 4);
    let pol20 = ext_policy(1_000, None, None, 20);
    let now = 10_000u64;
    for i in 0..1_000u32 {
        let key = format!("k{i}");
        put_at_pol(&cache, "n", &key, &[i as u8], pol20, now);
        assert!(cache.get_at("n", &key, now + 999).is_some(), "Fresh at base_ttl - 1");
        assert!(cache.get_at("n", &key, now + 1_201).is_none(), "Expired beyond ceiling");
    }

    let pol50 = ext_policy(1_000, None, None, 50);
    let (ca, cb, t0) = (small_cache(1_024), small_cache(1_024), 42_000u64);
    for key in ["alpha", "beta", "gamma", "delta", "epsilon"] {
        put_at_pol(&ca, "n", key, b"x", pol50, t0);
        put_at_pol(&cb, "n", key, b"x", pol50, t0);
        for dt in [999u64, 1_000, 1_100, 1_250, 1_499, 1_500, 1_501] {
            assert_eq!(ca.get_at("n", key, t0 + dt).is_some(), cb.get_at("n", key, t0 + dt).is_some());
        }
    }
}

// -- open_with_l2 error-path tests (#220) -------------------------------

#[test]
fn open_with_l2_rejects_corrupt_control_and_directory_path() {
    let path = l2_path("corrupt-ctl");
    let ctl = reddb_file::blob_cache_control_path(&path);
    std::fs::create_dir_all(path.parent().unwrap()).ok();
    std::fs::write(&ctl, b"not-a-valid-control-file").unwrap();
    let res = BlobCache::open_with_l2(BlobCacheConfig::default().with_l2_path(&path));
    assert!(matches!(res, Err(CacheError::L2Io(_))), "expected L2Io");
    let _ = std::fs::remove_file(&ctl);

    let dir_path = l2_path("readonly");
    std::fs::create_dir_all(&dir_path).unwrap();
    assert!(BlobCache::open_with_l2(BlobCacheConfig::default().with_l2_path(&dir_path)).is_err());
    let _ = std::fs::remove_dir_all(&dir_path);
}
