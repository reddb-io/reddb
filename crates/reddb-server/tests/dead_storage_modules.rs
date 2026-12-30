use std::path::Path;

#[test]
fn unreachable_storage_modules_stay_retired() {
    let manifest = Path::new(env!("CARGO_MANIFEST_DIR"));
    let root = manifest.join("src/storage");

    for retired in [
        "btree/README.md",
        "btree/cursor.rs",
        "btree/gc.rs",
        "btree/mod.rs",
        "btree/node.rs",
        "btree/prefetch.rs",
        "btree/tree.rs",
        "btree/version.rs",
        "btree/visibility_map.rs",
        "cache/README.md",
        "cache/ring.rs",
        "cache/sieve.rs",
        "cache/strategy.rs",
        "engine/binary_quantize.rs",
        "engine/bulk_writer.rs",
        "engine/int8_quantize.rs",
        "engine/pq.rs",
        "engine/store_strategy.rs",
        "engine/tiered_search.rs",
        "transaction/coordinator.rs",
        "transaction/lock.rs",
        "transaction/log.rs",
        "transaction/savepoint.rs",
        "unified/index/incremental.rs",
    ] {
        assert!(!root.join(retired).exists());
    }

    for live in ["engine/prefetch.rs", "unified/visibility_map.rs"] {
        assert!(root.join(live).is_file());
    }

    for shared in ["crc32.rs", "page.rs", "page_cache.rs", "freelist.rs"] {
        assert!(manifest
            .join("../reddb-engine/src/storage")
            .join(shared)
            .is_file());
    }

    assert!(!manifest
        .join("benches/cache_ring_contention_bench.rs")
        .exists());

    assert!(!manifest.join("src/runtime/replica_queue_store.rs").exists());

    let hot_update = std::fs::read_to_string(root.join("engine/hot_update.rs")).expect("");
    assert!(!hot_update.contains("cfg(any())"));
}
