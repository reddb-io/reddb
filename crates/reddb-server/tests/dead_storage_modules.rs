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
        "unified/tokenization.rs",
        "unified/visibility_map.rs",
    ] {
        assert!(
            !root.join(retired).exists(),
            "retired module remains: {}",
            retired
        );
    }

    assert!(root.join("engine/prefetch.rs").is_file());

    for shared in [
        "crc32.rs",
        "page.rs",
        "page_cache.rs",
        "freelist.rs",
        "tokenization.rs",
        "visibility_map.rs",
    ] {
        assert!(
            manifest
                .join("../reddb-engine/src/storage")
                .join(shared)
                .is_file(),
            "shared storage leaf is missing: {}",
            shared
        );
    }

    assert!(
        !manifest
            .join("benches/cache_ring_contention_bench.rs")
            .exists(),
        "benchmark for the retired cache ring remains"
    );

    assert!(
        !manifest.join("src/runtime/replica_queue_store.rs").exists(),
        "retired replica queue adapter remains"
    );

    let hot_update = std::fs::read_to_string(root.join("engine/hot_update.rs"))
        .expect("read HOT decision helper");
    assert!(
        !hot_update.contains("cfg(any())"),
        "disabled HOT test module returned"
    );
}
