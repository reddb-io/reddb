#[cfg(test)]
use crate::physical::CollectionContract;
pub(super) use reddb_engine::catalog::cache::CollectionContractCache;
#[cfg(test)]
use std::sync::Arc;

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Barrier;

    fn fixture() -> CollectionContract {
        let runtime = crate::RedDBRuntime::in_memory().expect("runtime");
        runtime
            .execute_query("KV PUT catalog.item = 1")
            .expect("seed");
        runtime
            .db()
            .collection_contract("catalog")
            .expect("contract")
    }

    fn race_rebuild(update: impl FnOnce(&CollectionContractCache), expected: Option<u32>) {
        let cache = CollectionContractCache::default();
        let old = fixture();
        let mut current = old.clone();
        current.version = 2;
        let loaded = Barrier::new(2);
        let release = Barrier::new(2);
        let result = std::thread::scope(|scope| {
            let reader = scope.spawn(|| {
                let mut first = true;
                cache.get_or_load(|| {
                    if first {
                        first = false;
                        let snapshot = old.clone();
                        loaded.wait();
                        release.wait();
                        vec![snapshot]
                    } else {
                        vec![current.clone()]
                    }
                })
            });
            loaded.wait();
            update(&cache);
            release.wait();
            reader.join().expect("loader")
        });
        assert_eq!(
            result.get("catalog").map(|contract| contract.version),
            expected
        );
        let cached = cache.get_or_load(|| panic!("successful load must be cached"));
        assert!(Arc::ptr_eq(&result, &cached));
    }

    #[test]
    fn contract_cache_rebuild_retries_after_invalidation() {
        race_rebuild(|cache| cache.invalidate(), Some(2));
    }

    #[test]
    fn contract_cache_rebuild_does_not_overwrite_published_contract() {
        race_rebuild(
            |cache| {
                let mut contract = fixture();
                contract.version = 2;
                cache.insert(contract);
            },
            Some(2),
        );
    }

    #[test]
    fn contract_cache_rebuild_does_not_resurrect_removed_contract() {
        race_rebuild(
            |cache| {
                cache.remove("catalog");
            },
            None,
        );
    }

    #[test]
    fn contract_cache_published_snapshots_remain_immutable() {
        let cache = CollectionContractCache::default();
        let mut contract = fixture();
        cache.insert(contract.clone());
        let original = cache.get_or_load(|| panic!("cached"));
        contract.version = 2;
        cache.replace([(contract.name.clone(), Arc::new(contract))].into());
        let updated = cache.get_or_load(|| panic!("cached"));
        assert_eq!(original["catalog"].version, 1);
        assert_eq!(updated["catalog"].version, 2);
    }

    #[test]
    fn graph_rules_are_seen_as_soon_as_a_definition_changes() {
        let cache = CollectionContractCache::default();
        let without = fixture();
        let mut with = without.clone();
        with.graph_contract = Some(Default::default());
        let asks = |loaded: &CollectionContract| {
            cache.has_graph_rules_or_bypass(false, || vec![loaded.clone()])
        };

        assert!(!asks(&without));
        assert!(!asks(&with), "the answer is kept while nothing changes");
        cache.insert(with.clone());
        assert!(asks(&without));
        cache.insert(without.clone());
        assert!(!asks(&with));
        cache.replace([(with.name.clone(), Arc::new(with.clone()))].into());
        assert!(asks(&without));
        cache.remove(&with.name);
        assert!(!asks(&with));
        cache.invalidate();
        assert!(asks(&with), "the definitions are read again");
    }

    #[test]
    fn contract_cache_coalesces_reconnect_storm_into_single_load() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let cache = Arc::new(CollectionContractCache::default());
        let seed = fixture();
        let loads = Arc::new(AtomicUsize::new(0));
        let barrier = Arc::new(Barrier::new(64));

        let mut handles = Vec::with_capacity(64);
        for _ in 0..64 {
            let c = Arc::clone(&cache);
            let s = seed.clone();
            let l = Arc::clone(&loads);
            let b = Arc::clone(&barrier);
            handles.push(std::thread::spawn(move || {
                b.wait();
                c.get_or_load(|| {
                    l.fetch_add(1, Ordering::SeqCst);
                    std::thread::sleep(std::time::Duration::from_millis(15));
                    vec![s.clone()]
                })
            }));
        }

        let results: Vec<_> = handles.into_iter().map(|h| h.join().unwrap()).collect();
        assert_eq!(
            loads.load(Ordering::SeqCst),
            1,
            "64 cold-start readers must trigger 1 load"
        );
        for r in &results {
            assert!(Arc::ptr_eq(&results[0], r));
        }
        assert!(cache.singleflight_coalesced_total() >= 1);
    }

    #[test]
    fn b56_contract_cache_never_deadlocks_against_vault_publication_lock_holder() {
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::time::{Duration, Instant};

        let dir = tempfile::tempdir().expect("tempdir");
        let db_path = dir.path().join("b56_abba.rdb");
        let rt = crate::RedDBRuntime::with_options(
            crate::RedDBOptions::persistent(&db_path)
                .with_storage_profile(crate::StorageDeployPreset::Cluster.selection())
                .expect("cluster preset"),
        )
        .expect("open persistent runtime");
        rt.execute_query("CREATE TABLE seed_tbl (id INT PRIMARY KEY)")
            .expect("create seed_tbl");

        let db = rt.db();
        let store = db.store();

        // Reproduce the exact B-56 AB-BA lock-order inversion deterministically:
        // 1. Thread A acquires `vault_publication_lock` and invalidates the
        //    contract cache (matching `CREATE TABLE` / `CREATE KV` across
        //    `save_collection_contract` + `persist_metadata`).
        // 2. Thread B misses the cache, takes `CollectionContractCache::load_lock`,
        //    and blocks inside `load_or_bootstrap_physical_metadata` waiting on
        //    Thread A's `vault_publication_lock`.
        // 3. Thread A calls `collection_contract` + `has_foreign_keys` while still
        //    holding `vault_publication_lock` — must bypass contended `load_lock`
        //    and complete immediately instead of deadlocking forever.
        let _pub_guard = store.vault_publication_lock.lock();
        db.invalidate_collection_contract_cache();

        let reader_started = Arc::new(AtomicBool::new(false));
        let reader_started_c = Arc::clone(&reader_started);
        let db_reader = Arc::clone(&db);
        let (reader_tx, reader_rx) = std::sync::mpsc::channel();
        let reader = std::thread::spawn(move || {
            reader_started_c.store(true, Ordering::Release);
            let contract = db_reader.collection_contract("seed_tbl");
            let _ = reader_tx.send(contract.is_some());
        });

        while !reader_started.load(Ordering::Acquire) {
            std::thread::yield_now();
        }
        // Let Thread B enter `CollectionContractCache::get_or_load` and block on
        // `vault_publication_lock` while holding `load_lock`.
        std::thread::sleep(Duration::from_millis(25));

        let started = Instant::now();
        let found = db.collection_contract("seed_tbl");
        assert!(
            found.is_some(),
            "seed_tbl contract must load under outer lock"
        );
        let _ = db.has_foreign_keys(Some("seed_tbl"));
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "collection_contract under vault_publication_lock stalled: {:?}",
            started.elapsed()
        );

        drop(_pub_guard);
        let reader_ok = reader_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("concurrent reader must unblock after vault_publication_lock drops");
        assert!(
            reader_ok,
            "concurrent reader must observe seed_tbl contract"
        );
        reader.join().expect("join reader");
    }

    #[test]
    fn b56_concurrent_create_table_and_contract_readers_never_deadlock() {
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::time::{Duration, Instant};

        let dir = tempfile::tempdir().expect("tempdir");
        let db_path = dir.path().join("b56_ddl_stress.rdb");
        let rt = Arc::new(
            crate::RedDBRuntime::with_options(
                crate::RedDBOptions::persistent(&db_path)
                    .with_storage_profile(crate::StorageDeployPreset::Cluster.selection())
                    .expect("cluster preset"),
            )
            .expect("open persistent runtime"),
        );

        let stop = Arc::new(AtomicBool::new(false));
        let mut readers = Vec::new();
        for _ in 0..4 {
            let rt_c = Arc::clone(&rt);
            let stop_c = Arc::clone(&stop);
            readers.push(std::thread::spawn(move || {
                while !stop_c.load(Ordering::Acquire) {
                    let db = rt_c.db();
                    let _ = db.collection_contract("t0");
                    let _ = db.has_foreign_keys(None);
                    std::thread::yield_now();
                }
            }));
        }

        let (done_tx, done_rx) = std::sync::mpsc::channel();
        let rt_ddl = Arc::clone(&rt);
        let ddl = std::thread::spawn(move || {
            rt_ddl
                .execute_query("SET CONFIG runtime.result_cache.enabled = false")
                .expect("disable result cache");
            for i in 0..16 {
                rt_ddl
                    .execute_query(&format!(
                        "CREATE TABLE t{i} (id INT PRIMARY KEY, body TEXT)"
                    ))
                    .expect("create table");
            }
            let _ = done_tx.send(());
        });

        let started = Instant::now();
        done_rx
            .recv_timeout(Duration::from_secs(15))
            .expect("CREATE TABLE under concurrent contract readers must never deadlock");
        stop.store(true, Ordering::Release);
        ddl.join().expect("join ddl");
        for r in readers {
            r.join().expect("join reader");
        }
        assert!(
            started.elapsed() < Duration::from_secs(15),
            "DDL stress took too long: {:?}",
            started.elapsed()
        );
    }
}
