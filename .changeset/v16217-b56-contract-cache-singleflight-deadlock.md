---
"@reddb-io/cli": patch
---

Fix P0 `B-56` AB-BA deadlock between `vault_publication_lock` and `CollectionContractCache::load_lock`: add a non-blocking `try_lock()` single-flight bypass path (`get_or_load_or_bypass` / `has_foreign_keys_or_bypass`) in `reddb-engine` and enable it in `RedDB::contract_cache_map` / `has_foreign_keys` whenever the current thread already owns `vault_publication_lock`, eliminating `CREATE TABLE` / `CREATE KV` stalls under concurrent metadata readers while preserving full single-flight coalescing for all non-lock-holding reconnect storms.
