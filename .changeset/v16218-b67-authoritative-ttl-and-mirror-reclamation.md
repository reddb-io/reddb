---
"@reddb-io/cli": patch
---

Enforce exact-millisecond TTL deadlines, read-side expiry filtering across KV and SQL surfaces, and cluster-replicated owner TTL/retention reclamation (`B-67`):

- Anchor a single authoritative millisecond `_expires_at` deadline at write and renewal time across KV (`EXPIRE` / `INCR` / `CAS`) and SQL (`WITH TTL` / collection default TTL), preventing `metadata_expiry_deadline_ms` from clamping `_expires_at` down to whole-second `created_at * 1000 + _ttl_ms` while preserving legacy `_ttl_ms`/`_ttl`-only rows and explicit renewal semantics.
- Preserve entity metadata on backed keyed reads (`try_project_key_entity_with_metadata` / `try_scan_for_each_with_metadata`) and enforce exact `now_ms >= deadline_ms` visibility on `KV GET`, `KV LIST`, `KV LIST PREFIX ... LIMIT`, `KV LIST ... AS JSON` (filtering after per-key winner selection with bounded lexicographic refill), and SQL `SELECT` without relying on the background sweeper.
- Filter cluster range ownership before batch truncation in `sweep_individual_ttl_tick_at` (eliminating hot-mirror deadline starvation) and route owner TTL and retention deletes through `LiveClusterCoordinator::intercept_query` so hot mirrors physically reclaim expired rows via replicated deletes and converge across restarts.
