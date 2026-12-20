---
"@reddb-io/cli": patch
---

Fix P0 `B-55` AB-BA deadlock on `1P+1R` / `1P+2R` primary DDL (`CREATE KV` / `CREATE TABLE`): switch `reddb-primary-proj`'s `flush_slots_bg()` to non-blocking `vault_publication_lock.try_lock()` and `slots.try_read()` (leaving `slots_dirty = true` when contended) and reply to `ProjectionMsg::Flush` before running opportunistic slot persistence, eliminating lock-order inversion against foreground callers holding `vault_publication_lock` while awaiting `drain_async_projections` / `sync_durable_projections`.
