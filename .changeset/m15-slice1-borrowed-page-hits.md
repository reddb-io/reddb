---
"@reddb-io/cli": patch
---

Implement `M-15` Slice 1 zero-copy borrowed `PageCache::with_page::<R>` / `Pager::with_read_page::<R>` hot read hits across `PageStore`, Merkle-proof `TreePageStore`, native `Pager`, and `BTree` interior descents + inline leaf lookups (`get_with_budget`), eliminating 16 KiB `Page::clone()` copies on hot cache hits with an independent `REDDB_DISABLE_BORROWED_PAGE_HITS=1` rollback switch and `borrowed_page_stats_snapshot()` telemetry.
