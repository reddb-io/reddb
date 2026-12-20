---
"@reddb-io/cli": patch
---

Add the Serverless Cold-Start Working-Set Warmup Manifest (`M-19`): snapshots top-K SIEVE hot `PageCache` page IDs into a compact CRC32-verified `<db>.warmup` manifest (<= 4 KiB) on checkpoint `sync()` and graceful shutdown, pre-warms them in ascending coalesced batches via `read_stream` (`io_uring` / `preadv`) on cold open with corrupt-manifest safe fallback, `REDDB_DISABLE_WARMUP_MANIFEST=1` rollback switch, and live `reddb_warmup_manifest_*` `/metrics`.
