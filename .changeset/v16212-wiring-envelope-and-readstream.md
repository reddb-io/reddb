---
"@reddb-io/cli": patch
---

Wire `HardwareEnvelope` Big-RAM page-cache construction sizing (`45%` on `4–16 GiB`, `65%` on `>= 16 GiB`, with explicit `with_cache_pages` override preservation, ADR 0073 budget caps, and `REDDB_DISABLE_AUTOTUNED_PAGE_CACHE_BUDGET=1` rollback switch) directly into `PageCache` construction, wire `HardwareEnvelope`'s PG 19 `readahead_distance`/`combine_distance` cold-scan read-stream config and zero-lock hot-hit decay callback into native `Pager` reads, and export live `reddb_read_stream_*` backend counters on `/metrics`.
