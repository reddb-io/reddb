---
"@reddb-io/cli": patch
---

Bound WAL recovery resident memory under `resident_memory_bytes_max` via incremental mid-replay micro-checkpoints and segment eviction without truncating the WAL until replay completes, and eliminate redundant per-row entity clones during WAL replay and paged loading.
