---
"@reddb-io/cli": patch
---

Replace single-worker serialization in `reddb-ffi` with lock-free concurrent `Arc<RedDBRuntime>` dispatch, a zero-hop stack-headroom guard with a lazy 8 MiB worker pool for small-stack foreign callers, and an additive ABI-v1-compatible binary prepared-statement C API (`reddb_exec`, `reddb_prepare`, `reddb_stmt_*`) with zero-copy borrowed column access; cache per-directory preallocated `fsync` probe results in `fs_probe.rs`, avoid boot-time WAL dirtying on already-bootstrapped embedded single-file reopens, and eliminate duplicate embedded snapshot rewrites in `RedDB::drop()` on clean closes.
