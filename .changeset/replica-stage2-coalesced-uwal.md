---
"@reddb-io/cli": patch
---

Coalesce replica Stage-2 `StoreWal` writes when the wave is already durably staged in `wal_stage.bin`, eliminating redundant per-wave `fsync`/`O_DSYNC` barriers on the replica apply loop while preserving atomic wave durability and syncing `StoreWal` before advancing `safe_reset_lsn` or truncating `wal_stage.bin`.
