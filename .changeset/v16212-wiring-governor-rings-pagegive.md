---
"@reddb-io/cli": patch
---

Wire `write_governor`, `BufferAccessStrategy` scan rings (`BulkRead` / `BulkWrite`), and PMD-safe `pagegive` into production pager, B-tree scan/bulk-load, OOM rescue, and L1 blob-eviction paths with independent rollback switches (`REDDB_DISABLE_WRITE_GOVERNOR`, `REDDB_DISABLE_SCAN_RING_STRATEGY`, `REDDB_DISABLE_PAGEGIVE`), live `/metrics` telemetry, and Google Maven Central mirrors for Java/Kotlin Gradle driver builds.
