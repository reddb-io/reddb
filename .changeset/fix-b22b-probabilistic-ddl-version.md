---
"@reddb-io/cli": patch
---

Persist HLL, Sketch, and Filter state strictly in their own collections with monotonic `prob_version` ordering instead of writing probabilistic blobs into `red.config`, skip node-local probabilistic WAL writes and orphan DDL rows in cluster mode, and retain read-only fallback for legacy `red.config` entries.
