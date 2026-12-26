---
"@reddb-io/cli": patch
---

Collection scans with a per-row byte limit now enforce it on rows held in memory as well as rows read from disk. An oversized in-memory row can now cause a read-limit error.
