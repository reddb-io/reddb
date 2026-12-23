---
"@reddb-io/cli": patch
---

The `red.*` views show the right numbers after a restart. Before, some of them counted only what was in memory, so after a restart they showed 0 or nothing until the data was read again. No data was missing.

- **Views:** `red.graphs`, `red.documents`, `red.queues`, `red.queue_pending`, `red.timeseries`, `red.stats` and `red.columns`. `GET /catalog` also shows the settings of your queues again, not the default ones.
- **`red.columns`** lists the fields of documents from a sample. In a large collection it reads the first 10,000 documents, about 10,000 of the newest, and all documents in memory. A field that only other documents have can be missing.
- **`ANALYZE`** counts all rows after a restart. Before, it could store 0 rows, and `EXPLAIN` then showed wrong estimates.

**Old audit entries of `ASK` are now deleted, also after a restart.** Entries older than `ask.audit.retention_days` (90 days unless you changed it) should always have gone away, but after a restart the server didn't find them on disk. The first `ASK` after the upgrade deletes them all. To keep them, set a longer time before that, for example `SET CONFIG ask.audit.retention_days = 3650`.
