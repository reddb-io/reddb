---
"@reddb-io/cli": patch
---

The `red.*` views show the right numbers after a restart. Before, some of them counted only what was in memory, so after a restart they showed 0 or nothing until the data was read again. No data was missing.

- **Views:** `red.graphs`, `red.documents`, `red.queues`, `red.queue_pending`, `red.timeseries`, `red.stats` and `red.columns`. `GET /catalog` also shows the settings of your queues again, not the default ones.
- **`red.columns`** lists the fields of documents from the first 20,000 stored documents and all documents in memory. A field that appears only in later documents can be missing.
- **`ANALYZE`** counts all rows after a restart. Before, it could store 0 rows, and `EXPLAIN` then showed wrong estimates.
