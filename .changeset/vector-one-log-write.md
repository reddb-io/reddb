---
"@reddb-io/cli": patch
---

Inserting vectors waits for the disk less often. Each vector was written to the log a second time, with its own wait, also between `BEGIN` and `COMMIT`. A transaction now waits once, at its `COMMIT`, and a single vector once instead of twice. The second record isn't needed: after a restart, the search index is built from the stored vectors.

After a crash in the middle of a transaction, `MODE APPROXIMATE` could miss vectors that were stored later: an old record of the log replaced them in the search index at each start. This is fixed, also for existing databases. No vector was lost, and exact searches found them.

**Before you go back to v1.62.24**, call `POST /checkpoint`, then stop the server. That version still reads the old records.
