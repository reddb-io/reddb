---
"@reddb-io/cli": patch
---

Inserting vectors waits for the disk less often. Each vector was written to the log a second time, with its own wait, also between `BEGIN` and `COMMIT`. A transaction now waits once, at its `COMMIT`, and a single vector once instead of twice. The second record isn't needed: after a restart, the search index is built from the stored vectors.
