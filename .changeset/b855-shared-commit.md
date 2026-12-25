---
"@reddb-io/cli": patch
---

A `COMMIT` waits for the disk without the lock of the store, so that clients that commit at the same time share one flush (B-855).
