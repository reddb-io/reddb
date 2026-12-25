---
"@reddb-io/cli": patch
---

A `COMMIT` no longer reads all rows in memory to look for conflicts when an old version of a changed row has already gone to the disk. With many clients, each `COMMIT` did that, one after the other.
