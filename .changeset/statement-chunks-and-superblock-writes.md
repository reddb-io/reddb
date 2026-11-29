---
"@reddb-io/cli": patch
---

A statement no longer takes a checkpoint by write volume between its own chunks: an UPDATE of 24,000 rows took 23.9 s instead of 10.6 s since 1.43.2, with every writer held through six checkpoints inside it.

A header write no longer syncs the file twice: a checkpoint makes about ten fewer fsync calls.
