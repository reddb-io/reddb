---
"@reddb-io/cli": patch
---

A statement no longer takes a checkpoint by write volume between its own chunks: an UPDATE of 24,000 rows took 23.9 s instead of 10.6 s since 1.43.2, with every writer held through six checkpoints inside it.

A checkpoint makes about 12% fewer fsync calls: the format fence that begins every ownership epoch is not written again when both superblock copies already declare the format, and a header write no longer syncs the file twice.
