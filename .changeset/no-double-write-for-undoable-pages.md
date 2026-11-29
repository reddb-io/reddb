---
"@reddb-io/cli": patch
---

A checkpoint no longer double-writes the published pages a delta rewrites in place. Their first images are already in the WAL before the file is touched, and recovery restores them for a generation that was not published, so the double-write frame protected them a second time at nine fsync calls for every 63 pages. A checkpoint that adds 800 rows across 20 tables makes about 100 fsync calls instead of 109 to 121.
