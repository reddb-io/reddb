---
"@reddb-io/cli": patch
---

Two updates of the same row at the start of a checkpoint no longer hold up every write for an extra quarter of a second. Writes of tables with a foreign key or with versions no longer stop every write for five seconds when a checkpoint starts in the middle of one.
