---
"@reddb-io/cli": patch
---

Two updates of the same row at the start of a checkpoint no longer hold up every write for an extra quarter of a second.
