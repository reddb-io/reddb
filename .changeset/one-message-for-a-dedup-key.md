---
"@reddb-io/cli": patch
---

Two overlapping pushes with the same `DEDUP` key no longer store two messages when one of them is in a transaction. The `COMMIT` that comes second is now refused with a serialization conflict, also when a checkpoint ran in between.
