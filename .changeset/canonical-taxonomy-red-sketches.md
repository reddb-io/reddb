---
"@reddb-io/cli": minor
---

Move standalone probabilistic sketches (`HLL`, `CountMinSketch`, `CuckooFilter`) out of `CollectionModel` and `red.collections` into a dedicated `red.sketches` virtual view backed by a single range-sharded replicated system collection (`red.sketches.state`) per ADR 0087.
