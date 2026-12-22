---
"@reddb-io/cli": patch
---

Reject out-of-range `WIDTH`, `DEPTH`, `CAPACITY` and `DIM` values in `CREATE SKETCH`, `CREATE FILTER` and `CREATE VECTOR` with a clear error (B-148).
