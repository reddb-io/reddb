---
"@reddb-io/cli": patch
"@reddb-io/sdk": patch
---

A database with an `HLL`, `SKETCH` or `FILTER` from v1.61 or older starts again. The first writable start moves each one to `red.sketches` with its value and removes its old collection. A read-only server or a replica reads them where they are.

A start that is refused because of an unknown collection model no longer writes to the files, so the version that wrote them can still open them.
