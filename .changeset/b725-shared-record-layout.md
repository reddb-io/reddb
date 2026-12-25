---
"@reddb-io/cli": patch
---

Rows of a `SELECT` that names its columns are built faster: all rows of an answer share one list of names (B-725).
