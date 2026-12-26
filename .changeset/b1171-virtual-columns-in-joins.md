---
"@reddb-io/cli": patch
---

A `JOIN` and a nested `SELECT` read a `VIRTUAL` generated column as they read a `STORED` one. They read `NULL` instead: a `JOIN` showed an empty column and found no rows by it, and `DELETE … WHERE NOT EXISTS (… = t.virtual_column)` deleted every row (B-1171).
