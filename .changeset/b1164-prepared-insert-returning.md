---
"@reddb-io/cli": patch
---

A PostgreSQL client that prepares an `INSERT … RETURNING *` gets the description of its columns. It was told that there are none, and then got rows (B-1164).
