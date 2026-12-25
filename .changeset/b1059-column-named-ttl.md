---
"@reddb-io/cli": patch
---

`INSERT` and `UPDATE` store the value of a declared column called `_ttl`, `_ttl_ms` or `_expires_at`. Until now the value set the lifetime of the row, and the column stayed empty. A table without such a column works as before. (B-1059)
