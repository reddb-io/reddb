---
"@reddb-io/cli": patch
---

After a failed `MERGE`, `UPDATE FROM` or `DELETE USING`, the transaction returns to the caller's savepoint or outer transaction. Repeated failures no longer leave internal savepoints open.
