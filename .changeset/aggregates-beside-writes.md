---
"@reddb-io/cli": patch
"@reddb-io/sdk": patch
---

Make `SELECT COUNT(*), SUM(column)` answer while a large `UPDATE` or a checkpoint runs, instead of waiting for its end.
