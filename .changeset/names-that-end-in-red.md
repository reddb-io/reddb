---
"@reddb-io/cli": patch
---

`UPDATE`, `DELETE` and `INSERT` accept a table whose name ends in `red`, for example `UPDATE shared SET n = shared.n + 1`. Before, the answer was "system schema is read-only".
