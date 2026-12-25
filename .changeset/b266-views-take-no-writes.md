---
"@reddb-io/cli": patch
---

`INSERT`, `UPDATE`, `DELETE` and every other write to a view are refused with a clear error (B-266). An `INSERT` used to answer that the row was stored, in a hidden collection that no `SELECT` shows, and a write to a materialized view was lost at its next refresh.
