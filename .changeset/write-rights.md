---
"@reddb-io/cli": patch
---

`INSERT ... ON CONFLICT DO UPDATE` now needs the right to update, and `SELECT` for `RETURNING`. An `UPDATE`, `DELETE`, `MERGE` or upsert that filters by a column masked for the user, or copies it, needs `UNMASK` on that column.
