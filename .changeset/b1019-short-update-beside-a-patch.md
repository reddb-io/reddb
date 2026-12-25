---
"@reddb-io/cli": patch
---

An `UPDATE` of one row by its key now looks for a newer change before it writes, also when the row was on disk and not yet in memory. Before, it could overwrite a change by row id, such as `PATCH`, that was made at the same moment. (B-1019)
