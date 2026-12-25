---
"@reddb-io/cli": patch
---

A `SELECT` of rows near a point or in an area, on a column with an H3 index, loads only the rows that the index finds. Before, it read the whole table.
