---
"@reddb-io/cli": patch
---

Aggregates read through indexes, and a checkpoint waits for scans before it holds writers.

- An aggregate (`COUNT`, `SUM`, `MIN`, `MAX`, with or without `GROUP BY`) whose filter an index bounds to a small part of the table now reads the rows the index names instead of walking the table. `SELECT COUNT(*) ... WHERE id = 'x'` on a 146,000-row table takes 1 ms instead of 1 s.
- A composite index bounds a range on both sides: `a = ? AND b = ? AND c >= ? AND c < ?` used only the first of the two conditions on `c`.
- A checkpoint waits for the scans of the collections it is about to write before it holds writers, for as long as a read may run, instead of waiting three seconds with every writer held and then copying the table.
