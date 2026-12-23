---
"@reddb-io/cli": patch
---

A text or number in the column list of a `JOIN` is now returned. Before, `SELECT 'hello', b.id FROM a JOIN b ON a.id = b.id` returned `NULL` for it, unless it had a name with `AS`. A `DELETE` with such a subquery can now remove rows that it left alone before. Some constants, such as `'007'` and `''`, can still change.
