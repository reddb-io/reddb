---
"@reddb-io/cli": patch
---

`WHERE a = 1 AND b = 2` now uses an index on `b` too, not only one on the first column in the text, and also a `HASH` index on `(a, b)`. When several indexes fit, the one that names the fewest rows is read. Before, such a statement could read the whole table. `UPDATE` and `DELETE` of documents with `n = 5 AND name = 'x'` no longer miss documents that store the text `"5"`.
