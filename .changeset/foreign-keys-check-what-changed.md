---
"@reddb-io/cli": patch
---

Tables with a `FOREIGN KEY` no longer read both tables for every `INSERT`, `UPDATE`, `DELETE` and `COMMIT`. A statement checks only the keys that it changes, and finds them through an index. A `UNIQUE` that a new table refers to gets an index of its own. An index on the columns of the `FOREIGN KEY` itself makes it faster to delete a parent. A row without a parent, for example from an incomplete restore, no longer stops other changes to its table.
