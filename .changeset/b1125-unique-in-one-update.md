---
"@reddb-io/cli": patch
---

One `UPDATE` can no longer give several rows the same value in a column or a group of columns that `CREATE TABLE` declares `UNIQUE`. Before, `UPDATE t SET v = 9 WHERE id > 0` was accepted and all these rows had 9. A generated column that is `UNIQUE`, the primary key or part of a unique index is checked too. A refused `UPDATE` changes no row, also when it is a large one (B-1125).
