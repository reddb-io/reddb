---
"@reddb-io/cli": patch
---

`UPDATE`, `DELETE` and `ON CONFLICT DO UPDATE` now return an error when their condition compares with `NULL` using `<>` or inside a `NOT`, such as `n <> NULL` or `NOT (n = $1)` with a `NULL` value. Before, such a condition matched every row that has a value in `n`, so a `DELETE` removed them all. Use `IS NULL` or `IS NOT NULL`. `SELECT` has not changed.
