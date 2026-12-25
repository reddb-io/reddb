---
"@reddb-io/cli": patch
---

A comparison with `NULL` is now unknown everywhere, as in standard SQL and PostgreSQL. `NOT` keeps it unknown, and a row passes only when the condition is true. This changes answers, and also the rows that `UPDATE` and `DELETE` choose:

- `n <> 5`, `NOT (n = 5)`, `n NOT IN (5)` and `s NOT LIKE 'a%'` no longer match rows without a value in the column. Add `OR n IS NULL` when you want them.
- `n = NULL` and `n IN (NULL)` match no row. Write `n IS NULL`.
- `n <> NULL` and `NOT (n = NULL)` match no row. Write `n IS NOT NULL`.
- A `JOIN` no longer pairs two rows because both have no value in the compared column.

`IS NULL`, `IS NOT NULL`, `IS DISTINCT FROM` and comparisons with a value that the row has are the same as before. A write with `<> NULL` or `NOT (n = NULL)` is no longer refused: it changes nothing. (B-383)

`n NOT BETWEEN 1 AND 5` works in `WHERE`. It was a syntax error. (B-938)
