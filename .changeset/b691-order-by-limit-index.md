---
"@reddb-io/cli": patch
---

`ORDER BY column LIMIT n` reads a `BTREE` index on that column from its end instead of the whole table (B-691), also with `DESC`, `OFFSET` and conditions on other columns.

- With `NULL`s first, which is the default for `DESC`, the index is used only while every row has a value. Add `NULLS LAST` or `WHERE column IS NOT NULL` for a column in which some rows have none.
- If a condition lets few rows through, the query reads the table as before.
