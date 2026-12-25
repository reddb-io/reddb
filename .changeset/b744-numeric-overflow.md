---
"@reddb-io/cli": patch
---

A calculation whose result is too large or too small for its type is an error now ("numeric overflow"), as in PostgreSQL (B-744). `UPDATE t SET a = a + 1` stored the largest number, 9223372036854775807, instead. The same is true for `-`, `*`, a minus sign in front, `CAST` from `FLOAT`, and `ORDER BY a + 1`. **Such statements fail now and change nothing. Values that were stored before stay as they are.**

Two results of `CAST` changed, so that every place gives the same one:

- `WHERE CAST(2.9 AS INTEGER) = 2` was an error. It is true now, as in `SELECT`.
- `SELECT CAST(2.9 AS BIGINT)` gave `NULL`. It gives 2 now, like `CAST(2.9 AS INTEGER)`.

`SUM(a) OVER (…)` above the largest whole number is a decimal number now, like `SUM(a)`. Before, it stopped at the largest number.
