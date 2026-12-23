---
"@reddb-io/cli": patch
---

A calculation whose result is too large or too small for its type is an error now ("numeric overflow"), as in PostgreSQL. `UPDATE t SET a = a + 1` stored the largest number, 9223372036854775807, instead. The same is true for `-`, `*`, `/`, a minus sign in front and `CAST` from `FLOAT`. **Such statements fail now and change nothing.**

`CAST(2.9 AS INTEGER)` is 2 in `WHERE` too; it was an error there. `CAST(2.9 AS BIGINT)` is 2; it was `NULL`. `SUM(…) OVER (…)` above the largest whole number is a decimal number, like `SUM(…)`.
