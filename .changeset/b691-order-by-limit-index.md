---
"@reddb-io/cli": patch
---

`ORDER BY column LIMIT n` now reads only the first or last part of a `BTREE` index on that column, instead of the whole table. This also works with `OFFSET` and with conditions on other columns. In a table with 100,000 rows, the ten newest rows take 0.08 ms instead of 122 ms. If a row without a value comes before all others, as with `DESC`, or if hardly any row meets the conditions, the server reads the table as before. (B-691)
