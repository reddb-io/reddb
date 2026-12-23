---
"@reddb-io/cli": patch
---

A `VECTOR(n)` column of a table now refuses a vector of another length: `INSERT` and `UPDATE` return an error and change nothing. Before, such a vector was stored without an error. Rows that already have one stay readable, and you can still update their other columns. `red restore` keeps these rows as they were. A column declared as `VECTOR`, without a number, still accepts every length.
