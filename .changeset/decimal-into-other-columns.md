---
"@reddb-io/cli": patch
---

A `DECIMAL`, `DATE` or `TIME` value keeps its meaning when `INSERT ... SELECT` or `UPDATE` puts it into a column of another type. Before, `1.5` from a `DECIMAL` column was stored as `15000` in a `FLOAT` or `TEXT` column, and a date became a number of days. A timestamp in a `TEXT` column is now readable, as with `CAST(... AS TEXT)`. The change applies to future writes. Check and correct previously stored values using the original data.
