---
"@reddb-io/cli": patch
---

`CAST` of a constant now converts it in `INSERT`, `UPDATE` and `ON CONFLICT DO UPDATE`. Before, the constant was stored as it was written: `CAST(2.9 AS INTEGER)` was refused by an `INT` column, and a `TEXT` column stored `2.9` instead of `2`. A constant that cannot have the type is an error, for example `CAST('x' AS INTEGER)`. `CAST(... AS TIMESTAMP)` accepts a written date and time. The change applies to future writes. Check and correct previously stored values using the original data.
