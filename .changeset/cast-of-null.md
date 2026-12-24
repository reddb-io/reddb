---
"@reddb-io/cli": patch
---

`CAST(a AS TEXT)` is `NULL` for a row without a value in `a`. Before, it was the text `NULL`, so `COALESCE(CAST(a AS TEXT), 'none')` never gave `none`, and `CAST(a AS TEXT) || 'x'` gave `NULLx`. An `UPDATE` or `INSERT ... SELECT` with such a `CAST` stored that text. Texts that are already stored stay as they are and must be corrected by hand, for example with `UPDATE t SET note = NULL WHERE note = 'NULL'`, if no row holds the word `NULL` on purpose.
