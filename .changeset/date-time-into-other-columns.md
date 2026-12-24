---
"@reddb-io/cli": patch
---

`INSERT ... SELECT` and `UPDATE` now write dates, times and timestamps to `TEXT` columns in readable form. Previously a date could be stored as a number of days. This change applies to future writes. Check and correct previously stored values using the original data.
