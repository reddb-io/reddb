---
"@reddb-io/cli": patch
---

**A query for a time range now finds every row of a hypertable or a time series.** Before, a `SELECT` with a condition on the time column could leave rows out, while `COUNT(*)` with the same condition counted them. No row was lost. It happened to:

- rows that were stored after the last checkpoint before a crash, when they began a new chunk
- rows that came over the HTTP row endpoints instead of `INSERT`, when they began a new chunk
- rows whose time an `UPDATE` moved to a chunk that didn't exist yet
- rows with a time before 1970 or a time with a fraction

After the upgrade, the server reads each existing hypertable and time series once in the background and repairs its list of chunks. You don't have to do anything. Until that is done, a query for a time range without rows can take longer than usual.

A chunk that was removed with `HYPERTABLE_DROP_CHUNKS_BEFORE` or by a `TTL` appears in the list again if its rows are still stored. A `TTL` removes it again within seconds; run `HYPERTABLE_DROP_CHUNKS_BEFORE` again if you used it.
