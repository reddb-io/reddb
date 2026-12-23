---
"@reddb-io/cli": patch
---

The `TTL` of a hypertable, `HYPERTABLE_SWEEP_EXPIRED` and `HYPERTABLE_DROP_CHUNKS_BEFORE` now delete the rows of old chunks. Before, only the list of chunks changed, and the rows stayed on disk and in `COUNT(*)`. The server deletes them in the background, in small batches.

- **Hypertables from an earlier version keep their rows until you confirm the `TTL`.** Run `SELECT HYPERTABLE_SET_TTL('<table>', '<duration>')` once per hypertable. An application that runs this statement at every start confirms it without asking, so check the duration before the upgrade. `red.retention` shows the hypertables that wait for this with the status `stored`.
- **Rows of chunks that you dropped earlier appear in time ranges again.** Call `HYPERTABLE_DROP_CHUNKS_BEFORE` once more to delete them.
- The functions now also need the right to delete rows from the table, not only to alter it. A sweep refuses a time in the future, and `HYPERTABLE_SET_TTL` refuses a duration of zero. Use `NULL` to remove the `TTL`.
