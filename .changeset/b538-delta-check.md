---
"@reddb-io/cli": patch
---

Writers no longer wait up to 10 seconds for a checkpoint because of one row that did not change. The checkpoint copied the whole table when the removal of old row versions met a running `SELECT`, or when an open transaction had updated or deleted a row.
