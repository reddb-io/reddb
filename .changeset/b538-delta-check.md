---
"@reddb-io/cli": patch
---

Do not copy a whole table at a checkpoint because of one row that did not change. This happened when the removal of old row versions met a running `SELECT`, or when an open transaction had updated or deleted a row. Writers could wait up to 10 seconds for the copy.
