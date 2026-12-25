---
"@reddb-io/cli": patch
---

A `DELETE` between `BEGIN` and `COMMIT` now sends its events to the queue of a table `WITH EVENTS`. It sent none before. As for `INSERT` and `UPDATE`, they arrive with the `COMMIT`, and a `ROLLBACK` sends nothing.
