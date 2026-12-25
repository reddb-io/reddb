---
"@reddb-io/cli": patch
---

Fixed loads that slowed down as the table grew. Statements that ran while a checkpoint was being prepared, or one large `INSERT`, could make the checkpoint copy the whole table with its writers waiting. After an `INSERT` of more rows than the list of changes holds, and on servers with small tables only, checkpoints also stopped and the log grew without end. `reddb_checkpoint_whole_copies_total` now counts the copies of large tables by reason.
