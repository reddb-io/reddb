---
"@reddb-io/cli": patch
---

`TRUNCATE`, `DROP` of a table, any other collection, a branch or a tag, and `ALTER TABLE … DROP COLUMN` are now errors between `BEGIN` and `COMMIT`. Before, they removed the data at once, and a `ROLLBACK` didn't bring it back. Run them outside the transaction, or use `DELETE FROM`. `TRUNCATE QUEUE` still works in a transaction, and a `ROLLBACK` undoes it.
