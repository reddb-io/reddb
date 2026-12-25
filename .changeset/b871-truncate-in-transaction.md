---
"@reddb-io/cli": patch
---

`TRUNCATE` between `BEGIN` and `COMMIT` is now an error. Before, it removed the rows at once, and a `ROLLBACK` didn't bring them back. Use `DELETE FROM` in a transaction, or run `TRUNCATE` outside of it. `TRUNCATE QUEUE` still works in a transaction, and a `ROLLBACK` undoes it.
