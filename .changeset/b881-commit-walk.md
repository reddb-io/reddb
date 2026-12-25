---
"@reddb-io/cli": patch
---

`COMMIT` no longer reads the whole table when a transaction changed or deleted rows. It still does if another transaction wrote one of these rows too.
