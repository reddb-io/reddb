---
"@reddb-io/cli": patch
---

A graph insert in an open or rolled-back transaction no longer makes every checkpoint copy all tables. Until now, writers of every table waited for these copies, after a `ROLLBACK` even until the next restart. Only the tables that refer to the open graph record are copied (B-199).
