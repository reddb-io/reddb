---
"@reddb-io/cli": patch
---

Queries that sort, group or join no longer read all settings each time to find their row limit, and `ALTER TABLE … ADD COLUMN … DEFAULT` no longer does so for every row, so it finishes much faster on large tables.
