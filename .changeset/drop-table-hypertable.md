---
"@reddb-io/cli": patch
---

`DROP TABLE` now removes a hypertable completely. Before, a table created later with the same name was a hypertable again. At its next start, the server also corrects tables that `CREATE TABLE` made this way in an earlier version, unless they were changed with `ALTER TABLE` later. Their rows stay. After `DROP HYPERTABLE`, a new hypertable with the same name no longer starts with the old list of chunks.
