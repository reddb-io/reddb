---
"@reddb-io/cli": patch
---

`red dump` and `red restore` now keep a hypertable as a hypertable, with its time column, chunk interval, `TTL` and `RETENTION`. `SHOW CREATE TABLE` shows them too.
