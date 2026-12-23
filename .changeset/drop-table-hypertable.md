---
"@reddb-io/cli": patch
---

`DROP TABLE` now removes a hypertable completely. Before, a table created later with the same name was a hypertable again.
