---
"@reddb-io/cli": patch
---

An `UPDATE`, `INSERT` or `SELECT` of one row by its key is now as fast with parameters (`$1`) or as a prepared statement as over RedWire with parameters. This covers HTTP, PostgreSQL drivers, and prepared statements over gRPC, RedWire and stdio. An `UPDATE` with its values in the text, such as `SET n = 5 WHERE id = 7`, is as fast. (B-977)
