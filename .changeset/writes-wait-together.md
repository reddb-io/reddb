---
"@reddb-io/cli": patch
---

More writers can wait for the disk at the same time, so they share a flush more often (B-1193). Until now at most 8 statements for each core ran at once, and one that only waited for the disk counted as running. `INSERT`, `UPDATE`, `DELETE` and `COMMIT` over RedWire now have places of their own beside these, up to 32 for each core in all. A server with one core and the limit for reads stay as they were. If you set `--http-execution-workers`, that number stays the limit for all statements.

Every prepared statement over RedWire counted as a large query, so it could wait behind other large queries. It now counts like the same statement without `PREPARE`.
