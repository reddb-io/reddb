---
"@reddb-io/cli": patch
---

More writers can wait for the disk at the same time, so they share a flush more often (B-1193). On servers with at least two cores, RedWire can give `INSERT`, `UPDATE`, `DELETE` and `COMMIT` extra execution slots, up to 32 slots per core and 256 in total. The oldest waiting write gets the next free write slot. Read limits, single-core servers and serverless deployments keep their previous limits. If you set `--http-execution-workers`, that number still limits all statements together.

Running and waiting requests across all server transports share the same handler limit. Each extra write uses one place that would otherwise be available to a waiting request. When no extra writes are running, the full queue remains available.

Every prepared statement over RedWire counted as a large query, so it could wait behind other large queries. It now counts like the same statement without `PREPARE`.
