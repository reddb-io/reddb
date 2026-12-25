---
"@reddb-io/cli": patch
---

A JSON parameter `2.0` stays a float. `SELECT n / $1` with `n = 5` and `2.0` returned 2 instead of 2.5 over HTTP, MCP, JSON-RPC and prepared gRPC statements. Whole-number columns, `LIMIT` and `OFFSET` still accept `2.0`.
