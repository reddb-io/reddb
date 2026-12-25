---
"@reddb-io/cli": patch
---

The searches over HTTP, gRPC and MCP no longer return rows of transactions that are still open or were rolled back (B-945). They now see the same rows as a search in SQL. A search also looks further when some of the best rows are of a transaction that is still open, so it returns as many rows as it was asked for.
