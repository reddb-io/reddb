---
"@reddb-io/cli": patch
---

Add direct zero-allocation `ColumnarRow -> TOON / TOONL` serialization (`M-13A`) for HTTP `/query` & `/v1/query` (`Accept: text/toon`, `Accept: application/toonl`, `X-RedDB-Format`, `?format=`) and MCP `TOON-RPC` (per-call `format` argument on `reddb_query`, `initialize` `capabilities.experimental.toon` session negotiation, and HTTP `/mcp` / `/v1/mcp` header negotiation), streaming directly through the budget-admitted query buffer without intermediate `JsonValue` DOM construction.
