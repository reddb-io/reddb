---
"@reddb-io/cli": patch
---

Add a typed embedded KV binary C ABI (`reddb_kv_open`, `reddb_kv_get`, `reddb_kv_value_*`, `reddb_kv_put_*`, `reddb_kv_delete`, `reddb_kv_close`) and authoritative runtime entry points (`resolve_typed_kv_collection`, `execute_typed_kv_get`, `execute_typed_kv_put`, `execute_typed_kv_delete`) that bypass SQL formatting, AST parsing, and JSON-RPC framing while enforcing `VAULT` and non-KV model exclusion, exact-ms TTL expiration, and full MVCC transaction/savepoint/rollback ACID parity.
