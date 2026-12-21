---
"@reddb-io/cli": patch
---

Add first-class per-connection read-only session enforcement across RedWire (`Hello.read_only` + `FEATURE_READ_ONLY`), PGWire (`default_transaction_read_only=on` with SQLSTATE `25006`), HTTP (`X-RedDB-Read-Only: true` returning `403`), and the SQL query executor, plus canonical 16,384-slot BLAKE3 hash-slot helpers and cross-language golden vectors in `reddb-wire`.
