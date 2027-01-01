---
"@reddb-io/cli": patch
---

Restructure the PostgreSQL wire server (`wire/postgres/server`) into modular transport, dispatch, encoding, extended-protocol, rewrite, and sqlstate units with zero-copy reusable I/O buffers, direct wire frame encoding, lock-free session/cancel tracking, fast SQL/metadata dispatch guards, and a streamlined autocommit `execute_query_under_commit_policy` path.
