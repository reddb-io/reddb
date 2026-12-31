---
"@reddb-io/cli": minor
"@reddb-io/sdk": minor
---

Persist the full-text `ContextIndex` inverted index on disk as a paged secondary B-tree (`\0reddb/fts-tokens-v1`) merged with a lightweight in-memory delta overlay so cold `SEARCH TEXT` executes directly from disk in milliseconds without scanning the table, with zero `.rdb` format version changes and full MVCC/RLS/masking/WAL-replay parity.
