---
"@reddb-io/cli": patch
---

Realign compacted recovery rows from temporary alphabetical recovery schemas onto declared table column schemas during boot (`Segment::compact_recovered_rows`), preserving zero-fallback fast-path point lookups, IN/range queries, updates, and columnar scans after cold reopen.
