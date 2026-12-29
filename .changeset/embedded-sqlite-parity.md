---
"@reddb-io/sdk": patch
"@reddb-io/cli": patch
---

Accelerate embedded SQLite-parity workloads: fix aliased/`rid` index-seek bypass and truthful parameterized `EXPLAIN`, add cardinality-aware multi-predicate index selection and paged hash intersection, skip Zstd decompression on narrow paged projections, add lossless covering paged B-tree scans, wire the persisted BM25 inverted index and `$1` parameters to `SEARCH TEXT`, add zero-JSON binary N-API `queryDirect`/`querySync`/`prepare` with concurrent reads, coalesce bulk checkpoints and advance `SERIAL` on `bulkInsert`, and optimize `WHERE rid IN (...)` + expression hash joins.
