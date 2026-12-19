---
"@reddb-io/cli": patch
---

Fix cluster-mode distributed Tier B SQL approximate aggregates (`APPROX_COUNT_DISTINCT`, `APPROX_PERCENTILE`, `APPROX_TOP_K`, `HLL_STATE`/`HLL_MERGE`, `TDIGEST_STATE`/`TDIGEST_MERGE`), replicate `CREATE TABLE` (with primary key index & schema) and `CREATE INDEX` DDL to read replicas, enable `TCP_NODELAY` and batched WAL apply on the primary-replica stream while avoiding per-write audit ledger writes on normal `ack_n` commits, and expose HTTP/execution-worker limit flags on `red replica`.
