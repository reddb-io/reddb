---
"@reddb-io/cli": minor
---

Enforce ADR 0087 universal TTL & retention semantics across collection models: forbid per-row TTL and retention policies on `Table(TableProfile::Ledger)` collections, cascade incident `GraphEdge` deletion on `GraphNode` TTL expiry, execute O(1) hypertable chunk drops and ordered-id `Stream` retention sweeps, and restrict TTL/retention sweeps to the active Range Owner in cluster mode.
