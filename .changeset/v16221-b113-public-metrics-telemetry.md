---
"@reddb-io/cli": patch
---

Expose read-only Prometheus `/metrics` telemetry counters for cluster owner-local vs remote-forwarded request routing (`reddb_cluster_local_handled_total`, `reddb_cluster_forwarded_requests_total`), zero-copy borrowed document partial-aggregation legs (`reddb_document_direct_partial_agg_legs_total`), hypertable zone-map block pruning and projection cache hits/rebuilds (`reddb_hypertable_zone_blocks_total`, `reddb_hypertable_zone_blocks_candidate_total`, `reddb_hypertable_projection_hits_total`, `reddb_hypertable_projection_rebuilds_total`), and covering B-Tree subtree summary counters (`reddb_btree_subtree_summary_*`).
