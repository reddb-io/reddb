---
"@reddb-io/cli": patch
---

Protect a newly installed replica from delayed cleanup while its membership is still being published. Before dispatching a batch, the coordinator now checks the mirrors required for quorum on ranges it owns. Write readiness also excludes read-only replicas.

Restarted mirrors can resume from a durable position when the owner can match the complete last record and supply an uninterrupted WAL history in the same term and ownership epoch. Other cases fall back to content verification or a full snapshot. The cursor accepts older positions without a hash. `ClusterRangeWalRequest` and `ClusterRangeWalReply` gain optional fields.

Route native writes and projected reads consistently across replicas, including KV keys and graph nodes. Keep time series tags and filtered counts consistent across concurrent writes, replication and restart. These fixes do not reconstruct missing historical data. Older servers may need to verify a mirror again after a downgrade. `RangeWatermark.pending_write` is additive.
