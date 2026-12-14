---
"@reddb-io/cli": minor
---

Keep hot mirrors caught up across repeated owner changes. Set REDDB_CLUSTER_FAILURE_DOMAINS consistently across members to prefer separate physical hosts during hash placement, repair and mirror rebalancing.

Combine adjacent checkpoint writes covered by WAL reservations or before-images, preserving publication barriers and recovery checks.

Opt in to managed sharded clusters with REDDB_CLUSTER_VOTERS. Discover configured workers with a fixed voting majority, expose membership and physical placement over HTTP, and rebalance after members stabilize.

Inspect member health and per-node volume capacity with `GET /cluster/status?members=1` in standalone, Primary/Replica and sharded deployments. Observing topology never promotes a replica. For operator-controlled promotion in Primary/Replica deployments, leave `REDDB_SUPERVISOR_PEERS` unset.
