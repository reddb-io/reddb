---
"@reddb-io/cli": minor
---

Keep hot mirrors caught up across repeated owner changes. Set REDDB_CLUSTER_FAILURE_DOMAINS consistently across members to prefer separate physical hosts during hash placement, repair and mirror rebalancing.

Combine adjacent checkpoint writes covered by WAL reservations or before-images, preserving publication barriers and recovery checks.
