---
"@reddb-io/cli": minor
---

Choose a replication factor per collection before placement, optionally compress the third active copy at RF 3, inspect disk capacity and rebalance hot mirrors after adding nodes. Upgrade all members before enabling per-collection policies.

Cluster members now stagger incremental checkpoints for committed table rows. Publication can still pause writers. This release also improves ordered mirror delivery, replicates the current row after an upsert, and resets the peer observation window on leader election. Prometheus writes follow the range owner and repeated scrape labels take less space on disk.
