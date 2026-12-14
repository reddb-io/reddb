---
"@reddb-io/cli": patch
---

Keep WAL growth on the published file after checkpoint rotation and protect recovery against interrupted resets. Bound cluster snapshot requests by size, reject incomplete transfers and enforce the requested write quorum when mirrors are missing. Keep time-series fields intact when bootstrapping replicas of a new paged primary. Preserve replica errors and acknowledge only records that were applied. Retry distributed reads on conflicting range ownership and return a temporary error if the nodes cannot agree. Keep cluster heartbeats responsive during data publication.
