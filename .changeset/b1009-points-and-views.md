---
"@reddb-io/cli": patch
---

An `INSERT` with several points into a time series is now stored as a whole or not at all. Before, a crash during a checkpoint could keep a part of its points, and those never reached the replicas. A statement that was refused because of one point kept the points in front of it. `REFRESH MATERIALIZED VIEW` on a primary now saves the new rows and what it sends to its replicas in one step, so a replica no longer keeps the older rows after a crash of the primary.
