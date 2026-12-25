---
"@reddb-io/cli": patch
---

An `INSERT` with several points into a time series is now stored as a whole or not at all. Before, a crash during a checkpoint could keep a part of its points, and those never reached the replicas. A refused `INSERT` leaves no point; before, the points in front of the refused one stayed.
