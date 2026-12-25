---
"@reddb-io/cli": patch
"@reddb-io/sdk": patch
---

A time series refuses a `value` that is no number, also `NULL`. It stored 1 for it before, also for a `DECIMAL`, which is now stored as its number. A point that leaves `value` out still counts as 1. (B-983)
