---
"@reddb-io/cli": patch
---

Fix concurrent `ContinuousAggregateEngine::refresh` double-counting (`SUM` doubling), drop/re-register stale state resurrection, full-history clones on refresh/query, and 1970-to-current cold-start wasted refreshes; add explicit late-data bucket replacement (`refresh_window` / 3-arg `CA_REFRESH`) and MVCC/reopen/cancellation-safe SQL `CA_*` execution.
