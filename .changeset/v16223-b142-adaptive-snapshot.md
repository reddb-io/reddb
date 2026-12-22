---
"@reddb-io/cli": patch
---

Prevent concurrent writes from leaving stale results in opt-in adaptive time-series windows. Queries fall back to a raw scan when their snapshot cannot cover the cached data. Adaptive regions remain off by default.
