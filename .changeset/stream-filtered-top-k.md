---
"@reddb-io/cli": patch
---

Reduce query memory by retaining only the best matching rows during filtered table scans with column ordering and a small limit. This also bounds the rows kept for ordered ASK samples.
