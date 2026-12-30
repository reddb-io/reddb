---
"@reddb-io/cli": patch
---

Reduce query memory by retaining only the best matching rows during filtered table scans with column ordering and a small limit. ASK now samples 10 rows when an exploratory SELECT omits its limit. Explicit samples remain capped at 20.
