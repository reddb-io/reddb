---
"@reddb-io/cli": patch
---

Let a recovering cluster mirror wait for its snapshot or missing log entries within the existing write timeout. Recheck the range authority before acknowledging a waiting write so a snapshot from a different epoch cannot confirm it.
