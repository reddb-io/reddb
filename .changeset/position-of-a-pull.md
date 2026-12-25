---
"@reddb-io/cli": patch
---

A client that asks a primary for its new records gets the right position with them (B-1124). Since 1.62.29 the answer could hold a record after the position it named, because the log file is written a moment later than the records in memory. Replicas were not affected.
