---
"@reddb-io/cli": patch
---

Speed up paged joins between tables and documents. RedDB handles larger candidate batches and more pending document writes, reuses B-tree leaves across document lookups, and materializes only the fields needed for joins with simple column projections and sort keys.
