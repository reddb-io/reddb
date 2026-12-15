---
"@reddb-io/cli": patch
---

Reduce allocations when serving HTTP Blob Cache GET hits and skip L2 promotions that would exceed the entire L1 or namespace budget.
