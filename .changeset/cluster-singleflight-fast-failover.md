---
"@reddb-io/cli": patch
---

Add linearizable double-buffered single-flight read coalescing for hot-key cluster reads (`B-24`) and race read-only forwarded/scatter RPCs against catalog reassignment to eliminate multi-second failover stalls and post-reassignment retry sleeps.
