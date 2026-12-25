---
"@reddb-io/cli": patch
---

A write no longer looks through every kept answer of earlier reads, only through those of its own table. A cache that is full also keeps its answers now while other tables change; before, the next write to any table removed all of them (B-1026).
