---
"@reddb-io/cli": patch
---

Accelerate paged `RDOC` document scans and aggregations (`B-42`) with zero-copy borrowed leaf-batched V14 envelope parsing, single-pass last-wins field resolution, and morsel-parallel scan/aggregate execution over verified resident pages without cloning 16 KiB pages or re-serializing document bodies before predicate filtering.
