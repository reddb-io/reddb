---
"@reddb-io/cli": patch
---

Optimize primary bulk INSERT and strict synchronous replica apply throughput by preframing primary bulk WAL actions outside `vault_publication_lock`, inserting B-Tree slices and outbox entities without redundant cloning or deserialization, releasing pending outbox LSNs before retired-outbox cleanup, eliminating redundant per-wave pager flushes in replica Stage-2 control commits, keeping concurrent bulk batches flat with parallel mixed-segment scans, and adding a zero-allocation direct columnar normalization fast path.
