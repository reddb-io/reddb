---
"@reddb-io/cli": patch
---

Release off-lock volume-delta handoff leases immediately inside `finish_cut()` before post-cut cleanup, skip eager hypertable chunk sealing and full-table sealed-projection revalidation during hot-path volume deltas while preserving exactness, and pace redundant heavy non-tail index volume deltas on dedicated servers with ample memory and WAL headroom.
