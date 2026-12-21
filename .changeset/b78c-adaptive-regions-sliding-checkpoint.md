---
"@reddb-io/cli": patch
---

Preserve adaptive time-series window caches across minute rollovers and append-only checkpoints by promoting completed edge minutes in O(minute_points), tracking newly arriving edge rows from the mutation journal, and surviving pure append-only `backing_revision` advances with fail-closed integrity checks.
