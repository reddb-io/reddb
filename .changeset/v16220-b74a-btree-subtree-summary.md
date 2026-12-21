---
"@reddb-io/cli": patch
---

Add an opt-in, pure in-RAM adjunct subtree aggregation summary and bounded repair-on-read delta ring over existing covering paged BTREE indexes (`COUNT`, `SUM`, `AVG`, `MIN`, `MAX`), with exact deferred-row checkpoint seeding, fail-closed ring overflow / churn / generation gates, and zero disk footprint.
