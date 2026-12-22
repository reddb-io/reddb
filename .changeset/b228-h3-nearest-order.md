---
"@reddb-io/cli": patch
---

Return the same rows from spatial searches with and without an H3 index: `NEAREST` no longer misses a closer point near a cell corner, and rows at equal distances are ordered by `entity_id`.
