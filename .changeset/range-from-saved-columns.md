---
"@reddb-io/cli": patch
---

`COUNT` and `SUM` over a range written as `x >= a AND x < b` now read only the saved columns they need, as they already did for `BETWEEN`.
