---
"@reddb-io/cli": patch
---

Fix scalar `SUM` and `AVG` returning `0` on columnar table scan, TimeSeries columnar range scan, and adaptive moving-window aggregate paths by keeping `SlottedAggState` exact-integer and floating-point sum slots synchronized behind private fields.
