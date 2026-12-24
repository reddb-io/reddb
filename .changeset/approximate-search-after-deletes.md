---
"@reddb-io/cli": patch
---

Approximate vector search now finds enough results after vectors were deleted. `VECTOR SEARCH ... MODE APPROXIMATE` could return too few results, or none, most of all with a condition. `MODE EXACT` was right.
