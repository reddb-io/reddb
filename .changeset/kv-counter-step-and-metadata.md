---
"@reddb-io/cli": patch
---

Keep integer steps exact in `KV INCR` and `KV DECR`, including values above
2^53. Both commands reuse the selected row to carry TTL and tags across
counter updates.
