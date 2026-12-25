---
"@reddb-io/cli": patch
"@reddb-io/sdk": patch
---

A killed primary that was writing to a `SKETCH`, an `HLL` or a `FILTER` starts again, and their changes count once. A `FILTER` that refuses an element because it is full keeps all the others. (B-974, B-975, B-981)
