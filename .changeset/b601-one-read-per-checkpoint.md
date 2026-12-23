---
"@reddb-io/cli": patch
---

A checkpoint of a hypertable reads its rows once, no matter how many time chunks are finished. Before, it read the whole table again for each finished chunk, so the first checkpoint of a table with many chunks could take minutes. (B-601)
