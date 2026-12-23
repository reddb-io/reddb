---
"@reddb-io/cli": patch
---

Make key/value commands faster for collections that are partly on disk. Looking up a key no longer copies whole 16 KB pages of the key index, which was most of the processor time of `INSERT INTO ... KV` with many keys. `KV PUT`, `KV GET` and `KV INCR` use the same lookup.
