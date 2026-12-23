---
"@reddb-io/cli": patch
---

Make key/value commands faster for collections that are partly on disk. Looking up a key no longer copies whole 16 KB pages of the key index. `INSERT INTO ... KV`, `KV PUT`, `KV GET` and `KV INCR` all use this lookup.
