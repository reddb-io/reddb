---
"@reddb-io/cli": patch
---

Looking up a key of a key/value collection on disk no longer copies whole 16 KB pages of the key index. In our measurements `KV GET` takes about 25% less time, and `INSERT INTO ... KV` with new keys about 10% less.
