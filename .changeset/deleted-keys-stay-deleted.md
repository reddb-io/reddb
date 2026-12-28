---
"@reddb-io/cli": patch
---

A `KV DELETE` inside a transaction is no longer lost when another client changes the same key during the `COMMIT` (B-1207). A `KV INCR` in that moment could read the old value and store it again, one higher. Now it waits for the `COMMIT` and starts from nothing.
