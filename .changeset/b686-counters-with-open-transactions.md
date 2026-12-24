---
"@reddb-io/cli": patch
---

`KV INCR` and `KV DECR` count right while another transaction is open. Before, when several connections changed the same key at the same moment, a counter could lose counts without an error, and the key could be stored twice. The same is fixed for `KV PUT` with `EXPIRE`, `TAGS` or `IF NOT EXISTS`, for `KV CAS` and for `KV DELETE`. Counts that were lost before the update do not come back.
