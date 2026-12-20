---
"@reddb-io/cli": patch
---

Route `KV INCR`, `KV DECR`, and `KV CAS` as single-key cluster writes in `LiveClusterCoordinator` so updates route to the range owner and replicate to hot mirrors, and propagate replaced-entity deletions on atomic non-versioned KV replacements so hot mirrors never retain stale rows across live reads or checkpoints.
