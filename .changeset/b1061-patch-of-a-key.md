---
"@reddb-io/cli": patch
---

`PATCH /collections/{name}/kvs/{key}` changes the value of the key and nothing else. The key keeps its tags and still ends when it was to end; before, both were gone after the first `PATCH`. Several `PATCH`es of one key at the same moment are all kept, and none of them can answer that a key doesn't exist while it does (B-1061).
