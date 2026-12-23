---
"@reddb-io/cli": patch
---

Fix `VECTOR SEARCH … MODE APPROXIMATE` on a replica: it never found vectors that arrived after its first approximate search. The same search now also finds vectors at their new place after a change over HTTP or gRPC, and vectors that a branch merge added. The default search, `MODE EXACT`, was not affected.
